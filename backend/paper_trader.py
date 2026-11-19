"""
Paper Trader — Simulates order execution using real market ticks.
Fills when LTP enters the entry range, tracks virtual P&L.

PATCHES APPLIED:
 [1] update_pnl() dead code removed — on_tick() owns all SL/PNL logic
 [2] check_timeouts() datetime comparison fixed — no longer strips timezone
 [3] close_position() now broadcasts position_update with status:'closed'
 [4] import re moved to top of file — out of hot tick path
 [5] Double-close race condition guarded — pos marked 'closed' before first await
 [6] opened_at stored as datetime object in memory; only serialized for DB/WS
 [7] square_off_all iterates a snapshot; close_position guard prevents double-remove
 [8] Bounce threshold configurable via strategy dict (default 5)
 [9] trading_symbol construction uses explicit int+upper cast
[10] get_pnl_summary comment added re: asyncio single-thread safety
[11] Bounce entry only for 'code' mode; 'fixed'/'avg_signal' fill on direct price touch
[12] _on_trade_expired initialized in __init__ — prevents AttributeError on order expiry
[13] rehydrate_from_db restores entry_low/entry_high from notes; 'fixed'/'avg_signal' fill on direct price touch
[14] signal_trail SL mode — uses signal SL until activation_points crossed, then trails trail_gap pts behind LTP
[FIX #2 ] rehydrate_from_db restores ALL SL config fields from DB — no more hardcoded defaults on restart
[FIX #7 ] rehydrate_from_db restores sl_activated + max_ltp — trailing SL phase survives restart
[FIX #10] check_timeouts + on_tick expiry share _expiry_lock — eliminates double-expiry async race
[FIX #14] price_side_candidate/count persisted to DB on every change — survives restart
[FIX #15] bounce timer and SL timer unified under _timer_lock with state enum — no concurrent fire
[FIX #21] all magic numbers extracted to module-level constants
[FIX #23] bare except replaced with logger.exception() throughout
[FIX #26] entryTimerMins / exitTimerMins from strategy replace hardcoded 10-min constants
[FIX #27] signalTrailInitialSL='points_from_ltp' uses fill price minus signalTrailInitialSLPoints
          instead of always reading initial SL from telegram signal
"""
import asyncio
import re
import logging
from datetime import datetime, timedelta, timezone, time as dt_time
from enum import Enum
from typing import Optional, Callable

from . import database as db
from .instruments import round_tick
from .order_tune import build_tune, tune_to_json, parse_tune_json, TUNE_FIELDS, sane_position_tick

log = logging.getLogger(__name__)

# Session close (IST): equities/indices 15:30, MCX 23:30. Paper positions
# used to outlive the bell (SL or the 60-min timer was the only exit), so a
# late entry exited at a frozen post-close price and polluted the P&L.
_IST = timezone(timedelta(hours=5, minutes=30))
_MARKET_CLOSE = dt_time(15, 30)
_MCX_CLOSE = dt_time(23, 30)
EOD_EXIT_MINUTES_BEFORE = 5

# Pre-compiled regex for symbol matching — avoids recompile on every tick
# Supports 4-6 digit strikes (SENSEX moved beyond 5-digit-only range)
_SYMBOL_RE = re.compile(r'^([A-Z]+?)(\d{4,6}(?:CE|PE))$')

# ── [FIX #21] Module-level constants — no more magic numbers buried in logic ──
ENTRY_TIMEOUT_MINS       = 10     # Default — overridden per-order by strategy.entryTimerMins
POSITION_TIMEOUT_MINS    = 10     # Default — overridden per-position by strategy.exitTimerMins
DEFAULT_BOUNCE_POINTS    = 5      # Default bounce threshold (overridable via strategy)
DEFAULT_ACTIVATION_PTS   = 5.0    # Default signal_trail activation threshold
DEFAULT_ACTIVATION_SL_OFFSET = 0.0  # Points subtracted from breakeven SL on activation (0 = no offset)
DEFAULT_TRAIL_GAP        = 2.0    # Default signal_trail trailing gap
DEFAULT_LOT_MULTIPLIER   = 20     # Fallback if contract master unavailable
SIGNAL_TRAIL_FALLBACK    = 10.0   # signal_trail fallback SL when stoploss missing
DEFAULT_BUFFER_POINTS    = 2.0    # Default buffer points for entry band widening


def _parse_snap_levels(value):
    """Parse snap_levels from DB (may be JSON string) or return as-is if already a list."""
    if value is None:
        return None
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        import json as _json
        try:
            return _json.loads(value)
        except Exception:
            return None
    return None


class _TimerState(Enum):
    """[FIX #15] Unified state for bounce-entry and position-hold timers."""
    IDLE          = "idle"
    WAITING_ENTRY = "waiting_entry"
    IN_TRADE      = "in_trade"


class PaperTrader:
    """Paper trading engine using live ticks for realistic simulation."""

    def __init__(self, market_feed=None):
        self.market_feed = market_feed
        self._pending_orders: list[dict] = []
        self._open_positions: list[dict] = []
        self._fill_callbacks: list = []
        self._ws_broadcast: Optional[Callable] = None
        self._on_trade_expired: Optional[Callable] = None   # [12] always initialized

        # Mode guard — set by TradeManager; on_tick returns immediately if mode != 'paper'
        self._active_mode: Optional[Callable] = None

        # [FIX #10] Shared lock — prevents on_tick + check_timeouts double-expiry
        self._expiry_lock = asyncio.Lock()

        # [FIX #15] Timer state + lock — prevents bounce-timer and SL-timer concurrent fire
        self._timer_lock  = asyncio.Lock()
        self._timer_state = _TimerState.IDLE

        # EOD square-off markers, keyed (date, "eq"|"mcx") — survives a
        # restart within the same session without double-closing.
        self._eod_done: set = set()

    def set_active_mode_fn(self, fn: Callable):
        """fn() returns the current trading mode ('paper'/'real').
        Prevents paper_trader.on_tick from simulating fills while in real mode.
        """
        self._active_mode = fn

    # ── Wiring ────────────────────────────────────────────────────────────────

    def set_ws_broadcast(self, broadcast_fn):
        self._ws_broadcast = broadcast_fn

    async def _broadcast(self, event_type: str, data: dict):
        if self._ws_broadcast:
            try:
                await self._ws_broadcast({"type": event_type, "data": data})
            except Exception:
                log.exception("PaperTrader broadcast error")

    def add_fill_callback(self, callback):
        self._fill_callbacks.append(callback)

    # ── Timeout checker (background task, every 10 s) ─────────────────────────

    async def check_timeouts(self):
        """Expire pending orders and force-close timed-out positions.
        Uses per-order/per-position timer values stored at creation time.
        [FIX #10] Shares _expiry_lock with on_tick().
        """
        now = datetime.now(timezone.utc)

        # 1. Expire pending orders
        async with self._expiry_lock:
            expired = []
            for order in list(self._pending_orders):
                created_at   = _parse_dt(order.get("created_at"))
                entry_mins   = float(order.get("entry_timer_mins", ENTRY_TIMEOUT_MINS))
                if created_at and (now - created_at) > timedelta(minutes=entry_mins):
                    log.warning("TIMEOUT: Expiring pending order %s", order["trading_symbol"])
                    try:
                        upd = {"status": "expired"}
                        if order.get("min_ltp") is not None:
                            upd["min_ltp"] = order["min_ltp"]  # flush deferred min_ltp on expiry
                        await db.update_trade(order["trade_id"], upd)
                        if order.get("pending_order_id"):
                            await db.delete_pending_order(order["pending_order_id"])
                    except Exception:
                        log.exception("check_timeouts: db update failed")
                    expired.append(order)
                    await self._broadcast("order_update", {
                        "id":          order["trade_id"],
                        "signal_id":   order.get("signal_id"),
                        "status":      "expired",
                        "status_note": f"Entry timeout ({int(entry_mins)} min) — discarded",
                    })
                    if self._on_trade_expired:
                        self._on_trade_expired(order["trading_symbol"])
            for order in expired:
                if order in self._pending_orders:
                    self._pending_orders.remove(order)

        # 2. Force-close timed-out positions
        for pos in list(self._open_positions):
            if pos.get("status") == "closed":
                continue
            opened_at  = _parse_dt(pos.get("opened_at"))
            exit_mins  = float(pos.get("exit_timer_mins", POSITION_TIMEOUT_MINS))
            if not opened_at:
                continue
            if (now - opened_at) > timedelta(minutes=exit_mins):
                exit_price = pos.get("current_price", pos["entry_price"])
                log.warning("TIMEOUT: Force-closing %s @ %s", pos["trading_symbol"], exit_price)
                await self.close_position(pos["id"], exit_price=exit_price, exit_reason="timer")

    # ── Place order ───────────────────────────────────────────────────────────

    async def place_order(
        self,
        signal: dict,
        signal_id: int,
        lot_size: int = None,
        strategy: dict = None,
    ) -> dict:
        """Place a paper order that fills when LTP enters the entry range.
        Entry: bounce-back only.  SL: signal_trail only.
        Buffer points optionally widen the entry band and extend the SL.
        """
        from .config import Config
        # Use contract master lot_size if available, else fallback
        contract_lot = signal.get("contract_lot_size")
        lot_multiplier = contract_lot if contract_lot else DEFAULT_LOT_MULTIPLIER
        qty      = (lot_size or int(Config.DEFAULT_LOT_SIZE)) * lot_multiplier
        strategy = strategy or {}

        signal_stoploss = signal.get("stoploss")
        entry_low       = float(signal.get("entry_low", 0))
        entry_high      = float(signal.get("entry_high", 0))

        # ── Buffer points: widen entry band + extend SL ──
        buffer_enabled = bool(strategy.get("bufferEnabled", False))
        buffer_points  = float(strategy.get("bufferPoints") or DEFAULT_BUFFER_POINTS)
        if buffer_enabled and buffer_points > 0:
            entry_low  -= buffer_points
            entry_high += buffer_points
            if signal_stoploss is not None:
                signal_stoploss = float(signal_stoploss) - buffer_points
            log.info(
                "Buffer points applied (±%.1f): entry=%s-%s, SL=%s",
                buffer_points, entry_low, entry_high, signal_stoploss,
            )

        # ── [FIX #29] Auto-widen zero-width entry ranges ──
        # When telegram gives a single entry price (entry_low == entry_high),
        # the exact-match requirement makes fills unreliable — LTP can jump
        # over the price between ticks. Widen by ±DEFAULT_BUFFER_POINTS.
        if entry_low == entry_high and entry_low > 0:
            entry_low  -= DEFAULT_BUFFER_POINTS
            entry_high += DEFAULT_BUFFER_POINTS
            log.info(
                "Zero-width entry auto-widened (±%.1f): range=%s-%s",
                DEFAULT_BUFFER_POINTS, entry_low, entry_high,
            )

        # Exchange tick grid (0.05): buffer/widen math can push prices off-grid.
        entry_low  = round_tick(entry_low)
        entry_high = round_tick(entry_high)
        if signal_stoploss is not None:
            signal_stoploss = round_tick(float(signal_stoploss))

        activation_points   = float(strategy.get("activationPoints") or DEFAULT_ACTIVATION_PTS)
        activation_sl_offset = float(strategy.get("activationSLOffset") or 0.0)
        trail_gap           = float(strategy.get("trailGap")         or DEFAULT_TRAIL_GAP)

        # [FIX #27] Read initial SL source for signal_trail mode
        signal_trail_initial_sl        = strategy.get("signalTrailInitialSL", "telegram")
        signal_trail_initial_sl_points = float(strategy.get("signalTrailInitialSLPoints") or 5.0)

        # SL mode
        sl_mode           = strategy.get("slMode", "signal_trail")
        snap_levels       = strategy.get("snapLevels") or [
            {"snapPts": 10, "offset": 2},
            {"snapPts": 10, "offset": 2},
            {"snapPts": 10, "offset": 2},
        ]
        snap_trail_after_l3 = bool(strategy.get("snapTrailAfterL3", False))
        snap_trail_gap      = float(strategy.get("snapTrailGap") or 3.0)

        order_price   = round_tick(float(entry_high or entry_low or 0))
        # Bounce 0 = fill on first touch; only missing values default to 5.
        _bp = strategy.get("bouncePoints")
        bounce_points = float(_bp if _bp is not None else DEFAULT_BOUNCE_POINTS)
        # Phase 3: prefer the resolved contract symbol/segment from trade_manager;
        # fall back to legacy SENSEX construction for old-style signals.
        trading_symbol = (
            signal.get("trading_symbol")
            or signal.get("display_symbol")
            or f"SENSEX{int(signal['strike'])}{str(signal.get('option_type', '')).upper()}"
        )
        exchange_segment = signal.get("exchange_segment") or "bse_fo"

        log.info("Entry mode=bounce-back: range=%s-%s, bounce=%spts", entry_low, entry_high, bounce_points)

        # [FIX #26] Per-order timer values from strategy — fall back to module constants
        entry_timer_mins = int(strategy.get("entryTimerMins") or ENTRY_TIMEOUT_MINS)
        exit_timer_mins  = int(strategy.get("exitTimerMins")  or POSITION_TIMEOUT_MINS)

        order = {
            "signal_id":         signal_id,
            "mode":              "paper",
            "exchange_segment":  exchange_segment,
            "trading_symbol":    trading_symbol,
            "transaction_type":  "B",
            "order_type":        "L",
            "quantity":          qty,
            "price":             order_price,
            "trigger_price":     0,
            "status":            "pending",
            "order_id":          f"PAPER-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{signal_id}",
            "notes":             f"Paper BUY {trading_symbol} @ {entry_low}-{entry_high} [bounce-back]",
            "entry_low":         entry_low,
            "entry_high":        entry_high,
            "strike":            signal.get("strike"),
            "option_type":       signal.get("option_type"),
            "created_at":        datetime.now(timezone.utc),
            "sl_mode":           sl_mode,
            "signal_stoploss":   float(signal_stoploss) if signal_stoploss else None,
            "activation_points":    activation_points,
            "activation_sl_offset": activation_sl_offset,
            "trail_gap":            trail_gap,
            "snap_levels":          snap_levels,
            "snap_trail_after_l3":  snap_trail_after_l3,
            "snap_trail_gap":       snap_trail_gap,
            "bounce_points":     bounce_points,
            "entry_logic":       "code",
            "entry_label":       signal.get("entry_label"),
            # [FIX #26] Store timer values on the order so check_timeouts uses them
            "entry_timer_mins":  entry_timer_mins,
            "exit_timer_mins":   exit_timer_mins,
            # [FIX #27] Store initial SL config so _fill_order uses them
            "signal_trail_initial_sl":        signal_trail_initial_sl,
            "signal_trail_initial_sl_points": signal_trail_initial_sl_points,
        }

        # Per-trade tune snapshot (order_tune): survives restart, editable via Tune API.
        _lots_used = lot_size or int(Config.DEFAULT_LOT_SIZE)
        _tune = build_tune(strategy, _lots_used, lot_multiplier)
        order["lots"] = _tune["lots"]
        order["lot_multiplier"] = _tune["lot_multiplier"]
        order["tune_json"] = tune_to_json(_tune)

        trade_id = await db.save_trade(signal_id, order)
        order["trade_id"] = trade_id

        try:
            pending_order_id = await db.save_pending_order(signal_id, trade_id, order)
            order["pending_order_id"] = pending_order_id
        except Exception:
            log.exception("place_order: failed to save pending_order row")

        self._pending_orders.append(order)
        log.info(
            "Paper order pending: %s — Entry: bounce-back — SL: %s — EntryTimer: %dmin — ExitTimer: %dmin",
            order["trading_symbol"], sl_mode, entry_timer_mins, exit_timer_mins,
        )

        if not self.market_feed or not self.market_feed.is_running:
            log.warning("Market feed not running — order will stay pending until feed connects")

        return {"status": "pending", "trade_id": trade_id, "order": order}

    # ── Symbol matching ───────────────────────────────────────────────────────

    def _symbol_matches(self, order_symbol: str, tick_symbol: str, tick_data: dict) -> bool:
        if not order_symbol or not tick_symbol:
            return False
        order_upper = order_symbol.upper().strip()
        tick_upper  = tick_symbol.upper().strip()
        if order_upper == tick_upper:
            return True
        order_match = _SYMBOL_RE.match(order_upper)
        if order_match:
            if (tick_upper.startswith(order_match.group(1)) and
                    tick_upper.endswith(order_match.group(2))):
                return True
        token = str(tick_data.get("tk") or tick_data.get("instrument_token", ""))
        if token and self.market_feed:
            sub        = self.market_feed._subscriptions.get(token, {})
            sub_symbol = sub.get("symbol", "").upper().strip()
            if sub_symbol and order_match:
                if (sub_symbol.startswith(order_match.group(1)) and
                        sub_symbol.endswith(order_match.group(2))):
                    return True
        return False

    # ── Tick handler ──────────────────────────────────────────────────────────

    async def on_tick(self, token: str, ltp: float, data: dict):
        """Called on every market tick — fills, position updates, timeouts."""
        # ── Mode guard: do nothing if we are not the active engine ──────────────
        if self._active_mode and self._active_mode() != "paper":
            return
        now         = datetime.now(timezone.utc)
        tick_symbol = data.get("symbol", "")

        # 1. Update open positions
        for pos in list(self._open_positions):
            if pos.get("status") == "closed":
                continue
            if not self._symbol_matches(pos["trading_symbol"], tick_symbol, data):
                continue

            opened_at = _parse_dt(pos.get("opened_at"))
            if opened_at:
                pos["opened_at"] = opened_at
                exit_mins = float(pos.get("exit_timer_mins", POSITION_TIMEOUT_MINS))
                if (now - opened_at) > timedelta(minutes=exit_mins):
                    log.warning("TIMEOUT: Force-selling %s @ %s", pos["trading_symbol"], ltp)
                    await self.close_position(pos["id"], exit_price=ltp, exit_reason="timer")
                    continue

            await self._process_position_tick(pos, ltp)

        # 2. Check pending orders
        async with self._expiry_lock:
            filled  = []
            expired = []

            for order in list(self._pending_orders):
                created_at  = _parse_dt(order.get("created_at"))
                entry_mins  = float(order.get("entry_timer_mins", ENTRY_TIMEOUT_MINS))
                if isinstance(order.get("created_at"), str):
                    order["created_at"] = created_at

                if created_at and (now - created_at) > timedelta(minutes=entry_mins):
                    log.warning("ENTRY TIMEOUT (%dmin): Discarding %s", entry_mins, order["trading_symbol"])
                    try:
                        await db.update_trade(order["trade_id"], {"status": "expired"})
                        if order.get("pending_order_id"):
                            await db.delete_pending_order(order["pending_order_id"])
                    except Exception:
                        log.exception("on_tick expiry: db update failed")
                    expired.append(order)
                    await self._broadcast("order_update", {
                        "id":          order["trade_id"],
                        "signal_id":   order.get("signal_id"),
                        "status":      "expired",
                        "status_note": f"Entry timeout ({int(entry_mins)} min)",
                    })
                    if self._on_trade_expired:
                        self._on_trade_expired(order["trading_symbol"])
                    continue

                if not self._symbol_matches(order["trading_symbol"], tick_symbol, data):
                    continue

                # ── Bounce-back entry logic (only mode) ──
                # [FIX #28] Only track min_ltp while LTP is inside entry range.
                # Previously min_ltp was tracked forever once set, causing fills
                # at prices far outside the entry band.
                in_range = order["entry_low"] <= ltp <= order["entry_high"]
                if in_range:
                    if order.get("min_ltp") is None or ltp < order["min_ltp"]:
                        order["min_ltp"] = ltp
                        # DB write deferred to fill/expiry — removed from hot path (perf fix)
                        log.info("New low for %s: %s", order["trading_symbol"], ltp)
                        await self._broadcast("order_update", {
                            "id":          order["trade_id"],
                            "signal_id":   order.get("signal_id"),
                            "min_ltp":     ltp,
                            "status_note": f"Tracking bounce from {ltp}",
                        })

                bounce_points = order.get("bounce_points", DEFAULT_BOUNCE_POINTS)
                # [FIX #28] Fill guard: bounce must land at or above entry_low
                if (order.get("min_ltp") is not None and
                        ltp >= order["min_ltp"] + bounce_points and
                        ltp >= order["entry_low"]):
                    async with self._timer_lock:
                        if self._timer_state == _TimerState.WAITING_ENTRY:
                            self._timer_state = _TimerState.IN_TRADE
                    result = await self._fill_order(order, ltp)
                    filled.append(order)
                    log.info(
                        "Paper order FILLED (Bounce-back): %s @ %s (Min was %s)",
                        order["trading_symbol"], ltp, order["min_ltp"],
                    )
                    result["signal_id"] = order.get("signal_id")
                    await self._broadcast("new_trade", result)

            for order in filled + expired:
                if order in self._pending_orders:
                    self._pending_orders.remove(order)

    # ── Position tick processor ───────────────────────────────────────────────

    async def _process_position_tick(self, pos: dict, ltp: float):
        """Process a tick for an open position.

        Supports two SL modes:
        - signal_trail: existing activation + continuous trail logic.
        - snap_levels:  activation sets initial SL snap, then L1/L2/L3 chain
                        each snap SL = trigger_price - offset.
                        Optional trailing SL activates after L3.

        FIX #1 (paper): On activation, SL is anchored at entry_price + activation_points
        (breakeven+ level), not at current LTP.
        """
        if ltp <= 0:
            return

        if not sane_position_tick(pos, ltp):
            return

        pos["current_price"] = ltp
        pos["pnl"]           = (ltp - pos["entry_price"]) * pos["quantity"]
        new_sl               = None

        entry_price          = pos["entry_price"]
        activation_points    = pos.get("activation_points", DEFAULT_ACTIVATION_PTS)
        activation_sl_offset = pos.get("activation_sl_offset", DEFAULT_ACTIVATION_SL_OFFSET)
        sl_mode              = pos.get("sl_mode", "signal_trail")

        if sl_mode == "snap_levels":
            # ── Snap-level SL logic ──────────────────────────────────────────
            snap_levels          = pos.get("snap_levels") or []
            snap_level_hit       = pos.get("snap_level_hit", 0)     # 0-3
            snap_trailing_active = bool(pos.get("snap_trailing_active", False))
            snap_trail_gap       = float(pos.get("snap_trail_gap") or 3.0)
            snap_trail_after_l3  = bool(pos.get("snap_trail_after_l3", False))

            # Activation trigger (same formula as signal_trail)
            activation_trigger = entry_price + activation_points

            # ── Activation snap (L0): first time price crosses activation_trigger ──
            # Snaps SL to activation_trigger - activation_sl_offset (breakeven+).
            # Uses sl_activated flag so it only fires once.
            db_updates = {}
            if not pos.get("sl_activated") and ltp >= activation_trigger:
                pos["sl_activated"] = True
                activation_sl = round_tick(activation_trigger - activation_sl_offset)
                if activation_sl > pos.get("trailing_sl", 0):
                    new_sl = activation_sl
                    pos["trailing_sl"] = new_sl
                db_updates["sl_activated"] = 1
                db_updates["max_ltp"] = ltp
                pos["max_ltp"] = ltp
                log.info(
                    "[snap_levels] Activation hit @ %.2f — SL snapped to %.2f (L0) for %s",
                    activation_trigger, pos.get("trailing_sl", 0), pos["trading_symbol"],
                )

            # Build cumulative trigger list
            triggers = []
            t = activation_trigger
            for lvl in snap_levels:
                t = t + float(lvl.get("snapPts", 10))
                triggers.append(t)

            # Check each uncleared level
            for i, trigger in enumerate(triggers):
                if snap_level_hit > i:
                    continue  # already hit
                if ltp >= trigger:
                    offset = float(snap_levels[i].get("offset", 2))
                    candidate_sl = round_tick(trigger - offset)
                    if candidate_sl > pos.get("trailing_sl", 0):
                        new_sl = candidate_sl
                        pos["trailing_sl"] = new_sl
                    snap_level_hit = i + 1
                    pos["snap_level_hit"] = snap_level_hit
                    db_updates["snap_level_hit"] = snap_level_hit
                    log.info(
                        "[snap_levels] L%d hit @ %.2f — SL snapped to %.2f for %s",
                        i + 1, trigger, pos["trailing_sl"], pos["trading_symbol"],
                    )

            # Activate trailing after L3 if configured
            if (snap_trail_after_l3 and snap_level_hit >= len(snap_levels)
                    and not snap_trailing_active):
                snap_trailing_active = True
                pos["snap_trailing_active"] = True
                db_updates["snap_trailing_active"] = 1
                pos["max_ltp"] = max(pos.get("max_ltp", ltp), ltp)
                log.info(
                    "[snap_levels] Trailing SL activated after L3 for %s (gap=%.1f)",
                    pos["trading_symbol"], snap_trail_gap,
                )

            # Trailing phase (after L3)
            if snap_trailing_active:
                if ltp > pos.get("max_ltp", 0):
                    pos["max_ltp"] = ltp
                trail_sl = round_tick(pos["max_ltp"] - snap_trail_gap)
                if trail_sl > pos.get("trailing_sl", 0):
                    new_sl = trail_sl
                    pos["trailing_sl"] = new_sl

            # Broadcast SL change if any
            if new_sl is not None:
                log.info("[snap_levels] SL → %.2f for %s", new_sl, pos["trading_symbol"])
                label = f"L{snap_level_hit}" if not snap_trailing_active else "trail"
                await self._broadcast("position_update", {
                    "id":          pos["id"],
                    "trailing_sl": new_sl,
                    "max_ltp":     pos.get("max_ltp", ltp),
                    "status_note": f"SL snapped to {new_sl:.2f} [{label}]",
                })

            # Persist snap state changes
            if db_updates:
                try:
                    await db.update_position(pos["id"], db_updates)
                except Exception:
                    log.exception("_process_position_tick: snap db update failed")

        else:
            # ── signal_trail SL logic (original) ──
            trail_gap = pos.get("trail_gap", DEFAULT_TRAIL_GAP)

            if not pos.get("sl_activated") and ltp >= entry_price + activation_points:
                # FIX #1 (paper): Anchor initial SL at entry + activation_points (breakeven+), NOT at ltp.
                pos["sl_activated"] = True
                pos["max_ltp"]      = ltp
                new_sl              = round_tick(entry_price + activation_points - activation_sl_offset)
                try:
                    await db.update_position(pos["id"], {"sl_activated": 1, "max_ltp": ltp})
                except Exception:
                    log.exception("_process_position_tick: persist sl_activated failed")
            elif pos.get("sl_activated"):
                if ltp > pos.get("max_ltp", 0):
                    pos["max_ltp"] = ltp
                    new_sl         = round_tick(ltp - trail_gap)

            if new_sl is not None and new_sl > pos.get("trailing_sl", 0):
                pos["trailing_sl"] = new_sl
                log.info("[signal_trail] SL → %.2f for %s", new_sl, pos["trading_symbol"])
                await self._broadcast("position_update", {
                    "id":          pos["id"],
                    "trailing_sl": new_sl,
                    "max_ltp":     pos.get("max_ltp", ltp),
                    "status_note": f"SL trailed to {new_sl:.2f} [signal_trail]",
                })

        # ── SL hit check (both modes) ────────────────────────────────────────
        if ltp <= pos.get("trailing_sl", 0):
            log.warning(
                "STOP LOSS HIT [%s]: %s @ %s (SL was %.2f)",
                sl_mode, pos["trading_symbol"], ltp, pos["trailing_sl"],
            )
            await self.close_position(pos["id"], exit_price=ltp, exit_reason="sl")
        else:
            try:
                await db.update_position(pos["id"], {
                    "current_price": ltp,
                    "pnl":           pos["pnl"],
                    "max_ltp":       pos.get("max_ltp", ltp),
                    "trailing_sl":   pos["trailing_sl"],
                    "sl_activated":  int(bool(pos.get("sl_activated", False))),
                })
            except Exception:
                log.exception("_process_position_tick: db.update_position failed")
            await self._broadcast("position_update", {
                "id":            pos["id"],
                "current_price": ltp,
                "pnl":           pos["pnl"],
            })

    # ── Fill order ────────────────────────────────────────────────────────────

    async def _fill_order(self, order: dict, fill_price: float) -> dict:
        """Fill a paper order and open a position.
        Supports sl_mode='signal_trail' and sl_mode='snap_levels'.
        [FIX #27] signal_trail initial SL respects signalTrailInitialSL strategy setting.
        """
        trade_id  = order.get("trade_id")
        sl_mode   = order.get("sl_mode", "signal_trail")

        # ── Initial SL (shared for both modes) ──
        initial_sl_source = order.get("signal_trail_initial_sl", "telegram")
        if initial_sl_source == "points_from_ltp":
            pts        = float(order.get("signal_trail_initial_sl_points") or 5.0)
            initial_sl = round_tick(fill_price - pts)
            log.info(
                "SL mode=%s: initial SL=%.2f (fill %.2f − %.1fpts)",
                sl_mode, initial_sl, fill_price, pts,
            )
        else:
            signal_stoploss = order.get("signal_stoploss")
            initial_sl = round_tick(
                float(signal_stoploss)
                if signal_stoploss and float(signal_stoploss) < fill_price
                else fill_price - SIGNAL_TRAIL_FALLBACK
            )
            log.info(
                "SL mode=%s: initial SL=%.2f (telegram), activation=+%.1fpts",
                sl_mode, initial_sl,
                order.get("activation_points", DEFAULT_ACTIVATION_PTS),
            )

        try:
            await db.update_trade(trade_id, {
                "status":     "filled",
                "fill_price": fill_price,
                "fill_time":  datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "min_ltp":    order.get("min_ltp"),   # flush deferred min_ltp on fill
            })
        except Exception:
            log.exception("_fill_order: db.update_trade failed")

        now_utc = datetime.now(timezone.utc)

        pos_data = {
            "mode":              "paper",
            "trading_symbol":    order["trading_symbol"],
            "exchange_segment":  order.get("exchange_segment", "bse_fo"),
            "strike":            order.get("strike"),
            "option_type":       order.get("option_type"),
            "quantity":          order["quantity"],
            "entry_price":       fill_price,
            "max_ltp":           fill_price,
            "trailing_sl":       initial_sl,
            "sl_mode":           sl_mode,
            "signal_stoploss":   order.get("signal_stoploss"),
            "activation_points":    order.get("activation_points", DEFAULT_ACTIVATION_PTS),
            "activation_sl_offset": order.get("activation_sl_offset", DEFAULT_ACTIVATION_SL_OFFSET),
            "trail_gap":            order.get("trail_gap", DEFAULT_TRAIL_GAP),
            "sl_activated":      False,
            # Snap-level SL config
            "snap_levels":          order.get("snap_levels"),
            "snap_trail_after_l3":  order.get("snap_trail_after_l3", False),
            "snap_trail_gap":       order.get("snap_trail_gap", 3.0),
            "snap_level_hit":       0,
            "snap_trailing_active": False,
            # [FIX #26] Carry exit timer into position for on_tick timeout check
            "exit_timer_mins":   order.get("exit_timer_mins", POSITION_TIMEOUT_MINS),
        }

        try:
            position_id = await db.save_position(trade_id, pos_data)
        except Exception:
            log.exception("_fill_order: db.save_position failed")
            raise

        if order.get("pending_order_id"):
            try:
                await db.delete_pending_order(order["pending_order_id"])
            except Exception:
                log.exception("_fill_order: delete_pending_order failed")

        position = {
            **pos_data,
            "id":            position_id,
            "trade_id":      trade_id,
            "current_price": fill_price,
            "pnl":           0,
            "opened_at":     now_utc,
            "status":        "open",
        }
        self._open_positions.append(position)

        async with self._timer_lock:
            self._timer_state = _TimerState.IN_TRADE

        log.info(
            "Position opened | mode=%s | Entry=%.2f | Initial SL=%.2f",
            sl_mode, fill_price, initial_sl,
        )

        trade = {**order, "status": "filled", "fill_price": fill_price}
        for cb in self._fill_callbacks:
            try:
                await cb(trade, position)
            except Exception:
                log.exception("Fill callback error")

        return {
            "status":      "filled",
            "trade_id":    trade_id,
            "fill_price":  fill_price,
            "position_id": position_id,
            **{**position, "opened_at": now_utc.isoformat().replace("+00:00", "Z")},
        }

    # ── Close position ────────────────────────────────────────────────────────

    async def set_position_stop_loss(self, position_id: int, stop_loss: float) -> dict:
        """Manual SL edit from the position card (tap = LTP−1, steppers ±).

        Sets trailing_sl in memory + DB — the next tick enforces it exactly
        like any other SL. Broadcasts position_update so every client repaints
        from confirmed state. Note: trail modes only ever *raise* SL, so a
        manual cut stays until the trail climbs past it.
        """
        if stop_loss is None or stop_loss <= 0:
            return {"status": "error", "message": "SL must be above 0"}
        stop_loss = round_tick(stop_loss)  # exchange tick grid (0.05)
        for pos in self._open_positions:
            if pos["id"] != position_id:
                continue
            if pos.get("status") != "open":
                return {"status": "error", "message": "Position not open"}
            old_sl = pos.get("trailing_sl", 0)
            pos["trailing_sl"] = stop_loss
            try:
                await db.update_position(position_id, {"trailing_sl": stop_loss})
            except Exception:
                log.exception("set_position_stop_loss: db update failed")
            await self._broadcast("position_update", {
                "id":          position_id,
                "status":      "open",
                "trailing_sl": stop_loss,
            })
            return {"status": "ok", "position_id": position_id, "old_sl": old_sl,
                    "trailing_sl": stop_loss, "trading_symbol": pos.get("trading_symbol")}
        return {"status": "error", "message": "Position not found"}

    async def close_position(self, position_id: int, exit_price: float = None, exit_reason: str = None) -> dict:
        for pos in self._open_positions:
            if pos["id"] != position_id:
                continue
            if pos.get("status") == "closed":
                return {"status": "error", "message": "Already closed"}
            pos["status"] = "closed"
            if exit_reason:
                pos["exit_reason"] = exit_reason

            price = exit_price or pos.get("current_price", pos["entry_price"])
            pnl   = (price - pos["entry_price"]) * pos["quantity"]

            try:
                await db.update_position(position_id, {
                    "status":        "closed",
                    "current_price": price,
                    "pnl":           pnl,
                    "closed_at":     datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    **({"exit_reason": exit_reason} if exit_reason else {})
                })
                await db.update_trade(pos["trade_id"], {
                    "pnl": pnl,
                    "exit_price": price,
                    "closed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    **({"exit_reason": exit_reason} if exit_reason else {})
                })
            except Exception:
                log.exception("close_position: db update failed")

            if pos in self._open_positions:
                self._open_positions.remove(pos)

            async with self._timer_lock:
                self._timer_state = _TimerState.IDLE

            closed_at_str = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

            await self._broadcast("position_update", {
                "id":          position_id,
                "status":      "closed",
                "pnl":         pnl,
                "exit_price":  price,
                "exit_reason": exit_reason,
            })

            await self._broadcast("order_update", {
                "id":          pos["trade_id"],
                "status":      "closed",
                "pnl":         pnl,
                "exit_price":  price,
                "closed_at":   closed_at_str,
                "exit_reason": exit_reason,
            })

            return {"status": "closed", "pnl": pnl, "exit_price": price, "exit_reason": exit_reason}

        return {"status": "error", "message": "Position not found"}

    # ── Rehydrate from DB ─────────────────────────────────────────────────────

    async def rehydrate_from_db(self):
        """Restore pending orders and open positions on startup."""
        pending_db_orders = await db.get_pending_orders(mode="paper", status="pending")
        pending_by_trade  = {p["trade_id"]: p for p in pending_db_orders}

        pending_trades  = await db.get_trades(mode="paper")
        restored_orders = 0

        for t in pending_trades:
            if t.get("status") != "pending":
                continue

            po = pending_by_trade.get(t["id"], {})

            # Zombie guard: never resurrect an entry window that already lapsed.
            # Rehydrate used to stamp created_at=now(), granting every stale
            # order a fresh ENTRY_TIMEOUT on each restart — stale September
            # signals could fill months later. Expire them instead.
            entry_mins = float(t.get("entry_timer_mins") if t.get("entry_timer_mins") is not None else ENTRY_TIMEOUT_MINS)
            created = _parse_dt(po.get("created_at") or t.get("created_at"))
            if created and (datetime.now(timezone.utc) - created) > timedelta(minutes=entry_mins):
                log.warning(
                    "Rehydrate: entry window lapsed for trade %s (%s) — expiring, not restoring",
                    t["id"], t.get("trading_symbol"),
                )
                try:
                    await db.update_trade(t["id"], {"status": "expired"})
                    if po.get("id"):
                        await db.delete_pending_order(po["id"])
                except Exception:
                    log.exception("Rehydrate: failed to expire stale trade %s", t["id"])
                continue

            order = {
                "trade_id":          t["id"],
                "signal_id":         t.get("signal_id"),
                "pending_order_id":  po.get("id"),
                "mode":              "paper",
                "exchange_segment":  t.get("exchange_segment", "bse_fo"),
                "trading_symbol":    t.get("trading_symbol", ""),
                "transaction_type":  t.get("transaction_type", "B"),
                "order_type":        t.get("order_type", "L"),
                "quantity":          t.get("quantity", 0),
                "price":             t.get("price", 0),
                "trigger_price":     t.get("trigger_price", 0),
                "status":            "pending",
                "order_id":          t.get("order_id", ""),
                "notes":             t.get("notes", ""),
                "entry_low":         t.get("price", 0),
                "entry_high":        t.get("price", 0),
                "strike":            "",
                "option_type":       "",
                # Preserve the original creation time so the remaining entry
                # window is honoured instead of refreshed on every restart.
                "created_at":        created or datetime.now(timezone.utc),
                "min_ltp":           t.get("min_ltp"),
                "sl_mode":           "signal_trail",
                "signal_stoploss":   None,
                "activation_points":    DEFAULT_ACTIVATION_PTS,
                "activation_sl_offset": DEFAULT_ACTIVATION_SL_OFFSET,
                "trail_gap":            DEFAULT_TRAIL_GAP,
                "snap_levels":          None,
                "snap_trail_after_l3":  False,
                "snap_trail_gap":       3.0,
                "snap_level_hit":       0,
                "snap_trailing_active": False,
                "bounce_points":     DEFAULT_BOUNCE_POINTS,
                "entry_logic":       "code",
                "entry_label":       t.get("entry_label"),
                # Restore per-order timers persisted at creation; fall back to
                # module defaults only for rows written before the columns existed.
                "entry_timer_mins":  entry_mins,
                "exit_timer_mins":   t.get("exit_timer_mins") if t.get("exit_timer_mins") is not None else POSITION_TIMEOUT_MINS,
                # [FIX #27] Rehydrate initial SL config defaults
                "signal_trail_initial_sl":        "telegram",
                "signal_trail_initial_sl_points": 5.0,
            }

            # Per-trade tune overlay: rows written with a tune_json snapshot
            # (placement values or Tune-API edits) restore it; legacy rows
            # keep the defaults above.
            _saved_tune = parse_tune_json(t.get("tune_json")) or parse_tune_json(po.get("tune_json"))
            if _saved_tune:
                order.update({k: v for k, v in _saved_tune.items() if k in TUNE_FIELDS})
                order["tune_json"] = tune_to_json(
                    {k: order.get(k) for k in TUNE_FIELDS if k in order})

            notes_str   = t.get("notes", "")
            range_match = re.search(r'@ ([\d.]+)-([\d.]+)', notes_str)
            if range_match:
                order["entry_low"]  = float(range_match.group(1))
                order["entry_high"] = float(range_match.group(2))
                log.info("Rehydrated entry range for trade %s: %s-%s",
                         t["id"], order["entry_low"], order["entry_high"])

            sym_match = re.match(r'^[A-Z]+?(\d{4,6})(CE|PE)$', t.get("trading_symbol", "").upper())
            if sym_match:
                order["strike"]      = sym_match.group(1)
                order["option_type"] = sym_match.group(2)

            self._pending_orders.append(order)
            restored_orders += 1

        open_positions     = await db.get_positions(mode="paper", status="open")
        restored_positions = 0

        for p in open_positions:
            pos = {
                "id":            p["id"],
                "trade_id":      p.get("trade_id"),
                "mode":          "paper",
                "trading_symbol": p.get("trading_symbol", ""),
                "exchange_segment": p.get("exchange_segment") or "bse_fo",
                "strike":        p.get("strike", ""),
                "option_type":   p.get("option_type", ""),
                "quantity":      p.get("quantity", 0),
                "entry_price":   p.get("entry_price", 0),
                "current_price": p.get("current_price", 0),
                "pnl":           p.get("pnl", 0),
                "max_ltp":       p.get("max_ltp", 0),
                "trailing_sl":   p.get("trailing_sl", 0),
                "status":        "open",
                "opened_at":     p.get("opened_at", ""),
                "sl_mode":           p.get("sl_mode", "signal_trail"),
                "signal_stoploss":   p.get("signal_stoploss"),
                "activation_points":    p.get("activation_points") if p.get("activation_points") is not None else DEFAULT_ACTIVATION_PTS,
                "activation_sl_offset": p.get("activation_sl_offset") if p.get("activation_sl_offset") is not None else DEFAULT_ACTIVATION_SL_OFFSET,
                "trail_gap":            p.get("trail_gap") if p.get("trail_gap") is not None else DEFAULT_TRAIL_GAP,
                "sl_activated":      bool(p.get("sl_activated", 0)),
                "exit_reason":       p.get("exit_reason"),
                # Snap-level SL state
                "snap_levels":          _parse_snap_levels(p.get("snap_levels")),
                "snap_trail_after_l3":  bool(p.get("snap_trail_after_l3", False)),
                "snap_trail_gap":       float(p.get("snap_trail_gap") if p.get("snap_trail_gap") is not None else 3.0),
                "snap_level_hit":       int(p.get("snap_level_hit") or 0),
                "snap_trailing_active": bool(p.get("snap_trailing_active", 0)),
                # Restore per-position exit timer; default only for legacy rows.
                "exit_timer_mins":   p.get("exit_timer_mins") if p.get("exit_timer_mins") is not None else POSITION_TIMEOUT_MINS,
            }
            self._open_positions.append(pos)
            restored_positions += 1

        # Sweep crash-orphaned pending rows (trade already terminal) so they
        # are never reloaded as live orders by a future restart.
        try:
            orphans = await db.delete_orphan_pending_orders()
            if orphans:
                log.info("Rehydrate: swept %d orphaned pending rows", orphans)
        except Exception:
            log.exception("Rehydrate: orphan sweep failed")

        if restored_orders or restored_positions:
            log.info(
                "Rehydrated from DB: %d pending orders, %d open positions",
                restored_orders, restored_positions,
            )

    # ── Read-only accessors ───────────────────────────────────────────────────

    def get_pending_orders(self) -> list[dict]:
        return list(self._pending_orders)

    def get_open_positions(self) -> list[dict]:
        return list(self._open_positions)

    def get_pnl_summary(self) -> dict:
        total_pnl = sum(p.get("pnl", 0) for p in self._open_positions)
        return {
            "open_positions":       len(self._open_positions),
            "pending_orders":       len(self._pending_orders),
            "total_unrealized_pnl": total_pnl,
        }

    # ── Cancel a single pending order ─────────────────────────────────────────

    async def cancel_pending_order(self, trade_id: int) -> dict:
        """Cancel a single pending entry order by trade_id.

        Acquires _expiry_lock to prevent race with on_tick() — either:
        • cancel runs first → order removed → on_tick won't find it
        • on_tick runs first → order filled/expired → cancel returns error
        """
        async with self._expiry_lock:
            target = None
            for order in self._pending_orders:
                if order.get("trade_id") == trade_id:
                    target = order
                    break

            if target is None:
                # Order not in memory — check DB for actual status so frontend can update
                return await self._cancel_stale_pending(trade_id)

            # Remove from in-memory list
            self._pending_orders.remove(target)

        # Outside lock: DB + broadcast (safe — order already removed from list)
        try:
            await db.update_trade(trade_id, {"status": "cancelled"})
            if target.get("pending_order_id"):
                await db.delete_pending_order(target["pending_order_id"])
        except Exception:
            log.exception("cancel_pending_order: db update failed for trade %d", trade_id)

        await self._broadcast("order_update", {
            "id":          trade_id,
            "signal_id":   target.get("signal_id"),
            "status":      "cancelled",
            "status_note": "Cancelled by user",
        })

        log.info("Pending order cancelled: trade_id=%d symbol=%s", trade_id, target.get("trading_symbol"))
        return {"status": "ok", "trade_id": trade_id, "trading_symbol": target.get("trading_symbol")}

    async def _cancel_stale_pending(self, trade_id: int) -> dict:
        """Handle cancel when order is not in memory.

        Queries DB for actual status so the frontend can update the UI
        (stop timer, remove cancel button) instead of staying stuck on 'pending'.
        If DB still says 'pending' (stale record), mark it cancelled.
        """
        try:
            adb = await db._get_db()
            cursor = await adb.execute(
                "SELECT id, signal_id, status, trading_symbol FROM trades WHERE id = ?",
                (trade_id,),
            )
            row = await cursor.fetchone()
        except Exception:
            log.exception("_cancel_stale_pending: DB lookup failed for trade %d", trade_id)
            return {"status": "error", "message": "Pending order not found — may already be filled or expired"}

        if row is None:
            return {"status": "error", "message": "Trade not found in database"}

        actual_status = row["status"]
        signal_id = row["signal_id"]
        symbol = row["trading_symbol"]

        if actual_status == "pending":
            # Stale DB record — order left memory but DB wasn't updated. Cancel it.
            try:
                await db.update_trade(trade_id, {"status": "cancelled"})
            except Exception:
                log.exception("_cancel_stale_pending: DB update failed for trade %d", trade_id)

            await self._broadcast("order_update", {
                "id":          trade_id,
                "signal_id":   signal_id,
                "status":      "cancelled",
                "status_note": "Cancelled by user (stale)",
            })
            log.info("Stale pending order cancelled: trade_id=%d symbol=%s", trade_id, symbol)
            return {"status": "ok", "trade_id": trade_id, "trading_symbol": symbol}

        # Order already reached a terminal state — tell frontend the actual status
        await self._broadcast("order_update", {
            "id":          trade_id,
            "signal_id":   signal_id,
            "status":      actual_status,
            "status_note": f"Already {actual_status}",
        })
        log.info("Cancel requested for already-%s order: trade_id=%d symbol=%s", actual_status, trade_id, symbol)
        return {
            "status":       "already_done",
            "actual_status": actual_status,
            "trade_id":      trade_id,
            "trading_symbol": symbol,
            "message":       f"Order already {actual_status}",
        }

    # ── EOD square-off ─────────────────────────────────────────────────────────

    async def check_eod(self) -> None:
        """Auto-close paper positions before each market's close.

        Mirrors RealTrader.check_eod: equity/index books square off five
        minutes before 15:30 IST, MCX five minutes before 23:30, each in its
        own window. Date-keyed so a tight loop or a restart cannot close the
        same session twice.
        """
        now = datetime.now(_IST)
        today = now.date().isoformat()
        self._eod_done = {k for k in self._eod_done if k[0] == today}
        for tag, close_t, is_mcx in (("eq", _MARKET_CLOSE, False),
                                     ("mcx", _MCX_CLOSE, True)):
            key = (today, tag)
            if key in self._eod_done:
                continue
            close_dt = now.replace(hour=close_t.hour, minute=close_t.minute,
                                   second=0, microsecond=0)
            start_dt = close_dt - timedelta(minutes=EOD_EXIT_MINUTES_BEFORE)
            if not (start_dt <= now < close_dt):
                continue
            targets = [
                pos for pos in list(self._open_positions)
                if pos.get("status") == "open"
                and (str(pos.get("exchange_segment") or "") == "mcx_fo") == is_mcx
            ]
            for pos in targets:
                try:
                    await self.close_position(
                        pos["id"],
                        exit_price=pos.get("current_price",
                                           pos.get("entry_price", 0)),
                        exit_reason="eod",
                    )
                except Exception:
                    log.exception("EOD: failed to close paper position %s",
                                  pos.get("id"))
            self._eod_done.add(key)
            if targets:
                log.warning("EOD: squared off %d %s paper position(s)",
                            len(targets), "MCX" if is_mcx else "equity/index")

    # ── Kill switch ───────────────────────────────────────────────────────────

    async def square_off_all(self) -> dict:
        results = []
        for pos in list(self._open_positions):
            if pos.get("status") == "closed":
                continue
            price  = pos.get("current_price", pos.get("entry_price", 0))
            result = await self.close_position(pos["id"], exit_price=price, exit_reason="kill")
            if result.get("status") == "closed":
                results.append({
                    "position_id": pos["id"],
                    "symbol":      pos.get("trading_symbol"),
                    **result,
                })

        cancelled = 0
        for order in list(self._pending_orders):
            try:
                await db.update_trade(order["trade_id"], {"status": "cancelled"})
                if order.get("pending_order_id"):
                    await db.delete_pending_order(order["pending_order_id"])
            except Exception:
                log.exception("square_off_all: db update failed")
            cancelled += 1
            await self._broadcast("order_update", {
                "id":          order["trade_id"],
                "signal_id":   order.get("signal_id"),
                "status":      "cancelled",
                "status_note": "Cancelled by kill switch",
            })
        self._pending_orders.clear()

        log.info(
            "KILL SWITCH: Closed %d positions, cancelled %d pending orders",
            len(results), cancelled,
        )
        return {
            "status":           "ok",
            "positions_closed": len(results),
            "orders_cancelled": cancelled,
            "results":          results,
        }


# ── Helpers ───────────────────────────────────────────────────────────────────

def _parse_dt(value) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            log.warning("_parse_dt: could not parse %r", value)
    return None