"""
Market Feed — Subscribes to Kotak Neo websocket for real-time tick data.
Provides live LTP to paper and real trading engines.
Stores every tick for backtesting.

MIGRATION:
Uses the modern async SFeedWebSocket and OrderFeedWebSocket introduced in kotakneoapi v2.2.0.
Legacy callback methods (start() with setup_callbacks) have been replaced by async tasks.
"""
import asyncio
import logging
import re
import urllib.request
import json
from typing import Callable
from datetime import datetime, timezone, time as dt_time, date as dt_date, timedelta
from zoneinfo import ZoneInfo
import time

try:
    from neo_api_client.websocket.feed import WsToken, SFeedScrip
    from neo_api_client.websocket.orderfeed import OrderUpdate, PositionUpdate
except ImportError:
    pass

from . import database as db
from .config import Config

log = logging.getLogger(__name__)

TICK_BUFFER_SIZE          = 50
HEARTBEAT_INTERVAL        = 30
HEARTBEAT_STALE_THRESHOLD = 60
RECONNECT_WAIT_S          = 15
MAX_RECONNECT_ATTEMPTS    = 5

# Feed Freshness thresholds (dashboard health panel).
# No Indian exchange trades outside this window. NSE's marketStatus endpoint
# has been observed returning "open" for every segment at 07:50 IST, so the
# API alone cannot be trusted to answer "is the market open".
TRADING_WINDOW_START = dt_time(9, 0)     # MCX opens 09:00, equity pre-open 09:00
TRADING_WINDOW_END   = dt_time(23, 45)   # MCX closes 23:30; 15 min buffer


def _outside_trading_window(now_dt: datetime) -> bool:
    """True when no Indian exchange can be trading.

    Weekends are included. On 2026-11-19 the live NSE API claimed every
    segment was open at 07:50 IST; trusting it kept the feed in "live" mode
    all night, where the heartbeat watchdog found no book ticks and rebuilt
    both sockets every 75 s (~48 reconnects/hour).
    """
    if now_dt.weekday() >= 5:
        return True
    t = now_dt.time()
    return t < TRADING_WINDOW_START or t > TRADING_WINDOW_END


STALE_AFTER_SECS  = 120   # packets arrived then stopped = feed-level failure
FROZEN_AFTER_SECS = 180   # packets arriving but the exchange trade time has
                          # not advanced: our LTP (and therefore the candles)
                          # is frozen even though the socket looks healthy

_IST           = ZoneInfo("Asia/Kolkata")
_MARKET_OPEN   = dt_time(9,  0)
# Feed stays up through the MCX evening session (commodities trade till
# 23:30 IST). Equity ticks simply stop after 15:30 — harmless.
_MARKET_CLOSE  = dt_time(23, 30)

_OPT_SUFFIX_RE = re.compile(r"(CE|PE)$")


def _is_option_leg(info: dict) -> bool:
    """True for derivative OPTION contracts, False for a book's own tape.

    A book's tape is its spot (nse_cm) or front-month futures (mcx_fo, which
    the engine subscribes under the canonical symbol, e.g. CRUDEOIL). Only
    CE/PE legs are demoted to informational freshness — futures stay judged
    as books, because that tick IS the book's price.
    """
    sym = str(info.get("symbol") or "").upper().strip()
    seg = str(info.get("exchange_segment") or "").lower()
    if seg.endswith("_cm"):
        return False
    return bool(seg.endswith("_fo")) and bool(_OPT_SUFFIX_RE.search(sym))


def _segment_family(seg: str) -> str:
    """'commodity' for MCX, 'equity' for everything NSE/BSE."""
    return "commodity" if "mcx" in str(seg or "").lower() else "equity"


class MarketFeed:
    """Manages Kotak Neo async websocket subscriptions for live market and order data."""

    def __init__(self, kotak_trader=None):
        self.kotak                = kotak_trader
        self._subscriptions:       dict[str, dict]  = {}
        self._tick_callbacks:      list[Callable]   = []
        self._raw_tick_callbacks:  list[Callable]   = []
        self._order_callbacks:     list[Callable]   = []
        self._running              = False
        self._tick_buffer:         list[dict]       = []
        self._loop:                asyncio.AbstractEventLoop | None = None
        self._pending_subs:        list[dict]       = []
        self._last_tick_time:      float            = 0.0
        # Book-scoped twin: advanced only by spot/index/futures packets. An
        # illiquid option leg (or an expired series still in the registry) can
        # keep the global clock green while every book we trade is dead.
        self._last_book_tick_time: float            = 0.0
        self._started_once         = False
        self._session_expired       = False

        self._reconnect_callback:  Callable | None  = None
        self._on_connect_callbacks: list[Callable]  = []
        self._last_close_time:     float            = 0.0
        self._reconnect_attempts:  int              = 0
        self._needs_relogin:       bool             = False

        # Index subscriptions (kotakneoapi v3 serves indices ONLY via the
        # subscribe_index channel, addressed by NAME — numeric scrip tokens
        # return empty pictures. Live bug 2026-10-12: SENSEX header stuck at 0.)
        # key -> {name, symbol, exchange_segment}
        self._index_subs:        dict[str, dict]  = {}
        self._pending_index_subs: list[dict]      = []
        self._last_index_tick_time: float         = 0.0

        self._nse_holidays_cache:  set[str]         = set()
        self._nse_holidays_fetched_date: dt_date | None = None

        # Live Market Status Cache (from NSE marketStatus API)
        self._market_status_cache: dict[str, str]       = {}
        self._market_status_fetched_ts: float           = 0.0
        
        # Async Tasks
        self._sfeed_task: asyncio.Task | None = None
        self._orderfeed_task: asyncio.Task | None = None
        self._watchdog_task: asyncio.Task | None = None
        self._holiday_task: asyncio.Task | None = None
        self._sfeed_ws = None

        # OrderFeed liveness. The socket drops every ~14 min in practice, so
        # connect age and the close code are the only way to tell "idle" from
        # "flapping". Bounded list of connect times keeps reconnects/hour cheap.
        self._of_ws = None
        self._of_connects: list[float] = []
        self._of_msgs: int = 0
        self._of_last_msg_at: float = 0.0
        self._of_last_close_code = None
        self._of_last_close_reason: str = ""
        self._of_last_close_at: float = 0.0

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def is_connected(self) -> bool:
        """True only while the SFeed socket is actually open.

        _sfeed_ws keeps a stale handle after the peer drops it (cleared only
        when the task exits), and _running stays true across nightly
        disconnects — so neither is a connection signal. Ask the socket.
        """
        ws = self._sfeed_ws
        return bool(ws and getattr(ws, "is_connected", False))

    def order_feed_stats(self) -> dict:
        """OrderFeed connection state for the dashboard. Never raises."""
        now = time.time()
        conn_at = self._of_connects[-1] if self._of_connects else 0.0
        recent = [t for t in self._of_connects if now - t <= 3600]
        return {
            "connected": bool(self._of_ws
                              and getattr(self._of_ws, "is_connected", False)),
            "connected_at": conn_at or None,
            "connect_age_secs": round(now - conn_at, 1) if conn_at else None,
            "reconnects_1h": max(0, len(recent) - 1),
            "connects": len(self._of_connects),
            "msgs": self._of_msgs,
            "last_msg_age_secs": (round(now - self._of_last_msg_at, 1)
                                  if self._of_last_msg_at else None),
            "last_close_code": self._of_last_close_code,
            "last_close_reason": (self._of_last_close_reason or None),
            "last_close_age_secs": (round(now - self._of_last_close_at, 1)
                                    if self._of_last_close_at else None),
        }

    @property
    def seconds_since_last_tick(self) -> float:
        """Seconds since the last LTP tick (inf if never received)."""
        if not self._last_tick_time:
            return float("inf")
        return time.time() - self._last_tick_time

    @property
    def seconds_since_last_book_tick(self) -> float:
        """Seconds since the last BOOK (spot/index/front-month futures) tick.

        inf until the first book packet of the session: pre-open there is
        nothing to judge, and callers must treat inf as "not yet measurable",
        never as "dead".
        """
        if not self._last_book_tick_time:
            return float("inf")
        return time.time() - self._last_book_tick_time

    def add_tick_callback(self, callback: Callable):
        if callback not in self._tick_callbacks:
            self._tick_callbacks.append(callback)

    def remove_tick_callback(self, callback: Callable):
        if callback in self._tick_callbacks:
            self._tick_callbacks.remove(callback)

    def add_raw_tick_callback(self, callback: Callable):
        if callback not in self._raw_tick_callbacks:
            self._raw_tick_callbacks.append(callback)

    def set_reconnect_callback(self, callback: Callable):
        self._reconnect_callback = callback

    def add_on_connect_callback(self, callback: Callable):
        """Register a callback fired when the SFeed WS (re)connects.

        Use to reset stale-tick baselines in downstream consumers so the
        first tick after a reconnect isn't wrongly rejected.
        """
        if callback not in self._on_connect_callbacks:
            self._on_connect_callbacks.append(callback)

    def add_order_callback(self, callback: Callable):
        if callback not in self._order_callbacks:
            self._order_callbacks.append(callback)

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def start(self):
        """Set up async websocket tasks with Kotak Neo. Call ONCE after login."""
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            return False

        if not self.kotak or not self.kotak.is_authenticated:
            log.warning("Cannot start market feed — Kotak not authenticated")
            return False

        if self._started_once:
            log.warning("start() called more than once — ignoring.")
            return False
        
        self._started_once = True
        self._session_expired = False
        self._running = True
        
        self._sfeed_task = self._loop.create_task(self._run_sfeed())
        self._orderfeed_task = self._loop.create_task(self._run_orderfeed())
        self._watchdog_task = self._loop.create_task(self._heartbeat_watchdog())
        self._holiday_task = self._loop.create_task(self._refresh_holidays_loop())

        log.info("Market feed: Async tasks started")
        return True

    def stop(self, clear_callbacks: bool = False):
        """Intentionally stop the market feed tasks.

        Callbacks are PRESERVED by default so a subsequent start() +
        resubscribe restores the full pipeline. Pass clear_callbacks=True
        only on final shutdown.
        """
        self._running = False
        self._flush_tick_buffer()

        if self._sfeed_task:
            self._sfeed_task.cancel()
        if self._orderfeed_task:
            self._orderfeed_task.cancel()
        if self._watchdog_task:
            self._watchdog_task.cancel()
        if self._holiday_task:
            self._holiday_task.cancel()

        if clear_callbacks:
            self._tick_callbacks.clear()
            self._raw_tick_callbacks.clear()
            self._order_callbacks.clear()
            self._reconnect_callback = None

        log.info("Market feed stopped intentionally (callbacks %s)",
                 "cleared" if clear_callbacks else "preserved")

    def shutdown(self):
        """Final shutdown — stop tasks and drop all callbacks."""
        self.stop(clear_callbacks=True)

    # ── WebSocket Tasks ───────────────────────────────────────────────────────

    async def _run_sfeed(self):
        """Main loop for SFeed WebSocket."""
        while self._running:
            if self._session_expired:
                await asyncio.sleep(5)
                continue
            
            try:
                async with self.kotak.client.create_websocket() as ws:
                    self._sfeed_ws = ws
                    self._last_close_time = 0.0
                    self._reconnect_attempts = 0

                    # Notify downstream consumers (e.g. candle_builder) that
                    # the WS reconnected so they can reset stale baselines.
                    for cb in self._on_connect_callbacks:
                        try:
                            cb()
                        except Exception:
                            log.exception("on-connect callback failed")
                    
                    # Flush pending subscriptions
                    tokens_to_sub = []
                    for s in self._pending_subs:
                        tokens_to_sub.append(WsToken(s["exchange_segment"], str(s["instrument_token"]).strip()))
                    self._pending_subs.clear()
                    
                    # Plus known active subs (index keys live in _subscriptions
                    # too but go through the indices channel, not scrips)
                    for tk, info in self._subscriptions.items():
                        if tk.startswith("IDX:"):
                            continue
                        tokens_to_sub.append(WsToken(info.get("exchange_segment", "bse_fo"), str(tk).strip()))

                    # Index subscriptions go through subscribe_index (by name)
                    idx_to_sub = []
                    for s in self._pending_index_subs:
                        idx_to_sub.append(WsToken(s["exchange_segment"], s["name"]))
                    self._pending_index_subs.clear()
                    for key, info in self._index_subs.items():
                        idx_to_sub.append(WsToken(info["exchange_segment"], info["name"]))
                    idx_to_sub = list(set(idx_to_sub))
                        
                    # Deduplicate tokens
                    tokens_to_sub = list(set(tokens_to_sub))
                        
                    if tokens_to_sub:
                        await ws.subscribe_scrips(tokens_to_sub)
                        log.info(f"Subscribed to {len(tokens_to_sub)} tokens on SFeed connect")

                    if idx_to_sub:
                        await ws.subscribe_index(idx_to_sub)
                        log.info(f"Subscribed to {len(idx_to_sub)} indices on SFeed connect")

                    async for message in ws:
                        if not self._running:
                            break

                        # Index messages (type 'index') are keyed by NAME, not
                        # by our numeric token — route them to the IDX bucket.
                        msg_type = getattr(message, "type", "")
                        if msg_type == "index":
                            iname = str(getattr(message, "name", "") or "")
                            iex = str(getattr(message, "exchange_segment", "") or "").lower()
                            seen_idx = getattr(self, "_idx_names_logged", None)
                            if seen_idx is None:
                                seen_idx = self._idx_names_logged = set()
                            if (iname, iex) not in seen_idx:
                                seen_idx.add((iname, iex))
                                log.warning(
                                    "Index message arrived: name=%r exchange=%s "
                                    "token=%s ltp=%s",
                                    iname, iex,
                                    getattr(message, "instrument_token", ""),
                                    getattr(message, "last_traded_price", ""),
                                )
                        if msg_type == "index":
                            iname = str(getattr(message, "name", "") or "").upper()
                            idx_key = self._index_key_for(
                                iname, str(getattr(message, "exchange_segment", "") or ""))
                            if idx_key is None and "SENSEX" in iname:
                                idx_key = "IDX:SENSEX"
                                self._subscriptions.setdefault(idx_key, {
                                    "symbol": "SENSEX", "ltp": 0,
                                    "last_update": None, "exchange_segment": "nse_cm",
                                })
                            if idx_key is None:
                                continue
                            if not idx_key.startswith("IDX:"):
                                idx_key = f"IDX:{idx_key}"
                            tick = {
                                "tk": idx_key,
                                "ltp": float(getattr(message, "last_traded_price", 0) or 0),
                                "v": 0,
                                "avg": 0.0,
                                "ltt": int(getattr(message, "last_trade_time", 0) or 0),
                                "o": float(getattr(message, "open_price", 0) or 0),
                                "h": float(getattr(message, "high_price", 0) or 0),
                                "l": float(getattr(message, "low_price", 0) or 0),
                                "c": float(getattr(message, "close_price", 0) or 0),
                            }
                            if tick["ltp"] > 0:
                                self._last_index_tick_time = time.time()
                            self._process_tick(tick)
                            continue

                        # Duck typing to handle both SFeedScrip and SFeedIndex, or unexpected types
                        if hasattr(message, "instrument_token") and hasattr(message, "last_traded_price"):
                            tick = {
                                "tk": str(getattr(message, "instrument_token", "")),
                                "ltp": float(getattr(message, "last_traded_price", 0) or 0),
                                "v": int(getattr(message, "volume_traded_today", 0) or 0),
                                # Exchange-computed session VWAP, already in the
                                # packet (SFeedScrip.average_trade_price). Indices
                                # have no such field — see the index branch above.
                                "avg": float(getattr(message, "average_trade_price", 0) or 0),
                                "ltt": int(getattr(message, "last_trade_time", 0) or 0),
                                "o": float(getattr(message, "open_price", 0) or 0),
                                "h": float(getattr(message, "high_price", 0) or 0),
                                "l": float(getattr(message, "low_price", 0) or 0),
                                "c": float(getattr(message, "close_price", 0) or 0),
                            }
                            # Diagnostic: index/subscribed tokens arriving with
                            # zero price (first occurrence per token). Tells us
                            # whether the token is wrong or the feed is empty.
                            if tick["ltp"] <= 0 and tick["tk"] in self._subscriptions:
                                seen = getattr(self, "_zero_logged", None)
                                if seen is None:
                                    seen = self._zero_logged = set()
                                if tick["tk"] not in seen:
                                    seen.add(tick["tk"])
                                    log.warning(
                                        "Zero-price tick for subscribed token %s "
                                        "(type=%s name=%s) — token may be wrong "
                                        "for this feed version",
                                        tick["tk"], type(message).__name__,
                                        getattr(message, "name", ""),
                                    )
                            self._process_tick(tick)
                        else:
                            log.debug(f"SFeed unhandled message type: {type(message)} -> {message}")
                            
            except asyncio.CancelledError:
                break
            except Exception as e:
                if self._running:
                    log.error(f"SFeed websocket exception: {e}")
                    self._last_close_time = time.time()
                await asyncio.sleep(5)
        self._sfeed_ws = None

    async def _run_orderfeed(self):
        """Main loop for OrderFeed WebSocket."""
        while self._running:
            if self._session_expired:
                await asyncio.sleep(5)
                continue
                
            try:
                async with self.kotak.client.create_order_feed() as ws:
                    log.info("OrderFeed websocket connected")
                    _of_t0, _of_msgs = time.time(), 0
                    self._of_ws = ws
                    self._of_connects.append(_of_t0)
                    self._of_connects = self._of_connects[-50:]
                    async for message in ws:
                        _of_msgs += 1
                        self._of_last_msg_at = time.time()
                        if not self._running:
                            break
                        
                        if isinstance(message, OrderUpdate):
                            # Ensure we output in the dict format the legacy code expects
                            try:
                                data = message.model_dump().get("data", {})
                            except AttributeError:
                                data = message.data.model_dump() if hasattr(message.data, "model_dump") else getattr(message, "data", {})
                                
                            if "order_id" in data and "nOrdNo" not in data:
                                data["nOrdNo"] = data["order_id"]
                            if "order_status" in data and "ordSt" not in data:
                                data["ordSt"] = data["order_status"]
                                
                            payload = {"data": data}
                            self._dispatch_order_event(payload)
                            
                        elif isinstance(message, PositionUpdate):
                            pass
                            
                        elif isinstance(message, dict):
                            self._dispatch_order_event(message)

                    # The SDK stops iterating on a socket close, so the loop
                    # ends here with no record of why. Capture duration, volume
                    # and the close frame before __aexit__ clears the socket.
                    if self._running:
                        _raw = getattr(ws, "_ws", None)
                        self._of_msgs = _of_msgs
                        self._of_last_close_code = getattr(_raw, "close_code", None)
                        self._of_last_close_reason = (
                            getattr(_raw, "close_reason", "") or "")
                        self._of_last_close_at = time.time()
                        log.info(
                            "OrderFeed websocket closed after %.0fs "
                            "(%d msgs, code=%s reason=%r) — reconnecting",
                            time.time() - _of_t0, _of_msgs,
                            self._of_last_close_code,
                            self._of_last_close_reason,
                        )
                # Back off briefly so a server that closes immediately can't
                # turn this into a hot reconnect loop.
                if self._running:
                    await asyncio.sleep(1)
            except asyncio.CancelledError:
                break
            except Exception as e:
                if self._running:
                    self._of_ws = None
                    self._of_last_close_code = None
                    self._of_last_close_reason = f"{type(e).__name__}: {e}"[:120]
                    self._of_last_close_at = time.time()
                    log.error(f"OrderFeed websocket exception: {e}")
                await asyncio.sleep(5)

    # ── Subscription ──────────────────────────────────────────────────────────

    def subscribe_instrument(self, token: str, symbol: str, exchange_segment: str = "bse_fo",
                             expiry=None) -> bool:
        """Subscribe one instrument. Returns False when skipped.

        `expiry` (broker epoch seconds or an ISO date) prunes contracts that
        have already expired: the re-subscribe pass rebuilds legs from the
        signals table, so last week's weeklies would otherwise be re-subscribed
        every restart, sit silent forever, and read as a dead feed.
        """
        if self._expiry_passed(expiry):
            log.info("skipping expired instrument %s (token %s, expiry %s)",
                     symbol, token, expiry)
            return False
        token_str = str(token)
        if token_str not in self._subscriptions:
            self._subscriptions[token_str] = {
                "symbol":           symbol,
                "ltp":              0,
                "last_update":      None,
                "last_trade_ts":    None,
                "exchange_segment": exchange_segment,
            }
        
        sub_item = {"instrument_token": token_str, "exchange_segment": exchange_segment}
        if self._running and self._sfeed_ws:
            tk_obj = WsToken(exchange_segment, token_str)
            if self._loop and not self._loop.is_closed():
                self._loop.create_task(self._sfeed_ws.subscribe_scrips([tk_obj]))
                log.info("Subscribed to %s (%s) on %s", symbol, token_str, exchange_segment)
        else:
            if sub_item not in self._pending_subs:
                self._pending_subs.append(sub_item)
            log.info("Queued subscription for %s (%s)", symbol, token_str)
        return True

    # A real expiry can only be a few weeks in the past. Anything older is a
    # data defect, not an expired contract: the cached nse_fo master carries
    # 1479911400 (2016-11-23) on rows whose own ref key says 23NOV26, i.e. the
    # epoch column is exactly 10 years stale for every NSE F&O strike. Trusting
    # it unsubscribed five live Nov-2026 legs on 2026-11-06.
    _EXPLAUSIBLE_AGE_DAYS = 400

    @staticmethod
    def _expiry_passed(expiry) -> bool:
        """True only when the expiry is unambiguously a recently-past date.

        Unknown, unparseable, or implausibly old values subscribe as before: a
        corrupt contract master must never orphan a live contract — that
        failure mode is worse than a silent leg in the registry, which the
        book-level freshness check already refuses to blame.
        """
        if expiry in (None, "", 0):
            return False
        exp_d = None
        try:
            if isinstance(expiry, (int, float)) or (
                    isinstance(expiry, str) and expiry.replace(".", "").isdigit()):
                secs = float(expiry)
                if secs > 1e11:          # milliseconds
                    secs /= 1000.0
                if secs < 1e9:           # 1970s placeholder / not a real date
                    return False
                exp_d = datetime.fromtimestamp(secs, timezone.utc).astimezone(_IST).date()
            else:
                text = str(expiry).strip()
                try:
                    exp_d = dt_date.fromisoformat(text.replace("Z", "")[:10])
                except ValueError:
                    for fmt in ("%d-%b-%Y", "%d/%m/%Y", "%d-%m-%Y"):
                        try:
                            exp_d = datetime.strptime(text, fmt).date()
                            break
                        except ValueError:
                            continue
        except (ValueError, OSError, OverflowError):
            return False
        if exp_d is None:
            return False
        today = datetime.now(_IST).date()
        if (today - exp_d).days > MarketFeed._EXPLAUSIBLE_AGE_DAYS:
            return False
        return exp_d < today

    def subscribe_index(self, token: str, symbol: str):
        self.subscribe_instrument(token, symbol, exchange_segment="bse_cm")

    #: Feed names don't mirror our symbols ("Nifty Bank" vs BANKNIFTY), so
    #: match on distinctive aliases; bare "NIFTY"/"BANK" would misroute
    #: sibling indices sharing the words.
    _IDX_ALIASES = {
        "SENSEX": ("SENSEX",),
        "NIFTY": ("NIFTY50",),
        "BANKNIFTY": ("NIFTYBANK", "BANKNIFTY"),
        "FINNIFTY": ("FINSERVICE", "FINNIFTY"),
    }

    def _index_key_for(self, iname: str, exchange: str):
        """Registry key for an incoming index name, preferring the entry that
        was subscribed on the exchange the packet actually arrived from.

        Name-only matching used to `break` on the first alias hit, which is
        insertion order: SENSEX is subscribed twice (nse_cm then bse_cm), so
        every print landed in `IDX:SENSEX` and `IDX:SENSEX-BSE` could never be
        updated — the freshness panel then reported a live book as awaiting
        its first tick. Falls back to the first alias match when no registered
        entry carries this exchange, so an unexpected segment can never leave
        an index unrouted.
        """
        flat = str(iname or "").upper().replace(" ", "")
        ex = str(exchange or "").lower()
        first = None
        for key, info in self._index_subs.items():
            sym = str(info.get("symbol") or "").upper().replace(" ", "")
            aliases = self._IDX_ALIASES.get(sym, (sym,))
            if not sym or not any(a in flat or flat in a for a in aliases):
                continue
            if first is None:
                first = key
            if ex and str(info.get("exchange_segment") or "").lower() == ex:
                return key
        return first

    def subscribe_index_name(self, key: str = "SENSEX", name: str = "SENSEX",
                             symbol: str = "SENSEX", exchange_segment: str = "nse_cm"):
        """Subscribe an index through the v3 indices channel (by NAME).

        Numeric scrip tokens do NOT yield index data on kotakneoapi v3 —
        they stream back empty SFeedScrip pictures (SENSEX header stuck at 0,
        live bug 2026-10-12). Ticks land in _subscriptions["IDX:<key>"] with
        the plain symbol so the WS broadcast path is unchanged.
        """
        idx_key = f"IDX:{key}"
        self._subscriptions[idx_key] = {
            "symbol":           symbol,
            "ltp":              self._subscriptions.get(idx_key, {}).get("ltp", 0),
            "last_update":      None,
            "exchange_segment": exchange_segment,
        }
        self._index_subs[key] = {"name": name, "symbol": symbol,
                                 "exchange_segment": exchange_segment}
        sub_item = {"exchange_segment": exchange_segment, "name": name}
        if self._running and self._sfeed_ws:
            if self._loop and not self._loop.is_closed():
                self._loop.create_task(
                    self._sfeed_ws.subscribe_index([WsToken(exchange_segment, name)]))
                log.info("Subscribed index %s (%s) on %s", symbol, name, exchange_segment)
        else:
            if sub_item not in self._pending_index_subs:
                self._pending_index_subs.append(sub_item)
            log.info("Queued index subscription for %s (%s)", symbol, name)

    def subscribe_batch(self, tokens: list[dict]):
        for item in tokens:
            tk = str(item["instrument_token"])
            self._subscriptions[tk] = {
                "symbol":           item.get("symbol", ""),
                "ltp":              0,
                "last_update":      None,
                "exchange_segment": item["exchange_segment"],
            }
            
        if self._running and self._sfeed_ws:
            tk_objs = [WsToken(t["exchange_segment"], str(t["instrument_token"])) for t in tokens]
            if self._loop and not self._loop.is_closed():
                self._loop.create_task(self._sfeed_ws.subscribe_scrips(tk_objs))
                log.info("Batch-subscribed to %d instruments", len(tk_objs))
        else:
            for s in tokens:
                s_item = {"instrument_token": str(s["instrument_token"]), "exchange_segment": s["exchange_segment"]}
                if s_item not in self._pending_subs:
                    self._pending_subs.append(s_item)
            log.info("Queued %d subscriptions", len(tokens))

    def unsubscribe_instrument(self, token: str):
        token_str = str(token)
        # Also drop a queued subscription: unsubscribing before the socket
        # connects would otherwise resurrect the token on connect.
        self._pending_subs = [s for s in self._pending_subs
                              if str(s.get("instrument_token")) != token_str]
        if token_str in self._subscriptions:
            seg = self._subscriptions[token_str].get("exchange_segment", "bse_fo")
            del self._subscriptions[token_str]
            if self._running and self._sfeed_ws and self._loop and not self._loop.is_closed():
                tk_obj = WsToken(seg, token_str)
                self._loop.create_task(self._sfeed_ws.unsubscribe_scrips([tk_obj]))

    # ── Data Access ───────────────────────────────────────────────────────────

    def get_ltp(self, token: str) -> float:
        return self._subscriptions.get(str(token), {}).get("ltp", 0)

    def get_all_ticks(self) -> dict:
        return dict(self._subscriptions)

    def feed_freshness(self) -> dict:
        """Dashboard health input, judged per BOOK instead of per instrument.

        Three separate signals, because they mean three different things:

        - stale  = a BOOK whose packets arrived and then stopped >120s. The
          real feed-death signal (Nov 2-3: socket alive, nothing delivered).
        - leg_stale = silent option legs. An ATM weekly that nobody trades
          for 20 minutes, or an expired series still in the registry, is not a
          feed failure — the book's own spot/futures leg tells us that. So it
          is reported, never allowed to paint the bulb red.
        - frozen = packets arriving, but the exchange trade time has not
          advanced. The socket looks healthy while our LTP (and the candles
          built from it) is stuck — invisible to an arrival-only check.

        never_ticked = not open yet (pre-open, fresh restart, dead instrument).

        Judgement is per symbol over its FRESHEST subscription: a rolled
        front month lingers in the registry until the rollover prunes it, and
        one silent corpse must not paint a live book red (live bug 2026-12-08:
        expired Nov GOLDM/NATGASMINI futures kept both books "stale" while
        the Feb/Dec contracts ticked normally).
        """
        now = datetime.now(timezone.utc)
        ages: dict[str, list] = {}
        trade_ages: dict[str, list] = {}
        leg_stale: set[str] = set()
        legs = 0
        for info in self._subscriptions.values():
            if not isinstance(info, dict):
                continue
            sym = str(info.get("symbol") or "")
            if not sym:
                continue
            is_leg = _is_option_leg(info)
            raw = info.get("last_update")
            age = None
            if raw:
                try:
                    dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                    age = max(0.0, (now - dt).total_seconds())
                except ValueError:
                    age = None
            if is_leg:
                legs += 1
                if age is not None and age > STALE_AFTER_SECS:
                    leg_stale.add(sym)
                continue
            ages.setdefault(sym, []).append(age)
            if age is not None and age <= STALE_AFTER_SECS:
                trade_ts = info.get("last_trade_ts")
                if trade_ts:
                    try:
                        trade_age = time.time() - float(trade_ts)
                    except (TypeError, ValueError):
                        trade_age = None
                    if trade_age is not None:
                        trade_ages.setdefault(sym, []).append(trade_age)

        worst = 0.0
        stale: set[str] = set()
        never: set[str] = set()
        frozen: set[str] = set()
        for sym, seen in ages.items():
            live = [a for a in seen if a is not None]
            if not live:
                never.add(sym)
                continue
            freshest = min(live)
            worst = max(worst, freshest)
            if freshest > STALE_AFTER_SECS:
                stale.add(sym)
                continue
            tas = trade_ages.get(sym) or []
            if tas and min(tas) > FROZEN_AFTER_SECS:
                frozen.add(sym)
        return {"worst_age_secs": round(worst, 1),
                "stale_symbols": sorted(stale)[:10], "stale_count": len(stale),
                "never_symbols": sorted(never)[:10],
                "never_ticked_count": len(never),
                "leg_count": legs,
                "leg_stale_symbols": sorted(leg_stale)[:10],
                "leg_stale_count": len(leg_stale),
                "frozen_symbols": sorted(frozen)[:10],
                "frozen_count": len(frozen),
                "stale_after_secs": STALE_AFTER_SECS}

    # ── Events ────────────────────────────────────────────────────────────────

    def _dispatch_order_event(self, payload: dict):
        if not isinstance(payload, dict):
            return
        if not self._order_callbacks:
            return
        for cb in self._order_callbacks:
            if self._loop and not self._loop.is_closed():
                # payload format historically expected: {"data": {...}} or flat dict
                if "data" not in payload and ("nOrdNo" in payload or "ordSt" in payload):
                    payload = {"data": payload}
                # The callback might be async or sync depending on implementation
                # The real_trader handle_order_feed is usually sync but runs in thread, or async.
                # In main.py it uses asyncio.run_coroutine_threadsafe. Since we are in async task:
                if asyncio.iscoroutinefunction(cb):
                    self._loop.create_task(cb(payload))
                else:
                    try:
                        cb(payload)
                    except Exception as e:
                        log.error(f"Error in order callback: {e}")

    # ── Live Market Status & Holiday helpers ───────────────────────────────────

    def _get_market_state(self) -> dict[str, str]:
        """Fetch live exchange status (Capital Market, Commodity, etc.) from NSE API.
        Cached for 60 seconds to avoid unnecessary network traffic.
        """
        now = time.time()
        if (now - self._market_status_fetched_ts) < 60 and self._market_status_cache:
            return self._market_status_cache

        url = "https://www.nseindia.com/api/marketStatus"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read())
            status_map = {}
            for item in data.get("marketState", []):
                mkt = item.get("market")
                st = item.get("marketStatus")
                if mkt and st:
                    status_map[mkt.lower()] = st.lower()
            if status_map:
                self._market_status_cache = status_map
                self._market_status_fetched_ts = now
                return status_map
        except Exception:
            pass
        return self._market_status_cache

    def _segment_families_open(self) -> set[str]:
        """{'equity'|'commodity'} of exchange families trading right now.

        Mirrors `_is_active_market_open` but returns the families instead of a
        yes/no, so the watchdog can ask "whose books should be ticking?".
        """
        now_dt = datetime.now(_IST)
        if (_outside_trading_window(now_dt)
                or self._is_market_holiday_cached(now_dt.date())):
            return set()
        t = now_dt.time()
        fams: set[str] = set()
        mkt_state = self._get_market_state()
        if mkt_state:
            if mkt_state.get("capital market") == "open":
                fams.add("equity")
            if mkt_state.get("commodity") == "open":
                fams.add("commodity")
            return fams
        if dt_time(9, 15) <= t <= dt_time(15, 30):
            fams.add("equity")
        if dt_time(9, 0) <= t <= dt_time(23, 30):
            fams.add("commodity")
        return fams

    def _open_book_tick_age(self) -> float | None:
        """Age of the newest book tick in an exchange family that is open.

        None means "nothing to judge": e.g. 19:00 IST with only MCX *option*
        legs subscribed. Commodity is open until 23:30, but option legs are
        not books, so the old global clock aged out and rebuilt both sockets
        every 75 s for the whole evening — which also flapped the order feed
        and painted the dashboard red for no reason.
        """
        open_fams = self._segment_families_open()
        if not open_fams:
            return None
        newest = None
        for info in list(self._subscriptions.values()):
            if _is_option_leg(info):
                continue
            if _segment_family(info.get("exchange_segment")) not in open_fams:
                continue
            ts = float(info.get("last_tick_ts") or 0.0)
            if ts and (newest is None or ts > newest):
                newest = ts
        # Index channels are books too (spot proxies) and arrive outside
        # _subscriptions.
        if "equity" in open_fams and self._last_index_tick_time:
            if newest is None or self._last_index_tick_time > newest:
                newest = self._last_index_tick_time
        if newest is None:
            return None
        return time.time() - newest

    def _is_active_market_open(self) -> bool:
        """Check whether the market is open for our actively subscribed instruments.
        Uses live NSE API if available; falls back to exchange trading hours.
        """
        now_dt = datetime.now(_IST)
        today = now_dt.date()
        now_time = now_dt.time()

        # Time, weekday and the holiday calendar are authoritative outside
        # exchange hours. The live API is only consulted inside the window,
        # where a bogus "open" cannot cause overnight reconnect churn.
        if _outside_trading_window(now_dt) or self._is_market_holiday_cached(today):
            return False

        # Collect subscribed segments
        segments = set()
        for sub in self._subscriptions.values():
            seg = sub.get("exchange_segment")
            if seg:
                segments.add(seg.lower())
        for idx in self._index_subs.values():
            seg = idx.get("exchange_segment")
            if seg:
                segments.add(seg.lower())

        has_commodity = any("mcx" in s for s in segments)
        has_equity = any(s in ("nse_cm", "bse_cm", "nse_fo", "bse_fo") for s in segments) or not segments

        # 1. Query live API status
        mkt_state = self._get_market_state()
        if mkt_state:
            cap_open = mkt_state.get("capital market") == "open"
            com_open = mkt_state.get("commodity") == "open"

            if has_equity and cap_open:
                return True
            if has_commodity and com_open:
                return True
            return False

        # 2. Fallback to standard market hours if API is unreachable
        if self._is_market_holiday_cached(today):
            return False

        if has_equity and dt_time(9, 15) <= now_time <= dt_time(15, 30):
            return True
        if has_commodity and dt_time(9, 0) <= now_time <= dt_time(23, 30):
            return True

        return False

    def _is_market_holiday_cached(self, today: dt_date) -> bool:
        """Holiday lookup with no I/O.

        The calendar is refreshed by _refresh_holidays_loop in a worker
        thread. An empty cache means "not a holiday": a failed fetch must
        never stop the feed on a real trading day.
        """
        if today.weekday() >= 5:
            return True
        return today.isoformat() in self._nse_holidays_cache

    async def _refresh_holidays_loop(self) -> None:
        """Keep the NSE holiday calendar warm without blocking the loop.

        _fetch_nse_holidays uses urllib with a 10 s timeout; running it from
        the watchdog could freeze the event loop for the whole timeout — the
        exact failure class that took the bot down on 2026-11-18.
        """
        while self._running:
            try:
                today = datetime.now(_IST).date()
                if self._nse_holidays_fetched_date != today:
                    await asyncio.to_thread(self._fetch_nse_holidays)
                    if self._nse_holidays_cache:
                        self._nse_holidays_fetched_date = today
                        log.info("Holiday calendar loaded: %d NSE holidays",
                                 len(self._nse_holidays_cache))
                await asyncio.sleep(6 * 3600)
            except asyncio.CancelledError:
                break
            except Exception:
                log.exception("holiday calendar refresh failed")
                await asyncio.sleep(600)

    def _fetch_nse_holidays(self):
        url = "https://api.upstox.com/v2/market/holidays"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read())
            if data.get("status") == "success":
                self._nse_holidays_cache = {
                    h["date"] for h in data["data"]
                    if h.get("holiday_type") == "TRADING_HOLIDAY" and "NSE" in h.get("closed_exchanges", [])
                }
        except Exception:
            pass

    # ── Heartbeat Watchdog ────────────────────────────────────────────────────

    def _trigger_reconnect(self):
        if not self._reconnect_callback:
            return
        if not self._loop or self._loop.is_closed():
            return
        if self._reconnect_attempts >= MAX_RECONNECT_ATTEMPTS:
            log.error("Max reconnect attempts reached.")
            return

        self._reconnect_attempts += 1
        try:
            self._loop.create_task(self._reconnect_callback())
        except Exception:
            log.exception("Failed to schedule reconnect callback")

    async def _heartbeat_watchdog(self):
        """Async watchdog task."""
        while self._running:
            await asyncio.sleep(HEARTBEAT_INTERVAL)

            # Check if active market is open via live API
            market_open = self._is_active_market_open()

            if not market_open:
                if not self._session_expired:
                    self._session_expired = True
                    self._flush_tick_buffer()
                    log.info("Market closed for active segments — WS paused until market opens")
                    if self._sfeed_task: self._sfeed_task.cancel()
                    if self._orderfeed_task: self._orderfeed_task.cancel()
                    self._sfeed_task = self._loop.create_task(self._run_sfeed())
                    self._orderfeed_task = self._loop.create_task(self._run_orderfeed())
                # Paused while closed: both clocks must not age out, or the
                # stale check fires the moment the market reopens.
                self._last_tick_time = self._last_book_tick_time = time.time()
                continue

            if self._session_expired:
                self._session_expired = False
                self._needs_relogin = True
                self._last_close_time = time.time()
                self._last_tick_time = self._last_book_tick_time = time.time()
                self._reconnect_attempts = 0  # fresh session, fresh budget
                log.info("Market opened — resuming live market feed")
                self._trigger_reconnect()
                continue

            if self._last_close_time > 0 and (time.time() - self._last_close_time) > RECONNECT_WAIT_S:
                if not self._sfeed_ws:
                    self._trigger_reconnect()
                    self._last_close_time = time.time()
                continue

            if self._last_tick_time == 0:
                continue

            # Index re-subscribe: the startup subscribe often races socket
            # auth and is silently dropped. While index ticks are stale,
            # re-send the indices subscription every watchdog pass.
            if self._index_subs and self._sfeed_ws:
                idx_idle = time.time() - (self._last_index_tick_time or 0)
                if self._last_index_tick_time == 0 or idx_idle > 120:
                    try:
                        await self._sfeed_ws.subscribe_index([
                            WsToken(info["exchange_segment"], info["name"])
                            for info in self._index_subs.values()
                        ])
                        # Throttle: with MCX trading until 23:30 IST while
                        # NSE/BSE indices stop at 15:30, idx_idle stays >120s
                        # for eight hours and this branch fires every pass.
                        # Keep re-subscribing, but log once per 10 min.
                        _now = time.time()
                        if _now - getattr(self, "_idx_resub_logged_at", 0.0) > 600:
                            self._idx_resub_logged_at = _now
                            log.info("Watchdog re-sent %d index subscription(s) "
                                     "(index ticks idle %.0fs)",
                                     len(self._index_subs), idx_idle)
                        else:
                            log.debug("Watchdog re-sent %d index subscription(s)",
                                      len(self._index_subs))
                    except Exception:
                        log.exception("Watchdog index re-subscribe failed")

            # Judge the books, not the tape at large: a socket that still
            # prints only option legs is not healthy. Before the first book
            # packet of the session there is nothing to judge, so age is None
            # and the reconnect never fires on an unmeasurable clock — the
            # same goes for an open exchange where we hold only option legs.
            elapsed = self._open_book_tick_age()
            if elapsed is not None and elapsed > HEARTBEAT_STALE_THRESHOLD:
                log.warning("No book ticks for %.0fs — triggering full reconnect",
                            elapsed)
                self._last_close_time = time.time()
                self._flush_tick_buffer()
                # Reset reconnect budget: the watchdog is recreating tasks
                # from scratch, so the counter must not carry stale failures
                # from a previous cycle (which would permanently exhaust the
                # MAX_RECONNECT_ATTEMPTS budget).
                self._reconnect_attempts = 0
                
                # Restart WS
                if self._sfeed_task: self._sfeed_task.cancel()
                if self._orderfeed_task: self._orderfeed_task.cancel()
                self._sfeed_task = self._loop.create_task(self._run_sfeed())
                self._orderfeed_task = self._loop.create_task(self._run_orderfeed())
                
                await asyncio.sleep(RECONNECT_WAIT_S)
                if not self._sfeed_ws:
                    self._trigger_reconnect()
                # Both clocks restart, or the next pass re-reads the same dead
                # book age and reconnect-storms every HEARTBEAT_INTERVAL.
                self._last_tick_time = self._last_book_tick_time = time.time()

    # ── Tick Processing ───────────────────────────────────────────────────────

    def _process_tick(self, tick: dict):
        token   = str(tick.get("tk") or tick.get("instrument_token", ""))
        ltp_val = tick.get("ltp", tick.get("last_traded_price"))
        ltp     = float(ltp_val) if ltp_val is not None else 0

        if not token or token not in self._subscriptions:
            return

        if ltp > 0:
            info = self._subscriptions[token]
            info["ltp"] = ltp
            self._last_tick_time = time.time()
            # Epoch arrival time per subscription: the watchdog needs to know
            # which books (and which exchange family) are actually ticking,
            # not just the last tick anywhere.
            info["last_tick_ts"] = self._last_tick_time
            if not _is_option_leg(info):
                self._last_book_tick_time = self._last_tick_time

        self._subscriptions[token]["last_update"] = (
            datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        )
        # Exchange-side trade time (epoch seconds, 0 = never traded). Kept
        # separately from arrival time so a socket that delivers packets for a
        # frozen price can be told apart from a feed that stopped delivering.
        try:
            ltt = int(tick.get("ltt") or 0)
        except (TypeError, ValueError):
            ltt = 0
        if ltt > 0:
            if ltt > 10_000_000_000:      # some channels send milliseconds
                ltt //= 1000
            self._subscriptions[token]["last_trade_ts"] = float(ltt)

        self._tick_buffer.append({
            "instrument_token": token,
            "symbol":    self._subscriptions[token].get("symbol", ""),
            "ltp":       ltp,
            "volume":    tick.get("v",  tick.get("volume", 0)),
            "open":      tick.get("o",  tick.get("open",   0)),
            "high":      tick.get("h",  tick.get("high",   0)),
            "low":       tick.get("l",  tick.get("low",    0)),
            "close":     tick.get("c",  tick.get("close",  0)),
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        })
        if len(self._tick_buffer) >= TICK_BUFFER_SIZE:
            self._flush_tick_buffer()

        tick["symbol"] = self._subscriptions[token].get("symbol", "")

        if ltp > 0:
            for cb in self._raw_tick_callbacks:
                try:
                    cb(token, ltp, tick)
                except Exception:
                    pass

        if ltp > 0:
            for cb in self._tick_callbacks:
                if self._loop and not self._loop.is_closed():
                    if asyncio.iscoroutinefunction(cb):
                        self._loop.create_task(cb(token, ltp, tick))
                    else:
                        try:
                            cb(token, ltp, tick)
                        except Exception:
                            pass

    def _flush_tick_buffer(self):
        if not self._tick_buffer:
            return
        ticks_to_save = list(self._tick_buffer)
        self._tick_buffer.clear()
        if not Config.SAVE_TICKS:
            return  # Tick persistence disabled — live trading uses in-memory LTP
        if self._loop and not self._loop.is_closed():
            self._loop.create_task(db.save_ticks_batch(ticks_to_save))
