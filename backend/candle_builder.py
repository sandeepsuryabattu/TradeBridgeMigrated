"""
Candle builder — accumulates live Kotak LTP ticks into OHLC bars.

Bar volume is dual-source by necessity. Scrip messages (equities, futures,
option legs) carry `volume_traded_today` and `average_trade_price`, so bars
get `q` = traded quantity in the bar and `atm` = the exchange's own session
VWAP. Index messages carry neither (an index has no trades), so `v` counts
ticks in the bar and stays the fallback weight for NIFTY/BANKNIFTY/SENSEX.
`q` is None until a cumulative baseline is established for that bar — an
unknown volume must never be recorded as zero volume.

Closed bars persist to disk (JSON, atomic write) so a bot restart intraday
reloads the same session instead of rewarming from zero. Bars older than
today (IST) are dropped on load — yesterday's tape must never poison today's
trend/trigger math.
"""
import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

log = logging.getLogger(__name__)

_KEEP_BARS = 150  # per symbol on disk — plenty for the 60-bar engine window

# Single-tick jump limits (fraction of last accepted LTP). A 2-sec NIFTY
# tick never legitimately jumps 0.3%; reconnect replays do (2026-10-14:
# stale 22491 print inside a 22650 market). Derivatives/VIX get room.
_INDEX_JUMP_LIMIT = 0.003
_VIX_JUMP_LIMIT = 0.05
_DEFAULT_JUMP_LIMIT = 0.10
_GAP_MULT = 2  # idle longer than this × timeframe marks the next bar gapped


def _jump_limit(symbol: str) -> float:
    s = (symbol or "").upper()
    if any(ch.isdigit() for ch in s):
        return _DEFAULT_JUMP_LIMIT  # derivative leg
    if "VIX" in s:
        return _VIX_JUMP_LIMIT
    return _INDEX_JUMP_LIMIT


def _today_ist_midnight_epoch() -> float:
    try:
        from zoneinfo import ZoneInfo
        now_ist = datetime.now(timezone.utc).astimezone(ZoneInfo("Asia/Kolkata"))
        midnight = now_ist.replace(hour=0, minute=0, second=0, microsecond=0)
        return midnight.timestamp()
    except Exception:
        return time.time() - 24 * 3600  # fail-closed: keep only last 24h


class CandleBuilder:
    """Per-symbol timeframe bars. Closed bars persist across restarts."""

    def __init__(self, timeframe_secs: int = 60, max_bars: int = 500,
                 persist_path: Optional[str] = None):
        if timeframe_secs <= 0:
            raise ValueError("timeframe_secs must be positive")
        self.timeframe = timeframe_secs
        self.max_bars = max_bars
        self._closed: dict[str, list[dict]] = {}
        self._open: dict[str, dict] = {}
        self._last_ltp: dict[str, float] = {}
        self._last_ts: dict[str, float] = {}
        self._cum_vol: dict[str, int] = {}
        self.rejected_ticks = 0
        self._persist_path = persist_path
        self._dirty = False
        self._dirty_since = 0.0
        self._last_flush_ts = 0.0
        if persist_path:
            self._load()

    def update(self, symbol: str, ltp: float, ts: Optional[float] = None,
               volume: Optional[int] = None,
               avg: Optional[float] = None) -> Optional[dict]:
        """Fold one tick into its bar. Returns the closed bar when one rolls over.

        Stale-tick guard: a tick jumping further than the symbol's limit
        from the last ACCEPTED tick is dropped (reconnect replays) and
        counted in `rejected_ticks`. A fresh bar opened after a long idle
        carries `"gap": True` so the engine can distrust its OHLC.

        `volume` is the exchange's cumulative traded quantity today (not a
        per-tick size), so the bar's quantity is the delta across the bar.
        The first tick only establishes the baseline: no delta is knowable,
        and a fabricated 0 would read as a genuinely dead minute.
        """
        sym = (symbol or "").upper().strip()
        if not sym or ltp is None or ltp <= 0:
            return None
        try:
            px = float(ltp)
        except (TypeError, ValueError):
            return None
        ts = ts if ts is not None else time.time()
        last = self._last_ltp.get(sym)
        prev_ts = self._last_ts.get(sym)
        # No comparison across long idles: overnight gaps are real, and
        # yesterday's close must never veto today's open tick.
        fresh_basis = (last and last > 0 and prev_ts is not None
                       and ts - prev_ts <= 15 * 60)
        if fresh_basis:
            if abs(px - last) / last > _jump_limit(sym):
                self.rejected_ticks += 1
                log.warning("stale tick rejected: %s %.2f vs last %.2f",
                            sym, px, last)
                return None
        self._last_ltp[sym] = px
        qty, avg_px = self._volume_delta(sym, volume, avg)
        gap = False
        if prev_ts is not None and ts - prev_ts > _GAP_MULT * self.timeframe:
            gap = True
        self._last_ts[sym] = ts
        bucket = int(ts // self.timeframe) * self.timeframe
        cur = self._open.get(sym)
        if cur is None or cur["bucket"] != bucket:
            closed = None
            if cur is not None:
                closed = {k: cur[k]
                          for k in ("t", "o", "h", "l", "c", "v", "q", "atm")}
                self._closed.setdefault(sym, []).append(closed)
                del self._closed[sym][:-self.max_bars]
                # No I/O here: this runs inline in the tick loop. The flush
                # loop coalesces bar closes and encodes off-thread.
                if not self._dirty:
                    self._dirty_since = time.time()
                    self._dirty = True
            self._open[sym] = {"bucket": bucket, "t": bucket, "o": px,
                               "h": px, "l": px, "c": px, "v": 1,
                               "q": qty, "atm": avg_px, "gap": gap}
            return closed
        cur["h"] = max(cur["h"], px)
        cur["l"] = min(cur["l"], px)
        cur["c"] = px
        cur["v"] += 1
        if qty is not None:
            cur["q"] = (cur["q"] or 0) + qty
        if avg_px:
            cur["atm"] = avg_px
        return None

    def _volume_delta(self, sym: str, volume: Any, avg: Any):
        """(traded quantity since the last tick, exchange session VWAP).

        quantity is None when no baseline exists yet or the cumulative
        counter went backwards (new session, reconnect to a different day).
        """
        qty: Optional[int] = None
        try:
            cv = int(volume or 0)
        except (TypeError, ValueError):
            cv = 0
        if cv > 0:
            prev = self._cum_vol.get(sym)
            if prev is not None and cv >= prev:
                qty = cv - prev
            self._cum_vol[sym] = cv
        try:
            avg_px = float(avg or 0)
        except (TypeError, ValueError):
            avg_px = 0.0
        return qty, (avg_px if avg_px > 0 else None)

    def _snapshot(self) -> dict:
        """Copy the on-disk window. Cheap list slices, safe on the loop."""
        return {s: bars[-_KEEP_BARS:]
                for s, bars in self._closed.items() if bars}

    def _write(self, data: dict) -> bool:
        """Atomic JSON dump of a snapshot. Runs in a worker thread."""
        if not self._persist_path:
            return False
        try:
            tmp = self._persist_path + ".tmp"
            parent = os.path.dirname(self._persist_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            with open(tmp, "w") as f:
                json.dump(data, f)
            os.replace(tmp, self._persist_path)
            return True
        except Exception:
            log.exception("candle persist save failed")
            return False

    def flush_blocking(self) -> bool:
        """Synchronous flush (tests, shutdown). True when written."""
        if not self._dirty or not self._persist_path:
            return False
        if self._write(self._snapshot()):
            self._dirty = False
            self._last_flush_ts = time.time()
            return True
        return False

    async def flush(self) -> bool:
        """Coalesced flush: snapshot on the loop, encode in a worker thread.

        The full store is ~2.3 MB / 23k bars; encoding it inline measured
        ~50 ms and fired on every bar close (~161x/min at the minute
        boundary), starving the event loop. Ticks now only mark dirty.
        """
        if not self._dirty or not self._persist_path:
            return False
        data = self._snapshot()
        if await asyncio.to_thread(self._write, data):
            self._dirty = False
            self._last_flush_ts = time.time()
            return True
        return False

    def stats(self) -> dict:
        """Persistence state for the dashboard. Never raises."""
        now = time.time()
        dirty = bool(self._dirty)
        return {
            "dirty": dirty,
            "dirty_age_secs": (round(now - self._dirty_since, 1)
                               if dirty and self._dirty_since else None),
            "last_flush_age_secs": (round(now - self._last_flush_ts, 1)
                                    if self._last_flush_ts else None),
            "symbols": len(self._closed),
            "bars": sum(len(b) for b in self._closed.values()),
        }

    def _load(self) -> None:
        """Reload same-session bars. Stale (>today IST) bars dropped. Never raises."""
        try:
            with open(self._persist_path) as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return
            cutoff = _today_ist_midnight_epoch()
            restored = 0
            for sym, bars in data.items():
                if not isinstance(bars, list):
                    continue
                clean = []
                for b in bars:
                    if not isinstance(b, dict):
                        continue
                    try:
                        t = float(b.get("t", 0))
                        row = {"t": t, "o": float(b["o"]), "h": float(b["h"]),
                               "l": float(b["l"]), "c": float(b["c"]),
                               "v": int(b.get("v", 0)),
                               "q": (int(b["q"])
                                     if isinstance(b.get("q"), (int, float))
                                     else None),
                               "atm": (float(b["atm"])
                                       if isinstance(b.get("atm"), (int, float))
                                       else None)}
                    except (KeyError, TypeError, ValueError):
                        continue
                    if t >= cutoff:
                        clean.append(row)
                if clean:
                    self._closed[str(sym).upper()] = clean[-self.max_bars:]
                    restored += len(clean)
            if restored:
                log.info("candle persist: restored %d same-session bars", restored)
        except FileNotFoundError:
            pass
        except Exception:
            log.exception("candle persist load failed")

    def get_candles(self, symbol: str, n: int = 60) -> List[dict]:
        """Last n bars, oldest first, including the forming bar."""
        sym = (symbol or "").upper().strip()
        bars = list(self._closed.get(sym, []))
        cur = self._open.get(sym)
        if cur is not None:
            bars.append({k: cur[k] for k in ("t", "o", "h", "l", "c", "v",
                                             "q", "atm")})
        return bars[-n:]

    def bar_count(self, symbol: str) -> int:
        sym = (symbol or "").upper().strip()
        return len(self._closed.get(sym, [])) + (1 if sym in self._open else 0)

    def clear_basis(self, symbol: str | None = None) -> None:
        """Reset the stale-tick reference prices.

        Call on WebSocket reconnect so the first tick after the gap isn't
        compared against a pre-disconnect price and wrongly rejected.
        Passing a symbol clears only that symbol; None clears all.
        """
        if symbol is not None:
            sym = symbol.upper().strip()
            self._last_ltp.pop(sym, None)
            self._last_ts.pop(sym, None)
        else:
            self._last_ltp.clear()
            self._last_ts.clear()
        log.info("candle basis cleared (%s)", symbol or "all")

    def symbols(self) -> List[str]:
        return sorted(set(self._closed) | set(self._open))
