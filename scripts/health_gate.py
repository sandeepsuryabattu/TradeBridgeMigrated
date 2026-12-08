#!/usr/bin/env python3
"""Post-restart health gate for scripts/deploy.sh.

Asserts what a deploy must guarantee, and nothing more:
  - /api/health answers (event loop alive)
  - the market-feed TASK is running (is_running)
  - the scheduler loop is running (engine-status)
  - the Kotak socket is actually open -- only required during market hours,
    since Kotak drops the feed overnight by design (see DESK.md).

Exit 0 = healthy, 1 = failed (message says which condition).
"""
import json
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

BASE = "http://127.0.0.1:8001"
MARKET_START = 9 * 60 + 15   # 09:15 IST
MARKET_END = 15 * 60 + 40     # 15:40 IST (derivatives)


def get(path: str) -> dict:
    with urllib.request.urlopen(BASE + path, timeout=15) as r:
        return json.load(r)


def market_hours(now_ist: datetime) -> bool:
    mins = now_ist.hour * 60 + now_ist.minute
    return now_ist.weekday() < 5 and MARKET_START <= mins <= MARKET_END


def main() -> int:
    health = get("/api/health")
    assert health.get("ok"), f"health not ok: {health}"
    assert health.get("market_feed"), f"feed object missing: {health}"

    status = get("/api/status")
    assert status.get("market_feed"), "feed task not running"

    engine = get("/api/autotrender/engine-status")
    sched = engine["scheduler"]
    # OFF from the dashboard is a deliberate setting, not a fault: the switch
    # exists precisely so the engine can idle without failing every deploy.
    # A loop that should be running and isn't is still a hard failure.
    if sched.get("enabled", True):
        assert sched.get("running"), "scheduler loop not running while enabled"
    sched_desc = "scheduler running" if sched.get("running") else "scheduler OFF (switched off)"

    now_ist = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    connected = bool(status.get("feed_connected"))
    if market_hours(now_ist):
        assert connected, "market is open but the Kotak socket is down"
        print(f"gate ok: feed task up, socket open, {sched_desc}")
    else:
        print(f"gate ok: feed task up, {sched_desc} "
              f"(socket {'open' if connected else 'down'} — market closed, "
              f"not required)")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as e:
        print(f"HEALTH GATE FAILED: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"HEALTH GATE FAILED: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(1)
