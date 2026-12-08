# Autotrender Desk — living state (updated 2026-10-16 ~00:30 IST)

## Mission
Personal Nifty-options auto-signal engine → validate 1 month on paper, then
calibrate per-group profiles from real paper tape. Paper-only. No real orders.

## Engine (backend/autotrender.py + at_models.py + day_regime.py)
- 19 books, evaluated every 60s: NIFTY, SENSEX (bse_fo), CRUDEOIL, NATGASMINI
  (fut NATURALGAS), GOLDM (fut GOLD), + 14 equity (EQ tape, nse_fo chain).
- Fire bar: score 70 + 2/5 witnesses + regime gate + fusion vetoes. No cap.
- Regime: EARLY → TREND-DAY-CANDIDATE / CHOP, lock 45 bars, recheck 15 min,
  scratch 0.15%/30 bars, 2 scratches → silent. Re-entry: reclaim+hold 3.
- Shadow book: vetoed setups ≥55 logged, judged +30 bars (≥0.5% = win).
- Profiles: index (NIFTY) / sensex / equity / commodity. Same seeds now;
  paper tape diverges them. Manual tuning; auto-tuner later (shadow harness).
- Strategy scopes (exits/sizing, trade_manager + strategy.json): default /
  NIFTY / SENSEX / EQUITY / COMMODITY. VM-live default+NIFTY values preserved;
  new scopes backfilled from default. Lots branch unchanged (NIFTY scope lots,
  else global lot_size).
- Duplicates fixed 2026-10-15: _ingest forwards OR mirrors, never both.

## Universe (verified 2026-10-15, true-ATM notional)
- Stocks: HDFCBANK RELIANCE BHARTIARTL SBIN KOTAKBANK BSE ICICIBANK INFY
  AXISBANK TITAN TCS ITC LT M&M. Excluded: CANBK (thin, ₹2.40 prem),
  ULTRACEMCO/SUNPHARMA/BAJFINANCE (thin), IDEA/YESBANK/SUZLON (penny),
  TATAMOTORS (demerged → TMPV).
- Commodities: natgas std+mini alive, GOLDM alive, crude std-only (mini dead).

## Data & calibration plan
- Paper + shadows accumulate daily. 30 closed trades/group before touching
  knobs; walk-forward; ≤5%/knob/night; audit. Equity ~2 wks, rest ~6-8 wks.
- ticks.db 656MB is stale ballast (SAVE_TICKS=0). Re-enable bounded for tuner.

## Deploy
- scripts/deploy.sh ONLY (tests gate push+restart). origin/main ↔ VM
  /home/ubuntu/kotaktegramv2 (systemd `kotak-trader.service`, uvicorn on
  127.0.0.1:8001; `tradebridge-watchdog.timer` every 5 min). Logs:
  logs/service.log + logs/service-error.log. strategy.json is VM-local
  live tuning — never overwrite. (Migrated off pm2 2026-12-08; the pm2 daemon
  is retired and no longer supervises anything.)

## Open / verify 2026-10-16 09:15
1. FUT subs streaming (CRUDEOIL/NATURALGAS/GOLD confirmed resolving).
2. NATGASMINI/GOLDM books warming; crude Nov chain quotes back.
3. First call prints ONCE in messages. 4. Equity live spreads re-pull.

## Engine changes 2026-10-16 night (204d515, live)
- Removed fire cap (was dead code) + scratch→silent rule (b2e0390).
- NEW location witness: backend/day_location.py — IB (first 60 bars) +
  developing POC/VAH/VAL (70% volume profile); 6th fusion witness, confirms
  only (abstains on thin tape <65 bars). Ballot shows Location row.
- Signal expiry: scratched-fire reentry expires after 30 bars
  (REENTRY_SIGNAL_BARS); breakout cooldown-jump is episode-based — jumps
  only if no breakout fired in last 30 min (BREAKOUT_EPISODE_SECS).
- First live test Monday 2026-10-19 (NIFTY weekly expiry): watch call
  frequency (governors off) + Location row on ballot.

## Stability fix 2026-10-23 (dbf9da6) — restart storm
Diagnosis: watchdog restarted the process ~159×/day (859 total) because
/api/status could not answer within 10s. Root: synchronous Kotak REST
(chain_snapshot, 30s SDK rate-limiter wait + 30s HTTP timeout) ran inline
in async scheduler_tick; a 429 storm (option-chain quota) blocked the
event loop for minutes every sweep.
- chain_snapshot now runs via asyncio.to_thread (scheduler + /chain-probe).
- kotak_chain: 120s snapshot cache (CHAIN_TTL_SECS), per-day expiry cache,
  429 → exponential cooldown 60→300s serving stale snapshots, no quotes
  fallback while throttled; state visible at /api/health.
- Contract masters: same-day marker (data/sensex_contracts.csv.date) skips
  the 4-CSV re-download on restarts; daily 08:50 refresh forces.
- Watchdog: probes /api/health, needs 2 consecutive misses, max 4 restarts
  per hour, state in data/watchdog-{fails,restarts}. Repo copy:
  scripts/watchdog.sh; VM copy installed at repo root (backup .bak-*).
- Verify next session: pm2 restart counter flat, data/watchdog.log clean,
  /api/health option_chain.hits only rises briefly on throttle.

## Stability fix 2026-11-04 — restart storm v2 + LTP streaming
Diagnosis: 1,023 restarts Nov 2–3. Thread-pool exhaustion from 19
concurrent chain_snapshot → 429 → 30s SDK wait still starved /api/health.
LTP dead after reconnect: MAX_RECONNECT_ATTEMPTS=5 budget exhausted
permanently; stale-tick guard rejected 17,579 post-reconnect ticks.
- Dedicated ThreadPoolExecutor(4) for broker REST — default pool stays free.
- Pre-flight `is_rate_limited()` check: skip thread dispatch entirely when
  429 cooldown active; serve stale cache inline.
- 3s stagger between books in scheduler loop (19 × 3s ≈ 57s, fits 60s cycle).
- CHAIN_TTL_SECS bumped 120 → 180.
- Watchdog + session-unexp reset `_reconnect_attempts = 0` before triggering
  reconnect — prevents permanent exhaustion of reconnect budget.
- `clear_basis()` on CandleBuilder: resets _last_ltp/_last_ts on WS connect
  so post-reconnect ticks aren't rejected by the jump-limit guard.
- `add_on_connect_callback` on MarketFeed: fires on every WS connect;
  autotrender wires `_candles.clear_basis` through it.
- Verify: pm2 restarts flat, stale-tick rejections near zero, LTP streaming
  continuous through watchdog reconnects.

## Attribution fix 2026-11-05 — engine signals had model_version NULL
- All 3,206 signal rows (incl. 131 Autotrender fires) had NULL
  model_version/score: scheduler set record["model"] AFTER _ingest, so the
  forward-time tagging guard never saw it. _ingest now takes model_info
  BEFORE forwarding (autotrender.py). 2 regression tests added.
- Impact: from the next deploy, engine-only P&L is queryable via
  by_model grouping — needed for month-end "is the engine good enough"
  review (Oct tape: 55.7% win, +9.6L, but CRUDEOIL PE = 1.06L of it;
  SENSEX strikes mixed). ticks.db comment corrected (validate_regime.py
  reads it; Aug 22–Oct 12 tape inside — do NOT delete blindly).
- Deploy needed for effect: scripts/deploy.sh (comment + fix pending).

## Observability 2026-11-06 — dashboard can now see real failures
- MarketFeed.feed_freshness() → /api/status: per-symbol tick ages.
  stale = ticked then silent >120s (real feed death) and the only thing
  that can drive the bulb red; never_ticked = pre-open / fresh restart /
  dead leg, informational only (otherwise every 9:00 session opens red).
  Dashboard's SENSEX-only row became "Feed Freshness" over ALL
  subscriptions — note that includes option legs, so a red row may name a
  strike rather than one of the 19 books.
- WS Heartbeat: client pings every 5s; window was 60s regardless of tab
  state → now <20s visible, <120s when tab hidden (background tabs throttle
  setInterval; false red while unobserved).
- New "Engine Scheduler" bulb from engine-status scheduler.running (polled
  60s — that endpoint runs sync detect per book). Dead loop = red instead
  of 10 calm bulbs. "Trade Activity" no longer hardcoded ok:true.
- deploy.sh health gate strengthened → scripts/health_gate.py: asserts
  /api/health ok, feed TASK running, scheduler running, and the Kotak
  SOCKET open — but only during market hours (Kotak drops the feed
  overnight by design, verified 02:05 IST disconnect).
- Market Feed bulb now reports the socket, not the task:
  MarketFeed.is_connected (asks SDK ws.is_connected) → /api/status
  feed_connected. `is_running` stays true across disconnects and
  /api/health's market_feed is mere object-existence — both were the
  reason "Market Feed: Running" was true with the socket down.
- Known gap: the watchdog kill-switch still cannot see a zombie feed —
  /api/health is deliberately liveness-only. Detection of socket loss is
  the dashboard (red during market hours) + in-process 150s reconnect.

## VWAP + bar volume from the API 2026-11-06

Engine maths was weighting everything by tick counts (`v`) because
candle_builder assumed the feed had no volume. It does: `SFeedScrip`
carries `average_trade_price` (the exchange's own session VWAP),
`volume_traded_today` (cumulative) and `total_traded_value` — decoded at
neo_api_client/websocket/feed/protocol.py:303,356 on our level-4
touch-line subs, then dropped by market_feed's tick whitelist. Verified
against live bars: NIFTY ~110-570/min = tick counts, not lakhs of volume.

- market_feed.py: scrip tick dict gains `avg`; index branch keeps `v`=0 /
  `avg`=0 because SFeedIndex has neither field (an index has no trades).
- candle_builder.update(…, volume, avg): bar gains `q` = traded quantity in
  the bar (delta of the cumulative counter) and `atm` = last exchange VWAP
  seen. `v` stays the tick count — never overwritten, the two are different
  units. `q` is None when unknown (first tick after boot/reconnect, or the
  cumulative counter went backwards at a session reset); a rebased bar's own
  delta rides forward into the new bar. `q`/`atm` persist through restarts.
- autotrender_engine: `exchange_vwap()` (last non-zero atm),
  `volume_weights()` (quantity only if ≥MIN_Q_BARS=5 and ≥half the window
  carry it, else tick counts — never mixed; unknown bars weigh 0),
  `session_vwap()` = ATM → quantity → ticks. `detect()` vol_spike now reads
  the same weights, so "volume spike" means volume on scrips.
- Consumers untouched but now fed properly: at_models.session_vwap,
  day_regime._session_vwap (vwap_side ±1, vwap_persist regime vote, reclaim,
  recheck, exhaustion z), day_location._value_area (POC/VAH/VAL = volume
  profile, not tick profile).
- Effect by book: 14 equity + 3 commodity books get exchange-exact VWAP.
  NIFTY/BANKNIFTY/SENSEX/INDIAVIX unchanged (tick weights) — nothing to take
  from the API there. The index FUT option (real volume via NIFTY FUT) was
  rejected: basis would mix two price scales into one fusion pass.
- Not yet done (unaffected by this change): fixed-0.5-delta premium levels,
  partial-bar chop veto, correlated witnesses counted as independent.

## Feed Freshness: books, not instruments 2026-11-06

Symptom (live, 09:12–09:20 IST): the panel read "33 WENT SILENT" then
"8 WENT SILENT" while every NSE/MCX book was ticking. Root causes, in the
order they matter:

1. The unit was wrong. `feed_freshness()` walked the whole broker
   subscription registry, so an option leg could turn a healthy book red.
   The 8 were `SENSEX26N0577500CE…80500CE` — the BSE weekly that expired
   Thu Nov 5 — re-subscribed at the 03:47 IST restart
   ("Re-subscribed to 17 recent signals from database", error log). They
   received one pre-open snapshot at 08:59 and can never tick again.
2. `resubscribe_recent_signals()` rebuilt legs from the `signals` table with
   no expiry check, and those dead rows also eat the 60-leg cap.
3. `isMarketHours()` opens at 09:00 while the exchange starts at 09:15, so
   the amber "Closed" path never applied for the first 15 minutes: red text
   every morning by construction.
4. `last_update` is stamped on packet *arrival*, so a socket that delivers a
   frozen price looked perfectly healthy — the failure mode that actually
   hurts candles (and now VWAP/`q`) was undetectable.

Fixes:

- `market_feed.subscribe_instrument(token, sym, seg, expiry=None)` skips
  contracts whose expiry is before today (IST). Pruned ONLY in the recent-
  signals re-subscribe pass: the live-position pass deliberately never
  prunes, because a contract we hold must stay on the tape so we can exit.
  Expiry comes from the master row `pExpiryDate` (epoch), not
  `signals.expiry` — that column is Telegram free text ("5th nov EXPIRY",
  "00\n\n OCTOBER EXPIRY") and 3047/3213 rows are NULL.
  LESSON, same day: that first deploy dropped FIVE LIVE legs
  (NIFTY26NOV24450/24550CE, KOTAKBANK26NOV460PE, LT26NOV4000CE,
  INFY26NOV1140CE) because the cached nse_fo master's `pExpiryDate` is
  corrupt — 33,769 rows carry 1479911400 (2016-11-23) on contracts whose own
  ref key says 23NOV26, i.e. that column is exactly 10 years stale. bse_fo,
  mcx_fo and the sensex master are correct; nse_fo is not. `_expiry_passed`
  now treats any date older than 400 days as unknown-and-subscribes: a
  corrupt master must never orphan a live contract, and a silently dead leg
  no longer matters because freshness is book-based. Verified against the
  live master: all five legs now resolve to pruned=False. What the rule is
  actually for is a FAILED daily refresh, where yesterday's file still lists
  expired series with plausible epochs. Today's 8 dead legs needed no pruning
  at all — the refreshed master has no `SENSEX26N05*` rows, so
  `find_by_symbol` returned nothing and the existing code skipped them.
- `feed_freshness()` now reports three signals instead of one:
  `stale_*` = books only (drives the bulb), `leg_stale_*` = silent option
  legs (informational), `frozen_*` = packets arriving but exchange
  `last_trade_time` older than 180s. Book vs leg is segment+suffix:
  CE/PE on *_fo is a leg; nse_cm spot and the mcx_fo front-month futures
  the engine subscribes under canonical symbols (CRUDEOIL) are books.
- Ticks carry `ltt`; `_process_tick` stores `last_trade_ts` (0/negative =
  never traded → unknown, never "frozen").
- `get_status()` already exposed `market_open` (09:15–15:30 + MCX evening,
  holidays); dashboard.js now uses it for the freshness row instead of its
  own 09:00 clock, and appends leg/frozen notes to the detail text.

Verified live at the open: exchange VWAP + bar quantity landed —
HDFCBANK atm=761.69 q=934,313; RELIANCE 1300.58/82,083; CRUDEOIL
8704.31/40 lots; NIFTY/BANKNIFTY/SENSEX q=atm=None (SFeedIndex carries
neither, so they keep tick weights, as designed).

Still open: expiry of the front-month FUT a commodity book tracks is not
pruned (resolve picks the nearest future month). `worst_age_secs` audited
2026-11-06: its only consumer is dashboard.js's "All books live — worst Xs"
branch, so the narrowed scope is correct and nothing else reads it.
The real global tick clock is `_last_tick_time` /
`seconds_since_last_tick`, and it has two live consumers that disagree with
the book-level check: `real_trader.check_feed_health()` (main.py loop, 90s)
alerts "SL unprotected" on ANY token's packet — an NSE-only death masked by
MCX/BSE legs suppresses the alert for open positions; and market_feed's own
watchdog (60s → full reconnect) fired 12 times in the 08:53–08:59 IST
pre-open window while producing zero reconnects during market hours. Both
should read a book-scoped clock (same `_is_option_leg` classifier).

## Event-loop spin at ~10:20 IST: value-area walk 2026-11-06

Symptom: after any restart in the 10:15+ window the process ran normally for
1.5–3 minutes, then the main thread pinned exactly one core, logs froze, and
`/health` stopped answering (`ss` showed the 8001 listen queue backed up at
23). Reproduced three times (04:47, 04:52, 04:58 UTC). No packages were
installed and no stack dump existed for either state — the evidence is
`/proc`-only:

- per-thread utime deltas over 5s: main thread `+500` (1.00 core), the other
  12 threads `+0`, including the 13th thread that appears at hang time. The
  extra thread is a marker, not the spinner.
- `voluntary_ctxt_switches +0` over 5s while `nonvoluntary +25`: the loop made
  **no** syscalls at all. That rules out a socket/epoll stall and rules out
  `while True: await sleep(0)` (both would yield voluntarily) — it is pure
  user-space compute on the event thread.

Root cause: `_value_area()` in `backend/day_location.py` walked its volume bins
with `if bins.get(up, 0.0) >= bins.get(dn, 0.0)`. `bins` is a sparse dict, so an
empty bin reads 0.0, and 0.0 >= 0.0 takes the up-branch: once POC was the
highest bin (`up > top`) with an empty bin below it, `up` incremented forever
and `dn` never moved. Measured on the old loop: 6,913,142 iterations in 3s with
`dn` frozen at 99. The `try/except` around `locate()` in autotrender.py:1391
cannot catch it — a hang is not an exception.

Why it looked intermittent and time-linked: `READY_BARS = 65`, so the value
area is only computed once the session has 65 one-minute bars — 09:15 + 65 ≈
10:20 IST. Before that the function returns early, which is why the morning was
clean and every repro landed in the 10:15–10:30 window. Not caused by the
freshness work; the 100-bin profile just crossed a gap.

Fix: an exhausted side now reads -1 so it can never win the comparison, which
forces exactly one pointer to move per iteration and bounds the walk at the bin
count. Regression test
`test_value_area_terminates_when_poc_is_top_and_below_is_a_gap` fails with an
alarm if the loop stops terminating; 3,000 random sessions return in ≤0.45ms.

Still open: only the `_value_area` walk was audited for unbounded loops. Other
`while True` sites (main.py 317/436/460/604/676/1404, real_trader.py:1547,
market_feed.py 223/387/791, kotak_trader.py:119, trade_manager.py:789,
autotrender.py:1606) were reviewed only to confirm the heartbeat watchdog
sleeps at the loop top (market_feed.py:791) and so cannot busy-loop. To make
the next such hang self-documenting, add
`faulthandler.register(signal.SIGUSR1)` at startup — dumps all Python stacks to
the log on `kill -USR1` without killing the process and without installing
anything.

## Instrument LTP row counted open positions as inactive 2026-11-06

The amber bulb at 12:07 IST was not the feed: every feed row was green and the
only warn was "Instrument LTP — No active signals to track", while a KOTAKBANK
leg was open with a live LTP. `getHealthChecks()` built `activeSignals` by
excluding `trade_status` in `['filled','closed','expired','replaced','cancelled',
'stopped']`, but `filled` is stamped client-side the instant an order fills
(dashboard.js:499) and is never persisted — the DB still had `trade_status =
NULL` on all 20 of today's signals, 11 of them `valid`. So after 10 fills the
browser had excluded every signal it was tracking. Backwards: a filled signal
is the one whose tape matters, because the SL/targets depend on it.

Fix: `filled` removed from the exclusion list (terminal states only). Expect
more amber during live sessions now — a genuinely stale instrument tape with an
open position correctly turns this row amber, which it previously masked.

## Index routing keyed on name, not exchange 2026-11-06

The panel's "1 awaiting first tick" was SENSEX subscribed twice —
`subscribe_index_name()` with no args (main.py:571/794, default
`exchange_segment="nse_cm"` → `IDX:SENSEX`) and again as `SENSEX-BSE` on
`bse_cm`. The router in `_run_sfeed` matched on the index NAME and `break`ed on
the first alias hit, i.e. insertion order, so every print landed in
`IDX:SENSEX` and `IDX:SENSEX-BSE` could never be updated. No data was missing
(`Index message arrived: name='SENSEX' token=3807228871 ltp=79979.45`, and the
location layer was ready at 66 bars); it was a bookkeeping artifact that made a
live book look dead.

`_index_key_for(iname, exchange)` now prefers the registered entry whose
`exchange_segment` matches the packet's, falling back to the first alias match
so an unexpected segment can never leave an index unrouted. `SFeedIndex` does
carry `exchange_segment` (set by `_decode_index`), asserted in
`test_sfeed_index_carries_the_exchange_we_route_on` so a SDK rename fails the
suite instead of silently reverting to name-only routing.

The one-time index log now prints `exchange=` and dedups on (name, exchange),
which tells us which segment actually delivers SENSEX. Step 2, once observed:
delete the dead duplicate subscription so SENSEX is subscribed exactly once.
Do NOT guess it — the `-BSE` subscription exists because numeric scrip tokens
streamed empty pictures (SENSEX header stuck at 0, 2026-10-12).

Step 2 done: SENSEX is subscribed once, `key="SENSEX"` on `bse_cm`, at both
sites (main.py:575 login, :797 reconnect). The argument-less
`subscribe_index_name()` call is gone from the codebase — its defaults
(`key="SENSEX"`, `exchange_segment="nse_cm"`) were the trap, so the surviving
calls pass the segment explicitly. `IDX:SENSEX` is now the live bucket, which
keeps the name the unrouted-SENSEX fallback at market_feed.py:301 assumes.
Verified before removing: the only key-based reader anywhere is
`IDX:INDIAVIX` (autotrender.py:1460); market_feed.py:251 matches the `IDX:`
prefix and the WS broadcast keys on token/symbol.

## Book-scoped tick clock for the watchdog and the SL-gap alert 2026-11-06

The two remaining global-clock consumers now judge books, matching
`feed_freshness()`:

- `MarketFeed._last_book_tick_time` + `seconds_since_last_book_tick`, advanced
  in `_process_tick` only when `_is_option_leg(info)` is False — so spot,
  front-month futures and `IDX:*` packets count, option legs do not. `inf`
  until the first book packet means "not yet measurable", never "dead": the
  watchdog's elapsed check reads 0 in that state so it cannot reconnect-storm
  at the open.
- Watchdog (`HEARTBEAT_STALE_THRESHOLD=60` → full reconnect) fires on the book
  clock. All three places that reset `_last_tick_time` (market closed, session
  expired, post-reconnect) now reset both — missing the third would have
  re-read the same dead age every pass and storm reconnects.
- `real_trader.check_feed_health()` (main.py:445, every 10s) reads the book
  clock and says "no book ticks" in the log/alert. Before, ANY token's packet
  kept it quiet: an NSE-only death masked by MCX/BSE legs suppressed the
  "SL unprotected" alert while real positions were open.

Deliberate non-change: this is NOT per-held-leg. A silent illiquid weekly is
normal (that is what `leg_stale_*` reports, informationally) and alerting "SL
unprotected" on it would have recreated exactly the noise the book/leg split
removed. The gap it leaves — no packet for the specific contract we hold while
books stay alive — is real but is a separate signal; do not "fix" it by
pointing this alert back at legs.

Tests: `test_book_clock_ignores_option_legs`,
`test_index_packets_count_as_books`, `test_stale_feed_alert_uses_the_book_clock`.
