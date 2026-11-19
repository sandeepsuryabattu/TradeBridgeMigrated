"""Runtime health metrics for the trading process.

Cheap, in-process, no new dependencies. One background task measures event
loop lag every second — the one signal /api/health cannot give you, because a
hung loop answers late rather than not at all. Process (/proc/self) and host
(statvfs / meminfo / loadavg) figures refresh every 5 s.

Everything here is read-only and allocation-light: this code must never be the
reason the loop is slow.
"""
import asyncio
import logging
import os
import time
from collections import deque
from typing import Optional

log = logging.getLogger(__name__)

_CLK_TCK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = int(len(sorted_vals) * pct) - 1
    return sorted_vals[max(0, min(idx, len(sorted_vals) - 1))]


class HealthMetrics:
    """Loop-lag sampler plus /proc and host counters."""

    def __init__(self, window: int = 60, proc_every_secs: float = 5.0):
        self._lag: deque[float] = deque(maxlen=window)
        self._task: Optional[asyncio.Task] = None
        self._started_at = time.monotonic()
        self._proc_every = proc_every_secs
        self._last_refresh = 0.0
        self._proc: dict = {}
        self._host: dict = {}
        self._cpu_prev: Optional[tuple[int, float]] = None

    # ── lifecycle ─────────────────────────────────────────────────────────
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._started_at = time.monotonic()
        self._last_refresh = 0.0
        self._task = asyncio.create_task(self._loop(), name="health-metrics")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    async def _loop(self) -> None:
        interval = 1.0
        expected = time.monotonic() + interval
        while True:
            try:
                delay = expected - time.monotonic()
                await asyncio.sleep(delay if delay > 0 else 0)
                now = time.monotonic()
                # Negative means we woke early (timer granularity); clamp.
                self._lag.append(max(0.0, (now - expected) * 1000.0))
                expected = now + interval
                if now - self._last_refresh >= self._proc_every:
                    self._last_refresh = now
                    self._refresh_proc(now)
                    self._refresh_host()
            except asyncio.CancelledError:
                break
            except Exception:
                log.exception("health metrics sampler error")
                await asyncio.sleep(interval)

    # ── collectors ────────────────────────────────────────────────────────
    def _refresh_proc(self, now: float) -> None:
        try:
            with open("/proc/self/stat") as f:
                raw = f.read()
            # comm can contain spaces/parentheses: split after the last ')'
            fields = raw[raw.rfind(")") + 2:].split()
            ticks = int(fields[11]) + int(fields[12])  # utime + stime
            cpu_pct = None
            if self._cpu_prev is not None:
                d_ticks = ticks - self._cpu_prev[0]
                d_t = now - self._cpu_prev[1]
                if d_t > 0:
                    cpu_pct = round(d_ticks / _CLK_TCK / d_t * 100.0, 1)
            self._cpu_prev = (ticks, now)

            rss_mb = None
            with open("/proc/self/status") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        rss_mb = round(int(line.split()[1]) / 1024.0, 1)
                        break

            self._proc = {
                "pid": os.getpid(),
                "rss_mb": rss_mb,
                "fds": len(os.listdir("/proc/self/fd")),
                "threads": len(os.listdir("/proc/self/task")),
                "cpu_pct": cpu_pct,
                "uptime_secs": round(now - self._started_at),
            }
        except Exception:
            log.exception("health metrics: process sample failed")

    def _refresh_host(self) -> None:
        try:
            host: dict = {"cores": os.cpu_count() or 1}
            try:
                la = os.getloadavg()
                host.update(load1=round(la[0], 2), load5=round(la[1], 2),
                            load15=round(la[2], 2))
            except OSError:
                pass

            mem: dict[str, int] = {}
            with open("/proc/meminfo") as f:
                for line in f:
                    key, _, rest = line.partition(":")
                    if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                        mem[key] = int(rest.split()[0])
            if mem:
                host["mem_total_mb"] = mem.get("MemTotal", 0) // 1024
                host["mem_available_mb"] = mem.get("MemAvailable", 0) // 1024
                host["swap_used_mb"] = max(
                    0, (mem.get("SwapTotal", 0) - mem.get("SwapFree", 0)) // 1024)

            st = os.statvfs("/")
            total = st.f_blocks or 1
            host["disk_used_pct"] = round((total - st.f_bfree) / total * 100.0, 1)
            host["disk_free_gb"] = round(st.f_bavail * st.f_frsize / 1e9, 1)
            if st.f_files:
                host["inode_used_pct"] = round(
                    (st.f_files - st.f_ffree) / st.f_files * 100.0, 1)

            self._host = host
        except Exception:
            log.exception("health metrics: host sample failed")

    # ── output ────────────────────────────────────────────────────────────
    def snapshot(self) -> dict:
        lag = sorted(self._lag)
        return {
            "loop": {
                "p50_ms": round(_percentile(lag, 0.50), 1),
                "p99_ms": round(_percentile(lag, 0.99), 1),
                "max_ms": round(lag[-1], 1) if lag else 0.0,
                "samples": len(lag),
            },
            "process": dict(self._proc),
            "host": dict(self._host),
            "sampled_at": round(time.time(), 1),
        }


# Process-wide instance; started and stopped by the FastAPI lifespan.
metrics = HealthMetrics()
