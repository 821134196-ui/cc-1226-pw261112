"""指标采样与保护信号判定。

CampaignMonitor 在演练控制器进程内运行: 每 sample_ms 从 shaper /stats
读取累计计数器并计算区间良好吞吐(goodput rps), 对照注入前基线;
连续 confirm_samples 个采样低于 rps_ratio 时, 经 relay 发出 protect open
信号(信号是否被延迟由 relay 的 delay_ms 决定)。
"""
from __future__ import annotations

import threading
import time
from typing import Any, Optional

from .clients import LoadClient, RelayClient, ShaperClient
from .util import now_ms


class CampaignMonitor(threading.Thread):
    def __init__(
        self,
        shaper: ShaperClient,
        load: LoadClient,
        relay: RelayClient,
        *,
        session_id: str,
        points: list[str],
        baseline_rps: dict[str, float],
        rps_ratio: float,
        confirm_samples: int,
        sample_ms: int = 200,
        event_sink=None,
    ) -> None:
        super().__init__(name="campaign-monitor", daemon=True)
        self.shaper = shaper
        self.load = load
        self.relay = relay
        self.session_id = session_id
        self.points = points
        self.baseline_rps = baseline_rps
        self.rps_ratio = rps_ratio
        self.confirm_samples = max(1, confirm_samples)
        self.sample_s = max(0.05, sample_ms / 1000.0)
        self.event_sink = event_sink
        self.stop_ev = threading.Event()
        self.samples: list[dict[str, Any]] = []
        self.protect_emitted: dict[str, dict] = {}
        self._last: Optional[dict[str, dict]] = None
        self._consecutive: dict[str, int] = {p: 0 for p in points}
        self._seq = 0

    def stop(self) -> None:
        self.stop_ev.set()

    def run(self) -> None:
        while not self.stop_ev.is_set():
            try:
                self._sample_once()
            except Exception as exc:  # noqa: BLE001 - 监测不能中断演练
                if self.event_sink:
                    self.event_sink("monitor_error", error=f"{type(exc).__name__}: {exc}")
            self.stop_ev.wait(self.sample_s)

    def _counters(self) -> dict[str, dict]:
        stats = self.shaper.stats()
        return {p: stats["points"].get(p, {}) for p in self.points}

    def _sample_once(self) -> None:
        counters = self._counters()
        now_mono = time.monotonic()
        wall = now_ms()
        row: dict[str, Any] = {"wall_epoch_ms": wall, "points": {}}
        for point in self.points:
            cur = counters[point]
            if self._last is None:
                row["points"][point] = {"rps": 0.0, "forwarded_delta": 0, "throttled_delta": 0}
                continue
            prev = self._last[point]
            dt = max(1e-6, now_mono - prev["_mono"])
            fwd_d = int(cur.get("forwarded", 0)) - int(prev["forwarded"])
            thr_d = int(cur.get("throttled", 0)) - int(prev["throttled"])
            req_d = int(cur.get("requests", 0)) - int(prev["requests"])
            rps = fwd_d / dt
            row["points"][point] = {
                "rps": round(rps, 2),
                "forwarded_delta": fwd_d,
                "throttled_delta": thr_d,
                "requests_delta": req_d,
                "latency_p95_ms": cur.get("latency_p95_ms"),
            }
            self._evaluate(point, rps, wall)
        self.samples.append(row)
        self._last = {
            p: {**counters[p], "_mono": now_mono} for p in self.points
        }

    def _evaluate(self, point: str, rps: float, wall: int) -> None:
        if point in self.protect_emitted:
            return
        base = self.baseline_rps.get(point, 0.0)
        if base <= 0:
            return
        ratio = rps / base
        if ratio < self.rps_ratio:
            self._consecutive[point] += 1
        else:
            self._consecutive[point] = 0
        if self._consecutive[point] >= self.confirm_samples:
            self._seq += 1
            signal_id = f"{self.session_id}-protect-{point}-{self._seq}"
            emit_epoch = now_ms()
            payload = {
                "signal_id": signal_id,
                "signal": "protect",
                "action": "open",
                "points": [point],
                "reason": f"goodput_ratio={ratio:.3f} < {self.rps_ratio}",
                "rps_observed": round(rps, 2),
                "baseline_rps": round(base, 2),
                "emit_epoch_ms": emit_epoch,
            }
            try:
                ack = self.relay.send_signal(payload)
            except Exception as exc:  # noqa: BLE001
                ack = {"error": str(exc)}
            self.protect_emitted[point] = {
                "signal_id": signal_id,
                "emit_epoch_ms": emit_epoch,
                "rps_at_emit": round(rps, 2),
                "ratio_at_emit": round(ratio, 3),
                "ack": ack,
            }
            if self.event_sink:
                self.event_sink("protect_signal_emitted", point=point, **self.protect_emitted[point])


def measure_point_rps(
    shaper: ShaperClient, point: str, duration_s: float
) -> tuple[float, dict[str, int]]:
    """同步测量某点在 duration 内的良好吞吐(forwarded 计数差/时间)。"""
    s0 = shaper.stats()["points"][point]
    t0 = time.monotonic()
    time.sleep(max(0.05, duration_s))
    s1 = shaper.stats()["points"][point]
    dt = max(1e-6, time.monotonic() - t0)
    deltas = {
        "requests": int(s1.get("requests", 0)) - int(s0.get("requests", 0)),
        "forwarded": int(s1.get("forwarded", 0)) - int(s0.get("forwarded", 0)),
        "throttled": int(s1.get("throttled", 0)) - int(s0.get("throttled", 0)),
        "slow_forwarded": int(s1.get("slow_forwarded", 0)) - int(s0.get("slow_forwarded", 0)),
        "upstream_errors": int(s1.get("upstream_errors", 0)) - int(s0.get("upstream_errors", 0)),
    }
    return deltas["forwarded"] / dt, deltas


def measure_baseline(
    shaper: ShaperClient, points: list[str], duration_ms: int
) -> dict[str, dict]:
    """注入前基线: 用计数器总差计算各点 rps 与分位延迟。"""
    s0 = shaper.stats()["points"]
    t0 = time.monotonic()
    time.sleep(max(0.2, duration_ms / 1000.0))
    s1 = shaper.stats()["points"]
    dt = max(1e-6, time.monotonic() - t0)
    out: dict[str, dict] = {}
    for p in points:
        fwd = int(s1[p].get("forwarded", 0)) - int(s0[p].get("forwarded", 0))
        out[p] = {
            "rps": round(fwd / dt, 2),
            "latency_p50_ms": s1[p].get("latency_p50_ms"),
            "latency_p95_ms": s1[p].get("latency_p95_ms"),
            "window_s": round(dt, 3),
        }
    return out


def wait_recovery(
    shaper: ShaperClient,
    baseline_rps: dict[str, float],
    *,
    timeout_s: float,
    sample_ms: int = 200,
    ratio_threshold: float = 0.9,
    confirm_samples: int = 2,
) -> dict[str, Any]:
    """轮询真实流量直到所有点良好吞吐回到基线 ratio 以上且无 429 增量。"""
    points = list(baseline_rps.keys())
    last = {p: shaper.stats()["points"][p] for p in points}
    last_t = time.monotonic()
    consecutive = 0
    deadline = time.monotonic() + timeout_s
    history: list[dict] = []
    while time.monotonic() < deadline:
        time.sleep(max(0.05, sample_ms / 1000.0))
        now = time.monotonic()
        cur = shaper.stats()["points"]
        dt = max(1e-6, now - last_t)
        all_ok = True
        row: dict[str, Any] = {}
        for p in points:
            fwd_d = int(cur[p].get("forwarded", 0)) - int(last[p].get("forwarded", 0))
            thr_d = int(cur[p].get("throttled", 0)) - int(last[p].get("throttled", 0))
            rps = fwd_d / dt
            base = baseline_rps.get(p, 0.0)
            ok = base > 0 and rps >= ratio_threshold * base and thr_d == 0
            all_ok = all_ok and ok
            row[p] = {"rps": round(rps, 2), "ratio": round(rps / base, 3) if base else None,
                      "throttled_delta": thr_d, "ok": ok}
            last[p] = cur[p]
        last_t = now
        history.append({"t_ms": int((now - (deadline - timeout_s)) * 1000), "points": row})
        if all_ok:
            consecutive += 1
            if consecutive >= confirm_samples:
                return {"recovered": True, "waited_s": round(timeout_s - (deadline - time.monotonic()), 3),
                        "history": history[-12:]}
        else:
            consecutive = 0
    return {"recovered": False, "waited_s": timeout_s, "history": history[-12:]}
