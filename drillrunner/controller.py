"""role: controller —— 演练控制进程。

由 experiment 以独立子进程方式启动(因此 crash 模式可以被 SIGKILL 真实模拟
"控制进程掉线")。支持模式:
  shared-check  共享限速点引用计数 interleaving 核验(A→B→撤A→撤B)
  parallel      所有注入租约并发获取, 统一停止
  sequential    逐项获取(带 stagger), 其余与 parallel 相同(同构对照)
  signal-delay  保护信号延迟 0 vs D 的对照实测
  crash         注入带 TTL 的租约后自我 SIGKILL(不清理), 验证掉线后自动恢复
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Optional

from .clients import LoadClient, RelayClient, ShaperClient, wait_until
from .model import Injection, Plan
from .monitor import CampaignMonitor, measure_baseline, measure_point_rps, wait_recovery
from .util import log, now_ms, write_json


class HeartbeatThread(threading.Thread):
    """为带 TTL 的租约续租; 进程被 SIGKILL 后线程随进程消失, TTL 到期即回收。"""

    def __init__(self, shaper: ShaperClient, lease_ids: list[str], interval_s: float) -> None:
        super().__init__(name="lease-heartbeat", daemon=True)
        self.shaper = shaper
        self.lease_ids = lease_ids
        self.interval_s = max(0.1, interval_s)
        self.stop_ev = threading.Event()
        self.beats = 0

    def run(self) -> None:
        while not self.stop_ev.wait(self.interval_s):
            for lid in self.lease_ids:
                if self.shaper.heartbeat(lid):
                    self.beats += 1

    def stop(self) -> None:
        self.stop_ev.set()


class Context:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.plan = Plan.load(args.plan, quick=bool(args.quick))
        self.shaper = ShaperClient(args.shaper_url)
        self.relay = RelayClient(args.relay_url)
        self.load = LoadClient(args.load_url)
        self.session_id = args.session_id or f"ctrl-{now_ms()}"
        self.t0 = time.monotonic()
        self.report: dict[str, Any] = {
            "mode": args.mode,
            "session_id": self.session_id,
            "plan": self.plan.name,
            "quick": bool(args.quick),
            "started_epoch_ms": now_ms(),
            "events": [],
            "checks": [],
            "ok": False,
        }
        self.out = Path(args.out) if args.out else None
        self.lease_records: list[dict[str, Any]] = []

    def off_ms(self) -> int:
        return int((time.monotonic() - self.t0) * 1000)

    def event(self, etype: str, **kw: Any) -> dict:
        ev = {"t_offset_ms": self.off_ms(), "type": etype, **kw}
        self.report["events"].append(ev)
        return ev

    def sleep_ms(self, ms: float) -> None:
        time.sleep(max(0.0, ms) / 1000.0)

    def check(self, name: str, passed: bool, detail: Any) -> bool:
        self.report["checks"].append({"name": name, "passed": bool(passed), "detail": detail})
        log(f"[check] {'PASS' if passed else 'FAIL'} {name}: {detail}")
        return bool(passed)

    def save(self) -> None:
        if self.out is not None:
            write_json(self.out, self.report)

    def finish(self, ok: bool, **extra: Any) -> dict:
        self.report.update(extra)
        self.report["ok"] = bool(ok)
        self.report["finished_epoch_ms"] = now_ms()
        self.save()
        return self.report


def lease_payload(inj: Injection, owner: str, *, ttl_ms: Optional[int] = None) -> dict:
    return {
        "lease_id": f"{owner}-{inj.id}",
        "owner": owner,
        "step_id": inj.id,
        "point": inj.point,
        "rate_rps": inj.rate_rps,
        "burst": inj.burst,
        "delay_ms": inj.delay_ms,
        **({"ttl_ms": ttl_ms} if ttl_ms is not None else {}),
    }


def point_state(shaper: ShaperClient, point: str) -> dict:
    st = shaper.state()
    return st["points"].get(point, {"effective": None, "lease_count": 0, "leases": []})


# =====================================================================
# 模式 1: 共享限速点引用计数核验
# =====================================================================

def run_shared_check(ctx: Context) -> dict:
    p = ctx.plan
    sc_t = p.timing.get("shared", {})
    baseline_ms = int(sc_t.get("baseline_ms", 1500))
    settle_ms = int(sc_t.get("settle_ms", 1200))
    measure_ms = int(sc_t.get("measure_ms", 2000))
    point = p.shared_a.point
    assert p.shared_b.point == point, "shared_check 的 A/B 必须指向同一点"

    ctx.shaper.reset()
    ctx.relay.set_delay(0)
    ctx.load.close_all()
    ctx.shaper.reset_stats()
    ctx.load.reset_metrics()

    base_rps, _ = measure_point_rps(ctx.shaper, point, baseline_ms / 1000.0)
    ctx.event("baseline_measured", point=point, baseline_rps=round(base_rps, 2))
    log(f"共享点核验: 基线良好吞吐 {base_rps:.1f} rps @ {point}")

    # ---- 情景 A 注入 ----
    t_a = time.monotonic()
    eff_a = ctx.shaper.acquire(lease_payload(p.shared_a, ctx.session_id))
    rec_a = {"lease_id": f"{ctx.session_id}-{p.shared_a.id}",
             "injection_id": p.shared_a.id, "point": point, "acquired_mono": t_a,
             "requested": {"rate_rps": p.shared_a.rate_rps, "burst": p.shared_a.burst}}
    ctx.lease_records.append(rec_a)
    ctx.event("lease_acquired", stage="A", effective=eff_a)
    ctx.sleep_ms(settle_ms)
    rps_a, deltas_a = measure_point_rps(ctx.shaper, point, measure_ms / 1000.0)
    state_a = point_state(ctx.shaper, point)
    ctx.event("stage_a_measured", measured_rps=round(rps_a, 2), state=state_a["effective"])

    # ---- 情景 B 注入(同一点, 更严) ----
    t_b = time.monotonic()
    eff_b = ctx.shaper.acquire(lease_payload(p.shared_b, ctx.session_id))
    rec_b = {"lease_id": f"{ctx.session_id}-{p.shared_b.id}", "injection_id": p.shared_b.id,
             "point": point, "acquired_mono": t_b,
             "requested": {"rate_rps": p.shared_b.rate_rps, "burst": p.shared_b.burst}}
    ctx.lease_records.append(rec_b)
    ctx.event("lease_acquired", stage="B", effective=eff_b)
    ctx.sleep_ms(settle_ms)
    rps_b, deltas_b = measure_point_rps(ctx.shaper, point, measure_ms / 1000.0)
    state_b = point_state(ctx.shaper, point)
    ctx.event("stage_b_measured", measured_rps=round(rps_b, 2), state=state_b["effective"])

    # ---- 撤回 A: 关键断言 —— B 的限制必须仍在 ----
    t_rel_a = time.monotonic()
    eff_after_a_release = ctx.shaper.release(f"{ctx.session_id}-{p.shared_a.id}")
    rec_a["released_mono"] = t_rel_a
    wait_until(lambda: point_state(ctx.shaper, point)["lease_count"] == 1, timeout=3.0, what="A release reconcile")
    ctx.sleep_ms(settle_ms)
    rps_after_a, deltas_after_a = measure_point_rps(ctx.shaper, point, measure_ms / 1000.0)
    state_after_a = point_state(ctx.shaper, point)
    ctx.event("after_release_A", released_effective=eff_after_a_release,
              measured_rps=round(rps_after_a, 2), state=state_after_a)

    # ---- 撤回 B: 点才应清空并恢复基线 ----
    t_rel_b = time.monotonic()
    eff_after_b_release = ctx.shaper.release(f"{ctx.session_id}-{p.shared_b.id}")
    rec_b["released_mono"] = t_rel_b
    wait_until(lambda: point_state(ctx.shaper, point).get("effective") is None, timeout=3.0)
    ctx.sleep_ms(settle_ms)
    rps_after_b, deltas_after_b = measure_point_rps(ctx.shaper, point, measure_ms / 1000.0)
    state_after_b = point_state(ctx.shaper, point)
    ctx.event("after_release_B", released_effective=eff_after_b_release,
              measured_rps=round(rps_after_b, 2), state=state_after_b)

    # ---- 判定 ----
    checks = []
    checks.append(ctx.check(
        "A 单独限速生效(真实流量被压到 A 速率附近)",
        p.shared_a.rate_rps * 0.55 <= rps_a <= p.shared_a.rate_rps * 1.45,
        {"configured": p.shared_a.rate_rps, "measured_rps": round(rps_a, 2)},
    ))
    checks.append(ctx.check(
        "A+B 共享点调和为最严 B(rate=min, delay=max)",
        state_b["lease_count"] == 2
        and state_b["effective"]["rate_rps"] == p.shared_b.rate_rps
        and state_b["effective"]["delay_ms"] == p.shared_b.delay_ms
        and p.shared_b.rate_rps * 0.5 <= rps_b <= p.shared_b.rate_rps * 1.6,
        {"effective": state_b["effective"], "measured_rps": round(rps_b, 2)},
    ))
    # 核心不变量
    checks.append(ctx.check(
        "撤回情景 A 后, 共享点未被清空: B 的租约与 30rps 限制仍生效",
        state_after_a["lease_count"] == 1
        and state_after_a["effective"] is not None
        and state_after_a["effective"]["rate_rps"] == p.shared_b.rate_rps
        and rps_after_a <= p.shared_b.rate_rps * 1.7,
        {"lease_count": state_after_a["lease_count"], "effective": state_after_a["effective"],
         "measured_rps": round(rps_after_a, 2)},
    ))
    checks.append(ctx.check(
        "撤回最后一个情景 B 后, 限速点彻底释放且真实流量回到基线",
        state_after_b.get("effective") is None
        and state_after_b["lease_count"] == 0
        and rps_after_b >= base_rps * 0.7,
        {"base_rps": round(base_rps, 2), "after_b_rps": round(rps_after_b, 2),
         "state": state_after_b},
    ))

    ctx.report["shared_check"] = {
        "point": point,
        "baseline_rps": round(base_rps, 2),
        "stages": {
            "A_only": {"configured_rate": p.shared_a.rate_rps, "measured_rps": round(rps_a, 2),
                       "counters": deltas_a},
            "A_plus_B": {"effective_rate": state_b["effective"]["rate_rps"],
                         "effective_delay_ms": state_b["effective"]["delay_ms"],
                         "measured_rps": round(rps_b, 2), "counters": deltas_b},
            "after_release_A": {"remaining_lease": state_after_a["leases"][0]["lease_id"] if state_after_a["leases"] else None,
                                "effective_rate": state_after_a["effective"]["rate_rps"] if state_after_a["effective"] else None,
                                "measured_rps": round(rps_after_a, 2), "counters": deltas_after_a},
            "after_release_B": {"measured_rps": round(rps_after_b, 2), "counters": deltas_after_b},
        },
        "refcount_invariant_held": all(checks),
    }
    return ctx.finish(all(checks), shared_check=ctx.report["shared_check"])


# =====================================================================
# 模式 2/3: 并行注入 vs 逐项注入
# =====================================================================

def run_campaign(ctx: Context, mode: str) -> dict:
    p = ctx.plan
    t = p.timing
    baseline_ms = int(t.get("baseline_ms", 2500))
    sample_ms = int(t.get("sample_ms", 200))
    hold_ms = int(t.get("campaign_hold_ms", 9000))
    stagger_ms = int(t.get("stagger_ms", 900))
    recover_timeout_s = int(t.get("recover_timeout_ms", 12000)) / 1000.0
    confirm = int(p.protect.get("confirm_samples", 2))
    ratio = float(p.protect.get("rps_ratio", 0.6))
    points = [r.point for r in p.load_routes]
    inj_ids = [f"{ctx.session_id}-{i.id}" for i in p.injections]

    # ---- 干净起点 ----
    ctx.shaper.reset()
    ctx.relay.set_delay(0)
    ctx.relay.clear_events()
    ctx.load.close_all()
    ctx.shaper.reset_stats()
    ctx.load.reset_metrics()

    baseline = measure_baseline(ctx.shaper, points, baseline_ms)
    baseline_rps = {pt: baseline[pt]["rps"] for pt in points}
    ctx.event("baseline", baseline=baseline)
    log(f"[{mode}] 基线: " + ", ".join(f"{pt}={v['rps']:.0f}rps" for pt, v in baseline.items()))

    # 保护信号延迟故障(在注入同时安排)
    ctx.relay.set_delay(p.campaign_signal_delay_ms)
    ctx.event("signal_delay_configured", delay_ms=p.campaign_signal_delay_ms)

    hb = HeartbeatThread(ctx.shaper, inj_ids, interval_s=max(1.0, int(t.get("heartbeat_ms", 4000)) / 1000.0))
    hb.start()

    # 监测/保护线程在注入前启动, 这样逐项注入的爬坡窗口也被采样与保护覆盖
    monitor = CampaignMonitor(
        ctx.shaper, ctx.load, ctx.relay, session_id=ctx.session_id, points=points,
        baseline_rps=baseline_rps, rps_ratio=ratio, confirm_samples=confirm,
        sample_ms=sample_ms, event_sink=lambda et, **kw: ctx.event(et, **kw),
    )
    monitor.start()

    inject_start = time.monotonic()
    ctx.event("inject_start", mode=mode)
    acquired: dict[str, dict] = {}

    def _acq(inj: Injection) -> tuple[str, float, Optional[dict]]:
        t0 = time.monotonic()
        eff = ctx.shaper.acquire(lease_payload(inj, ctx.session_id, ttl_ms=30000))
        return inj.id, time.monotonic() - t0, eff

    if mode == "parallel":
        with ThreadPoolExecutor(max_workers=max(1, len(p.injections))) as pool:
            futs = {pool.submit(_acq, inj): inj for inj in p.injections}
            for fut in as_completed(futs):
                inj = futs[fut]
                inj_id, call_s, eff = fut.result()
                acquired[inj_id] = {"injection": inj, "acquired_mono": time.monotonic(),
                                    "acquire_call_ms": round(call_s * 1000, 2), "effective": eff}
                ctx.event("lease_acquired_parallel", injection=inj_id, point=inj.point,
                           acquire_call_ms=round(call_s * 1000, 2), effective=eff)
        inject_full = time.monotonic()
    else:
        for idx, inj in enumerate(p.injections):
            inj_id, call_s, eff = _acq(inj)
            acquired[inj_id] = {"injection": inj, "acquired_mono": time.monotonic(),
                                 "acquire_call_ms": round(call_s * 1000, 2), "effective": eff}
            ctx.event("lease_acquired_sequential", index=idx, injection=inj_id, point=inj.point,
                       offset_ms=ctx.off_ms(), acquire_call_ms=round(call_s * 1000, 2),
                       effective=eff)
            if idx < len(p.injections) - 1:
                ctx.sleep_ms(stagger_ms)
        inject_full = time.monotonic()

    ctx.event("inject_full", inject_span_ms=round((inject_full - inject_start) * 1000, 1))

    # ---- 影响窗口(监测线程持续采样并按阈值发出保护信号) ----
    ctx.sleep_ms(hold_ms)
    monitor.stop()
    monitor.join(timeout=2.0)
    monitor_samples = monitor.samples

    # ---- 统一停止(两种模式完全一致的协调停止, 以隔离注入策略变量) ----
    stop_mono = time.monotonic()
    ctx.event("stop_command", offset_ms=ctx.off_ms())
    release_calls: dict[str, float] = {}

    def _rel(lid: str) -> tuple[str, float]:
        t0 = time.monotonic()
        ctx.shaper.release(lid)
        return lid, (time.monotonic() - t0) * 1000

    with ThreadPoolExecutor(max_workers=max(1, len(inj_ids))) as pool:
        futs = [pool.submit(_rel, lid) for lid in inj_ids]
        for fut in as_completed(futs):
            lid, ms = fut.result()
            release_calls[lid] = round(ms, 2)
            for rec in ctx.lease_records:
                pass
    for inj in p.injections:
        if inj.id in acquired:
            acquired[inj.id]["released_mono"] = time.monotonic()
            acquired[inj.id]["release_call_ms"] = release_calls.get(f"{ctx.session_id}-{inj.id}")

    ctx.relay.set_delay(0)
    # 经(已清零延迟的)relay 发 close, 保留信号路径真实性
    ctx.relay.send_signal({"signal_id": f"{ctx.session_id}-protect-close", "signal": "protect",
                           "action": "close", "points": points, "reason": "drill stop"})
    ctx.load.close_all()

    clear_ok = wait_until(lambda: ctx.shaper.state()["lease_count"] == 0, timeout=5.0,
                          what="control plane clear")
    ctrl_clear_mono = time.monotonic()
    hb.stop()

    # ---- 监测真实流量恢复 ----
    recovery = wait_recovery(
        ctx.shaper, baseline_rps, timeout_s=recover_timeout_s,
        sample_ms=sample_ms, ratio_threshold=0.9, confirm_samples=confirm,
    )
    recovered_mono = time.monotonic() if recovery["recovered"] else None

    # ---- 汇总 ----
    final_stats = ctx.shaper.stats()
    load_metrics = ctx.load.metrics()
    relay_events = ctx.relay.events()
    final_state = ctx.shaper.state()

    metrics = _aggregate_campaign(
        ctx=ctx, mode=mode, p=p, baseline=baseline, baseline_rps=baseline_rps,
        acquired=acquired, inject_start=inject_start, inject_full=inject_full,
        stop_mono=stop_mono, ctrl_clear_mono=ctrl_clear_mono, recovered_mono=recovered_mono,
        monitor_samples=monitor_samples, monitor=monitor, recovery=recovery,
        final_stats=final_stats, load_metrics=load_metrics, relay_events=relay_events,
        final_state=final_state, clear_ok=clear_ok,
    )
    ctx.report["campaign"] = metrics
    ok = (
        clear_ok
        and final_state["lease_count"] == 0
        and recovery["recovered"]
        and all(metrics["checks"][c]["passed"] for c in metrics["checks"])
    )
    return ctx.finish(ok, campaign=metrics)


def _aggregate_campaign(
    *, ctx: Context, mode: str, p: Plan, baseline: dict, baseline_rps: dict[str, float],
    acquired: dict, inject_start: float, inject_full: float, stop_mono: float,
    ctrl_clear_mono: float, recovered_mono: Optional[float],
    monitor_samples: list[dict], monitor: CampaignMonitor, recovery: dict,
    final_stats: dict, load_metrics: dict, relay_events: list[dict],
    final_state: dict, clear_ok: bool,
) -> dict:
    points = list(baseline_rps.keys())

    # 足迹: 每个点的租约区间并集 -> point-seconds; 事件扫描求峰值受限点数
    intervals_by_point: dict[str, list[tuple[float, float]]] = {pt: [] for pt in points}
    sweep_events: list[tuple[float, int, str]] = []
    for inj_id, rec in acquired.items():
        inj: Injection = rec["injection"]
        a = rec["acquired_mono"]
        r = rec.get("released_mono") or stop_mono
        intervals_by_point[inj.point].append((a, r))
        sweep_events.append((a, +1, inj.point))
        sweep_events.append((r, -1, inj.point))
    point_seconds = 0.0
    for pt, ivs in intervals_by_point.items():
        ivs.sort()
        cur_a, cur_r = ivs[0] if ivs else (0, 0)
        merged: list[tuple[float, float]] = []
        for a, r in ivs[1:]:
            if a <= cur_r:
                cur_r = max(cur_r, r)
            else:
                merged.append((cur_a, cur_r))
                cur_a, cur_r = a, r
        if ivs:
            merged.append((cur_a, cur_r))
        point_seconds += sum(r - a for a, r in merged)
    active: set[str] = set()
    peak_points = 0
    for ts, delta, pt in sorted(sweep_events, key=lambda x: x[0]):
        if delta > 0:
            active.add(pt)
        else:
            active.discard(pt)
        peak_points = max(peak_points, len(active))

    # 影响请求数 / 降级面积 / 最大跌幅
    affected = 0
    per_point_stats: dict[str, dict] = {}
    for pt in points:
        st = final_stats["points"].get(pt, {})
        aff = int(st.get("throttled", 0)) + int(st.get("slow_forwarded", 0))
        affected += aff
        per_point_stats[pt] = {
            "requests_total": st.get("requests", 0),
            "forwarded": st.get("forwarded", 0),
            "throttled_429": st.get("throttled", 0),
            "slow_forwarded": st.get("slow_forwarded", 0),
            "upstream_errors": st.get("upstream_errors", 0),
            "affected_requests": aff,
            "latency_p95_ms_final": st.get("latency_p95_ms"),
        }

    deficit_area = 0.0  # 单位: 丢失的良好请求数(rps*s)
    peak_drop = 0.0
    for row in monitor_samples:
        # 用相邻采样时间差近似 dt(采样行未存 mono dt; 用 sample 间隔)
        for pt in points:
            cell = row["points"].get(pt)
            if not cell:
                continue
            rps = cell["rps"]
            base = baseline_rps.get(pt, 0.0)
            if base > 0:
                drop = max(0.0, 1.0 - rps / base)
                peak_drop = max(peak_drop, drop)
                deficit_area += max(0.0, base - rps) * (p.timing_ms("sample_ms", 200) / 1000.0)

    # 保护信号链路时间线关联
    protect_timeline = _correlate_protection(ctx.session_id, monitor, relay_events, load_metrics)
    shed_total = sum(v.get("shed_local", 0) for v in load_metrics.get("routes", {}).values())

    stop_to_clear_ms = round((ctrl_clear_mono - stop_mono) * 1000, 1)
    stop_to_recover_ms = (round((recovered_mono - stop_mono) * 1000, 1)
                          if recovered_mono else None)
    inject_span_ms = round((inject_full - inject_start) * 1000, 1)
    inject_to_stop_ms = round((stop_mono - inject_start) * 1000, 1)

    # 恢复后基线比(取 recovery history 最后一行不可靠, 用最终 stats 短测? 用 recovery 判定值)
    recovery_ratios = {}
    if recovery.get("history"):
        last_row = recovery["history"][-1]["points"]
        recovery_ratios = {pt: last_row.get(pt, {}).get("ratio") for pt in points}

    checks = {
        "control_cleared": {"passed": clear_ok and final_state["lease_count"] == 0,
                            "detail": {"lease_count": final_state["lease_count"],
                                       "stop_to_control_clear_ms": stop_to_clear_ms}},
        "traffic_recovered": {"passed": bool(recovery["recovered"]),
                              "detail": {"stop_to_traffic_recover_ms": stop_to_recover_ms,
                                         "recovery_ratios": recovery_ratios,
                                         "timeout_s": p.timing_ms("recover_timeout_ms", 12000) / 1000}},
        "no_upstream_errors": {"passed": sum(v["upstream_errors"] for v in per_point_stats.values()) == 0,
                               "detail": per_point_stats},
    }

    sample_s = p.timing_ms("sample_ms", 200) / 1000.0
    coverage_s = max(0.1, len(monitor_samples) * sample_s)
    return {
        "mode": mode,
        "injection_strategy": "all-concurrent" if mode == "parallel" else "staggered-item-by-item",
        "timing_ms": {
            "inject_span": inject_span_ms,
            "inject_to_stop": inject_to_stop_ms,
            "stop_to_control_clear": stop_to_clear_ms,
            "stop_to_traffic_recover": stop_to_recover_ms,
            "recovery_waited_s": recovery.get("waited_s"),
            "monitor_coverage_s": round(coverage_s, 2),
        },
        "blast_radius": {
            "peak_constrained_points": peak_points,
            "distinct_points": len(points),
            "point_seconds": round(point_seconds, 2),
            "affected_requests": affected,
            "goodput_deficit_area_req_s": round(deficit_area, 1),
            "goodput_deficit_per_s": round(deficit_area / coverage_s, 1),
            "peak_goodput_drop_pct": round(peak_drop * 100, 1),
            "per_point": per_point_stats,
        },
        "protection": {
            "signal_delay_configured_ms": p.campaign_signal_delay_ms,
            "timeline": protect_timeline,
            "total_shed_requests": shed_total,
        },
        "recovery": {
            "complete": bool(recovery["recovered"]),
            "ratios_at_confirm": recovery_ratios,
            "final_lease_count": final_state["lease_count"],
            "final_points": final_state["point_count"],
        },
        "injections": [
            {"id": i.id, "scenario": i.scenario, "point": i.point,
             "requested_rate_rps": i.rate_rps, "requested_delay_ms": i.delay_ms,
             "effective_after": acquired[i.id]["effective"],
             "acquire_call_ms": acquired[i.id]["acquire_call_ms"],
             "release_call_ms": acquired[i.id].get("release_call_ms")}
            for i in p.injections
        ],
        "checks": checks,
        "monitor_sample_count": len(monitor_samples),
    }


def _correlate_protection(session_id: str, monitor: CampaignMonitor,
                           relay_events: list[dict], load_metrics: dict) -> list[dict]:
    out = []
    load_events_by_id: dict[str, dict] = {}
    for route in load_metrics.get("routes", {}).values():
        for ev in route.get("protect_events", []):
            if ev.get("signal_id"):
                load_events_by_id[ev["signal_id"]] = ev
    relay_by_id = {e.get("signal_id"): e for e in relay_events if e.get("signal_id")}
    for point, info in monitor.protect_emitted.items():
        sid = info["signal_id"]
        relay_ev = relay_by_id.get(sid, {})
        load_ev = load_events_by_id.get(sid, {})
        emit_ms = info["emit_epoch_ms"]
        act_ms = load_ev.get("acted_epoch_ms")
        recv_ms = relay_ev.get("recv_epoch_ms")
        fwd_ms = relay_ev.get("forward_start_epoch_ms")
        out.append({
            "point": point,
            "signal_id": sid,
            "emit_epoch_ms": emit_ms,
            "relay_recv_epoch_ms": recv_ms,
            "relay_forward_start_epoch_ms": fwd_ms,
            "load_acted_epoch_ms": act_ms,
            "configured_delay_ms": relay_ev.get("configured_delay_ms"),
            "relay_channel_delay_ms": (fwd_ms - recv_ms) if (fwd_ms and recv_ms) else None,
            "end_to_end_protect_latency_ms": (act_ms - emit_ms) if (act_ms and emit_ms) else None,
            "relay_error": relay_ev.get("error"),
        })
    return out


# =====================================================================
# 模式 4: 保护信号延迟对照(0 vs D)
# =====================================================================

def run_signal_delay(ctx: Context) -> dict:
    p = ctx.plan
    st = p.timing.get("signal_trial", {})
    baseline_ms = int(st.get("baseline_ms", 1500))
    timeout_s = int(st.get("protect_timeout_ms", 8000)) / 1000.0
    recover_ms = int(st.get("recover_ms", 2500))
    delays = [int(st.get("delay_a_ms", 0)), int(st.get("delay_b_ms", 1200))]
    sample_ms = int(p.timing.get("sample_ms", 200))
    point = p.signal_probe.point
    ratio = float(p.protect.get("rps_ratio", 0.6))
    confirm = int(p.protect.get("confirm_samples", 2))
    trials = []

    for trial_idx, delay in enumerate(delays):
        tag = f"delay{delay}"
        ctx.shaper.reset()
        ctx.relay.set_delay(0)
        ctx.relay.clear_events()
        ctx.load.close_all()
        ctx.shaper.reset_stats()
        ctx.load.reset_metrics()
        ctx.sleep_ms(300)
        base_rps, _ = measure_point_rps(ctx.shaper, point, baseline_ms / 1000.0)

        ctx.relay.set_delay(delay)
        inj = p.signal_probe
        lease_id = f"{ctx.session_id}-probe-{tag}"
        ctx.shaper.acquire({"lease_id": lease_id, "owner": ctx.session_id, "step_id": "signal-probe",
                            "point": point, "rate_rps": inj.rate_rps, "burst": inj.burst,
                            "delay_ms": inj.delay_ms, "ttl_ms": 20000})
        counters_at_inject = ctx.shaper.stats()["points"][point]
        inject_epoch = now_ms()

        # 等待监测判定并发出保护信号(本模式内联一个轻量判定循环)
        signal_info = _wait_and_emit_protect(
            ctx, point=point, baseline_rps=base_rps, ratio=ratio, confirm=confirm,
            sample_ms=sample_ms, timeout_s=timeout_s, tag=tag,
        )
        # 等待 load 真正动作
        acted = _wait_load_protect(ctx, signal_info["signal_id"], timeout_s=6.0)
        counters_at_act = ctx.shaper.stats()["points"][point]
        relay_ev = next((e for e in ctx.relay.events() if e.get("signal_id") == signal_info["signal_id"]), {})

        # 让保护生效一小段, 统计 shed
        ctx.sleep_ms(1200)
        load_metrics = ctx.load.metrics()
        shed = load_metrics["routes"][point]["shed_local"]

        req_window = int(counters_at_act.get("requests", 0)) - int(counters_at_inject.get("requests", 0))
        fwd_window = int(counters_at_act.get("forwarded", 0)) - int(counters_at_inject.get("forwarded", 0))
        thr_window = int(counters_at_act.get("throttled", 0)) - int(counters_at_inject.get("throttled", 0))
        act_epoch = acted.get("acted_epoch_ms") if acted else None
        e2e = (act_epoch - signal_info["emit_epoch_ms"]) if act_epoch else None

        trial = {
            "configured_delay_ms": delay,
            "baseline_rps": round(base_rps, 2),
            "emit_epoch_ms": signal_info["emit_epoch_ms"],
            "load_acted_epoch_ms": act_epoch,
            "measured_end_to_end_protect_latency_ms": e2e,
            "relay_channel_delay_ms": (relay_ev.get("forward_start_epoch_ms") - relay_ev["recv_epoch_ms"])
                                      if relay_ev.get("forward_start_epoch_ms") and relay_ev.get("recv_epoch_ms") else None,
            "requests_entered_before_protect": req_window,
            "forwarded_before_protect": fwd_window,
            "throttled_before_protect": thr_window,
            "shed_after_protect": shed,
            "protect_acted": acted is not None,
        }
        trials.append(trial)
        ctx.event("signal_trial_done", **trial)
        log(f"[signal-delay] d={delay}ms 端到端保护时延={e2e}ms 延迟窗口请求={req_window} shed={shed}")

        # 清理本 trial
        ctx.shaper.release(lease_id)
        ctx.relay.set_delay(0)
        ctx.load.close_all()
        ctx.sleep_ms(recover_ms)

    d0, d1 = trials[0], trials[1]
    configured_gap_ms = abs(delays[1] - delays[0])
    e2e_gap_ms = (d1["measured_end_to_end_protect_latency_ms"]
                  - d0["measured_end_to_end_protect_latency_ms"]
                  if d0["measured_end_to_end_protect_latency_ms"] is not None
                  and d1["measured_end_to_end_protect_latency_ms"] is not None else None)
    # 判据随计划配置的延迟差缩放: 实测端到端时差应至少跟上配置差的 60%,
    # 且绝对差 ≥300ms(过滤调度噪声); 完整计划(0 vs 1200)与 quick(0 vs ~420)均成立。
    gap_floor_ms = max(300, int(round(0.6 * configured_gap_ms)))
    checks = [
        ctx.check("延迟对照: 延迟组保护端到端时延随配置延迟显著增大(与配置差一致)",
                  e2e_gap_ms is not None and e2e_gap_ms >= gap_floor_ms,
                  {"delay_config_ms": delays,
                   "delay0_ms": d0["measured_end_to_end_protect_latency_ms"],
                   "delay_b_ms": d1["measured_end_to_end_protect_latency_ms"],
                   "configured_gap_ms": configured_gap_ms,
                   "measured_gap_ms": e2e_gap_ms, "required_gap_floor_ms": gap_floor_ms}),
        ctx.check("延迟对照: 信号延迟确实放大了保护前穿过限速点的真实请求量",
                  d1["requests_entered_before_protect"] > d0["requests_entered_before_protect"] * 1.3,
                  {"requests_delay0": d0["requests_entered_before_protect"],
                   "requests_delay_b": d1["requests_entered_before_protect"]}),
    ]
    ctx.report["signal_delay"] = {"trials": trials,
                                  "configured_delays_ms": delays,
                                  "measured_e2e_gap_ms": e2e_gap_ms}
    return ctx.finish(all(checks), signal_delay=ctx.report["signal_delay"])


def _wait_and_emit_protect(ctx: Context, *, point: str, baseline_rps: float, ratio: float,
                           confirm: int, sample_ms: int, timeout_s: float, tag: str) -> dict:
    last = ctx.shaper.stats()["points"][point]
    last_t = time.monotonic()
    consecutive = 0
    seq = 0
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        time.sleep(sample_ms / 1000.0)
        cur = ctx.shaper.stats()["points"][point]
        now = time.monotonic()
        dt = max(1e-6, now - last_t)
        fwd_d = int(cur.get("forwarded", 0)) - int(last.get("forwarded", 0))
        rps = fwd_d / dt
        last, last_t = cur, now
        if baseline_rps > 0 and rps / baseline_rps < ratio:
            consecutive += 1
        else:
            consecutive = 0
        if consecutive >= confirm:
            seq += 1
            signal_id = f"{ctx.session_id}-probe-{tag}-protect-{seq}"
            emit_epoch = now_ms()
            ctx.relay.send_signal({"signal_id": signal_id, "signal": "protect", "action": "open",
                                    "points": [point], "reason": "signal-delay probe",
                                    "emit_epoch_ms": emit_epoch})
            return {"signal_id": signal_id, "emit_epoch_ms": emit_epoch, "rps_at_emit": round(rps, 2)}
    raise TimeoutError(f"signal-delay trial {tag}: 保护判定超时")


def _wait_load_protect(ctx: Context, signal_id: str, timeout_s: float) -> Optional[dict]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        m = ctx.load.metrics()
        for route in m.get("routes", {}).values():
            for ev in route.get("protect_events", []):
                if ev.get("signal_id") == signal_id:
                    return ev
        time.sleep(0.1)
    return None


# =====================================================================
# 模式 5: 控制进程掉线(自我 SIGKILL)
# =====================================================================

def run_crash(ctx: Context) -> dict:
    cc = ctx.plan.timing.get("crash", {})
    pre_crash_ms = int(cc.get("pre_crash_ms", 1600))
    ttl_ms = int(cc.get("ttl_ms", 1200))
    hb_ms = int(cc.get("heartbeat_ms", 400))

    ctx.shaper.reset()
    ctx.relay.set_delay(0)
    ctx.load.close_all()

    crash_leases = [
        {"lease_id": f"{ctx.session_id}-crash-A", "owner": ctx.session_id, "step_id": "crash-A",
         "point": "p.orders", "rate_rps": 40, "burst": 8, "delay_ms": 0, "ttl_ms": ttl_ms},
        {"lease_id": f"{ctx.session_id}-crash-B", "owner": ctx.session_id, "step_id": "crash-B",
         "point": "p.catalog", "rate_rps": 30, "burst": 6, "delay_ms": 0, "ttl_ms": ttl_ms},
    ]
    hb = HeartbeatThread(ctx.shaper, [l["lease_id"] for l in crash_leases], interval_s=hb_ms / 1000.0)
    hb.start()
    for l in crash_leases:
        eff = ctx.shaper.acquire(l)
        ctx.event("crash_lease_acquired", lease_id=l["lease_id"], point=l["point"], effective=eff)
    log(f"crash 模式: 已注入 {len(crash_leases)} 个 TTL={ttl_ms}ms 租约, "
        f"{pre_crash_ms}ms 后控制进程将被 SIGKILL")
    ctx.sleep_ms(pre_crash_ms)

    crash_at = now_ms()
    ctx.report["crash"] = {
        "status": "self_kill_imminent",
        "crash_at_epoch_ms": crash_at,
        "ttl_ms": ttl_ms,
        "heartbeat_ms": hb_ms,
        "lease_ids": [l["lease_id"] for l in crash_leases],
        "lease_points": [l["point"] for l in crash_leases],
        "heartbeat_beats": hb.beats,
    }
    ctx.report["ok"] = True  # 控制器按计划"成功掉线"; 恢复由实验编排方核验
    ctx.save()
    sys.stdout.flush()
    sys.stderr.flush()
    log("!!! 控制进程掉线: os.kill(SIGKILL), 不执行任何清理 !!!")
    os.kill(os.getpid(), signal.SIGKILL)
    # 不会到达
    time.sleep(5)
    return ctx.report


# =====================================================================
# 入口
# =====================================================================

MODES = {
    "shared-check": run_shared_check,
    "parallel": lambda ctx: run_campaign(ctx, "parallel"),
    "sequential": lambda ctx: run_campaign(ctx, "sequential"),
    "signal-delay": run_signal_delay,
    "crash": run_crash,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner controller")
    parser.add_argument("--mode", required=True, choices=sorted(MODES))
    parser.add_argument("--plan", default=None)
    parser.add_argument("--shaper-url", required=True)
    parser.add_argument("--relay-url", required=True)
    parser.add_argument("--load-url", required=True)
    parser.add_argument("--out", default=None)
    parser.add_argument("--session-id", default=None)
    parser.add_argument("--quick", action="store_true")
    args = parser.parse_args(argv)

    ctx = Context(args)
    try:
        fn = MODES[args.mode]
        result = fn(ctx)
        if args.mode == "crash":
            return 0  # 理论上已被 SIGKILL
        ok = bool(result.get("ok", False))
        log(f"controller[{args.mode}] 完成 ok={ok} -> {args.out}")
        return 0 if ok else 2
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        ctx.report["error"] = f"{type(exc).__name__}: {exc}"
        ctx.finish(False, error=ctx.report["error"])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
