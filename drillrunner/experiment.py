"""对比实验编排: 起本地拓扑 → 依次执行各控制器模式 → 崩溃观测 → 最终验证 → 报告。

所有被控制的对象都是本包自带的本地测试进程(127.0.0.1); 控制器以独立
子进程运行, 因此 crash 模式的 SIGKILL 是真实的"控制进程掉线"。
"""
from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from .clients import LoadClient, RelayClient, ShaperClient, wait_until
from .model import Plan
from .monitor import measure_baseline, wait_recovery
from .report import build_comparison_rows, write_reports
from .supervisor import ProcessSupervisor
from .util import DEFAULT_RESULTS_DIR, log, now_ms, write_json
from .verify import verify_topology

CONTROLLER_TIMEOUT_S = 240


def run_experiment(
    plan: Optional[Plan] = None,
    *,
    run_dir: Optional[Path] = None,
    results_dir: Optional[Path] = None,
    quick: bool = False,
) -> dict[str, Any]:
    plan = plan or Plan.load(quick=quick)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    run_dir = Path(run_dir) if run_dir else DEFAULT_RESULTS_DIR / "runs" / f"{stamp}-{os_getpid()}"
    artifacts = run_dir / "artifacts"
    artifacts.mkdir(parents=True, exist_ok=True)
    results_dir = Path(results_dir) if results_dir else DEFAULT_RESULTS_DIR
    plan_path = artifacts / "plan.json"
    write_json(plan_path, plan.raw)

    agg: dict[str, Any] = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "plan": plan.name,
        "quick": quick,
        "run_dir": str(run_dir),
        "phases": {},
        "overall_ok": False,
    }

    supervisor = ProcessSupervisor(run_dir)
    topo = None
    try:
        log(f"实验运行目录: {run_dir}")
        topo = supervisor.start_topology(plan)
        agg["topology"] = topo.as_dict()
        shaper = ShaperClient(topo.shaper_url)
        relay = RelayClient(topo.relay_url)
        load = LoadClient(topo.load_url)

        def run_controller(mode: str, session: str, *, extra_args: Optional[list[str]] = None,
                           timeout: float = CONTROLLER_TIMEOUT_S) -> tuple[dict, int, Path]:
            out = artifacts / f"{mode}.json"
            argv = ["controller", "--mode", mode, "--plan", str(plan_path),
                    "--shaper-url", topo.shaper_url, "--relay-url", topo.relay_url,
                    "--load-url", topo.load_url, "--out", str(out), "--session-id", session]
            if quick:
                argv.append("--quick")
            if extra_args:
                argv.extend(extra_args)
            proc, _log, _h = supervisor.spawn_session(f"ctrl-{mode}", argv, log_name=f"controller-{mode}")
            try:
                proc.wait(timeout=timeout)
                rc = proc.returncode
            except Exception:  # noqa: BLE001 - 超时则杀掉并继续收集报告
                proc.kill()
                proc.wait(timeout=5)
                rc = proc.returncode
            report: dict[str, Any] = {}
            if out.exists():
                from .util import read_json
                try:
                    report = read_json(out)
                except Exception as exc:  # noqa: BLE001
                    report = {"error": f"cannot read controller report: {exc}"}
            report["_process_returncode"] = rc
            write_json(out, report)
            log(f"控制器 {mode} 退出 rc={rc} report_ok={report.get('ok')}")
            # 阶段间兜底恢复, 保证下一阶段从干净状态开始
            _emergency_recover(shaper, relay, load)
            time.sleep(0.8)
            return report, rc, out

        # ---- 阶段 1: 共享点引用计数核验 ----
        agg["phases"]["shared_check"], rc_sc, _ = run_controller(
            "shared-check", f"drill-{stamp}-shared")

        # ---- 阶段 2/3: 并行 vs 逐项 ----
        agg["phases"]["parallel"], rc_par, _ = run_controller(
            "parallel", f"drill-{stamp}-parallel")
        agg["phases"]["sequential"], rc_seq, _ = run_controller(
            "sequential", f"drill-{stamp}-sequential")

        # ---- 阶段 4: 保护信号延迟对照 ----
        agg["phases"]["signal_delay"], rc_sd, _ = run_controller(
            "signal-delay", f"drill-{stamp}-signaldelay")

        # ---- 阶段 5: 控制进程掉线 ----
        agg["phases"]["crash"] = _run_crash_phase(
            plan, supervisor, topo, shaper, relay, load, artifacts, stamp, quick)

        # ---- 阶段 6: 最终真实流量残留验证 ----
        # 先停止 campaign 负载生成器: 各模式的恢复完整性已由各自控制器与
        # crash 阶段的真实流量轮询证明; 最终闸门使用独立探针, 让探针流量
        # 成为唯一背景流量, 避免持续 ~400rps 的 campaign 背景造成连接竞争。
        log("停止 campaign 负载生成器, 开始独立残留验证 ...")
        supervisor.stop_role("load")
        routes = [{"point": p.point, "path": p.path} for p in plan.points]
        log("开始最终真实流量残留验证 ...")
        verification = verify_topology(
            topo.shaper_url, routes, direct_url=topo.dep_url,
            burst_n=64 if quick else 96,
            sustained_s=1.2 if quick else 2.5,
        )
        verification["load_generator_stopped_before_probe"] = True
        write_json(artifacts / "verification.json", verification)
        agg["phases"]["verification"] = verification

    finally:
        # ---- 清理: 先停止全部受管进程, 再采集进程/端口卫生状态 ----
        supervisor.stop_all()
        time.sleep(1.0)
        leftover = supervisor.leftover_processes()
        ports = supervisor.ports_listening()
        teardown = {
            "leftover_roles": leftover,
            "ports_listening_after_stop": ports,
            "clean": not leftover and all(v is False for v in ports.values()),
        }
        agg["teardown"] = teardown
        log(f"清理检查: {teardown}")

    # ---- 汇总对比表与总体结论 ----
    agg["comparison_rows"] = build_comparison_rows(
        agg["phases"].get("parallel", {}), agg["phases"].get("sequential", {}))

    phase_ok = {
        "shared_check": bool(agg["phases"].get("shared_check", {}).get("ok")),
        "parallel": bool(agg["phases"].get("parallel", {}).get("ok")),
        "sequential": bool(agg["phases"].get("sequential", {}).get("ok")),
        "signal_delay": bool(agg["phases"].get("signal_delay", {}).get("ok")),
        "crash": all(c.get("passed") for c in agg["phases"].get("crash", {}).get("checks", [])),
        "verification": bool(agg["phases"].get("verification", {}).get("ok")),
        "teardown": bool(agg.get("teardown", {}).get("clean")),
    }
    agg["phase_ok"] = phase_ok
    agg["overall_ok"] = all(phase_ok.values())

    json_path, md_path = write_reports(agg, results_dir)
    # 同时在 run_dir 留一份
    write_json(run_dir / "report.json", agg)
    log(f"报告已生成: {md_path}")
    log(f"结构化结果: {json_path}")
    log(f"各阶段通过情况: {phase_ok}")
    return agg


def _emergency_recover(shaper: ShaperClient, relay: RelayClient, load: LoadClient) -> None:
    try:
        shaper.reset()
    except Exception:  # noqa: BLE001
        pass
    try:
        relay.set_delay(0)
    except Exception:  # noqa: BLE001
        pass
    try:
        load.close_all()
    except Exception:  # noqa: BLE001
        pass


def _run_crash_phase(plan: Plan, supervisor: ProcessSupervisor, topo: Any,
                     shaper: ShaperClient, relay: RelayClient, load: LoadClient,
                     artifacts: Path, stamp: str, quick: bool) -> dict[str, Any]:
    cc = plan.timing.get("crash", {})
    clear_timeout_s = int(cc.get("clear_timeout_ms", 8000)) / 1000.0
    ttl_ms = int(cc.get("ttl_ms", 1200))

    # 崩溃前先测一个基线(此时所有熔断闭合、无租约)
    _emergency_recover(shaper, relay, load)
    points = [p.point for p in plan.points]
    baseline = measure_baseline(shaper, points, 1200 if quick else 1800)
    baseline_rps = {p: baseline[p]["rps"] for p in points}

    out = artifacts / "crash-controller.json"
    session = f"drill-{stamp}-crash"
    argv = ["controller", "--mode", "crash", "--plan", str(artifacts / "plan.json"),
            "--shaper-url", topo.shaper_url, "--relay-url", topo.relay_url,
            "--load-url", topo.load_url, "--out", str(out), "--session-id", session]
    if quick:
        argv.append("--quick")
    proc, _log, _h = supervisor.spawn_session("ctrl-crash", argv, log_name="controller-crash")

    try:
        proc.wait(timeout=40)
        exit_code = proc.returncode
    except Exception:  # noqa: BLE001
        proc.kill()
        proc.wait(timeout=5)
        exit_code = proc.returncode

    from .util import read_json
    crash_report: dict[str, Any] = {}
    if out.exists():
        try:
            crash_report = read_json(out)
        except Exception as exc:  # noqa: BLE001
            crash_report = {"error": str(exc)}
    crash_at = (crash_report.get("crash") or {}).get("crash_at_epoch_ms") or now_ms()
    crash_meta = crash_report.get("crash") or {}

    # 轮询控制面: TTL 过期 + sweep 后租约应归零
    cleared_at: Optional[float] = None
    state_trace: list[dict] = []
    deadline = time.monotonic() + clear_timeout_s
    while time.monotonic() < deadline:
        st = shaper.state()
        state_trace.append({"elapsed_ms": int(now_ms() - crash_at), "lease_count": st["lease_count"],
                            "point_count": st["point_count"]})
        if st["lease_count"] == 0:
            cleared_at = time.monotonic()
            break
        time.sleep(0.1)
    clear_elapsed_ms = (now_ms() - crash_at) if cleared_at is not None else None

    # 编排器执行显式恢复(真实的 recover 动作)
    recover_epoch = now_ms()
    _emergency_recover(shaper, relay, load)
    post_state = shaper.state()

    recovery = wait_recovery(shaper, baseline_rps, timeout_s=10.0, sample_ms=200,
                             ratio_threshold=0.9, confirm_samples=2)
    final_load = load.metrics()

    checks = [
        {"name": "控制进程确实被 SIGKILL 终止(exit code -9)",
         "passed": exit_code == -9, "detail": {"exit_code": exit_code}},
        {"name": f"掉线后 TTL({ttl_ms}ms)+后台 sweep 自动清空全部租约",
         "passed": clear_elapsed_ms is not None and clear_elapsed_ms <= int(clear_timeout_s * 1000),
         "detail": {"crash_to_state_clear_ms": clear_elapsed_ms,
                    "timeout_ms": int(clear_timeout_s * 1000),
                    "state_trace_tail": state_trace[-5:]}},
        {"name": "显式 recover 后控制面零租约",
         "passed": post_state["lease_count"] == 0 and post_state["point_count"] == 0,
         "detail": {"lease_count": post_state["lease_count"], "point_count": post_state["point_count"]}},
        {"name": "恢复后真实流量回到崩溃前基线(≥90%)且无 429 增量",
         "passed": bool(recovery["recovered"]),
         "detail": {"recovery": {k: v for k, v in recovery.items() if k != "history"},
                    "baseline_rps": baseline_rps,
                    "load_routes": {p: {"breaker_open": v["breaker_open"], "ok": v["ok"],
                                        "throttled_429": v["throttled_429"], "shed": v["shed_local"]}
                                    for p, v in final_load.get("routes", {}).items()}}},
    ]
    result = {
        "phase": "controller-crash",
        "session_id": session,
        "exit_code": exit_code,
        "crash_at_epoch_ms": crash_at,
        "ttl_ms": crash_meta.get("ttl_ms", ttl_ms),
        "lease_count": len(crash_meta.get("lease_ids", []) or []),
        "lease_points": crash_meta.get("lease_points", []),
        "crash_to_state_clear_ms": clear_elapsed_ms,
        "recover_epoch_ms": recover_epoch,
        "traffic_recovered_after_recover": bool(recovery["recovered"]),
        "recovery_detail": {k: v for k, v in recovery.items() if k != "history"},
        "post_recover_state": {"lease_count": post_state["lease_count"],
                               "point_count": post_state["point_count"]},
        "checks": checks,
    }
    write_json(artifacts / "crash-report.json", result)
    log(f"crash 阶段: rc={exit_code} 租约清空={clear_elapsed_ms}ms 流量恢复={recovery['recovered']}")
    return result


def os_getpid() -> int:
    import os
    return os.getpid()
