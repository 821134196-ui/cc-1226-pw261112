"""drillrunner 命令行入口。

子命令:
  demo        一键运行完整对比实验(起拓扑→五阶段→报告→残留验证)
  up          仅启动本地拓扑(常驻), 打印各角色地址与 curl 示例
  down        停止 `up` 启动的常驻拓扑
  recover     紧急释放指定 shaper 的全部租约并复位 relay/熔断
  verify      对运行中的 shaper 做真实流量残留验证
  dep/shaper/relay/load/controller   各角色进程入口(通常由 supervisor 拉起)
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any, Optional

from .util import DEFAULT_RESULTS_DIR, log


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m drillrunner",
        description="只控制本地测试进程的故障演练器: 限速注入/引用计数释放/恢复监测/对照实验",
    )
    sub = parser.add_subparsers(dest="command")

    p_demo = sub.add_parser("demo", help="运行完整对照实验并生成报告")
    p_demo.add_argument("--plan", default=None, help="计划 JSON 路径(默认 plans/drill-plan.json)")
    p_demo.add_argument("--quick", action="store_true", help="压缩时序的冒烟运行")
    p_demo.add_argument("--run-dir", default=None)
    p_demo.add_argument("--results-dir", default=None)

    p_up = sub.add_parser("up", help="启动常驻本地拓扑并打印地址")
    p_up.add_argument("--plan", default=None)
    p_up.add_argument("--run-dir", default=str(DEFAULT_RESULTS_DIR / "runs" / "manual"))

    p_down = sub.add_parser("down", help="停止 up 启动的拓扑")
    p_down.add_argument("--run-dir", default=str(DEFAULT_RESULTS_DIR / "runs" / "manual"))

    p_rec = sub.add_parser("recover", help="紧急释放全部租约并复位信号/熔断")
    p_rec.add_argument("--shaper-url", required=True)
    p_rec.add_argument("--relay-url", default=None)
    p_rec.add_argument("--load-url", default=None)

    sub.add_parser("verify", help="真实流量残留验证(参数见 verify --help)")

    for role in ("dep", "shaper", "relay", "load", "controller"):
        sub.add_parser(role, help=f"角色进程: {role}(参数见 {role} --help)")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        _build_parser().print_help()
        return 0

    command = argv[0]
    rest = argv[1:]

    # 角色进程直接转发(它们有自己的 argparse)
    if command in ("dep", "shaper", "relay", "load", "controller"):
        from . import controller as controller_mod
        from . import dep as dep_mod
        from . import loadgen as load_mod
        from . import relay as relay_mod
        from . import shaper as shaper_mod
        roles = {
            "dep": dep_mod.main,
            "shaper": shaper_mod.main,
            "relay": relay_mod.main,
            "load": load_mod.main,
            "controller": controller_mod.main,
        }
        return roles[command](rest)

    if command == "verify":
        from .verify import main as verify_main
        return verify_main(rest)

    if command == "demo":
        return _cmd_demo(rest)
    if command == "up":
        return _cmd_up(rest)
    if command == "down":
        return _cmd_down(rest)
    if command == "recover":
        return _cmd_recover(rest)

    print(f"未知子命令: {command}", file=sys.stderr)
    _build_parser().print_help(sys.stderr)
    return 2


def _cmd_demo(rest: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner demo")
    parser.add_argument("--plan", default=None)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--run-dir", default=None)
    parser.add_argument("--results-dir", default=None)
    args = parser.parse_args(rest)

    from .experiment import run_experiment
    from .model import Plan

    plan = Plan.load(args.plan)  # 原始时序; quick 由实验层传给控制器/验证
    agg = run_experiment(
        plan,
        run_dir=Path(args.run_dir) if args.run_dir else None,
        results_dir=Path(args.results_dir) if args.results_dir else None,
        quick=args.quick,
    )
    log("=" * 70)
    log(f"总体通过: {agg['overall_ok']}")
    for phase, ok in agg.get("phase_ok", {}).items():
        log(f"  - {phase}: {'PASS' if ok else 'FAIL'}")
    latest_md = DEFAULT_RESULTS_DIR / "REPORT.md"
    log(f"Markdown 报告: {latest_md}")
    return 0 if agg["overall_ok"] else 1


def _cmd_up(rest: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner up")
    parser.add_argument("--plan", default=None)
    parser.add_argument("--run-dir", default=str(DEFAULT_RESULTS_DIR / "runs" / "manual"))
    args = parser.parse_args(rest)

    from .model import Plan
    from .supervisor import ProcessSupervisor

    plan = Plan.load(args.plan)
    run_dir = Path(args.run_dir)
    sup = ProcessSupervisor(run_dir)
    topo = sup.start_topology(plan)
    log("拓扑已启动(进程在后台常驻, 日志在 "
        f"{run_dir / 'logs'}):")
    print()
    print(f"  dep    : {topo.dep_url}")
    print(f"  shaper : {topo.shaper_url}   (数据面经此访问 /orders /catalog /search)")
    print(f"  load   : {topo.load_url}")
    print(f"  relay  : {topo.relay_url}")
    print()
    print("  真实流量示例:")
    print(f"    curl -s {topo.shaper_url}/orders | head -c 200; echo")
    print(f"    curl -s {topo.shaper_url}/control/state | python3 -m json.tool | head -40")
    print()
    print("  停止: python3 -m drillrunner down --run-dir", run_dir)
    return 0


def _cmd_down(rest: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner down")
    parser.add_argument("--run-dir", default=str(DEFAULT_RESULTS_DIR / "runs" / "manual"))
    args = parser.parse_args(rest)
    from .supervisor import stop_manual_run
    import json
    result = stop_manual_run(Path(args.run_dir))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _cmd_recover(rest: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner recover")
    parser.add_argument("--shaper-url", required=True)
    parser.add_argument("--relay-url", default=None)
    parser.add_argument("--load-url", default=None)
    args = parser.parse_args(rest)

    from .clients import LoadClient, RelayClient, ShaperClient

    result: dict[str, Any] = {"shaper_reset": None}
    result["shaper_reset"] = ShaperClient(args.shaper_url).reset()
    if args.relay_url:
        result["relay"] = RelayClient(args.relay_url).set_delay(0)
    if args.load_url:
        result["load"] = LoadClient(args.load_url).close_all()
    import json
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
