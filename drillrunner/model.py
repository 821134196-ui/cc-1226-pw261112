"""演练计划模型。计划是纯数据(JSON), 控制器只执行白名单操作, 不执行任何 shell。"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .util import read_json


@dataclass(frozen=True)
class PointDef:
    point: str
    path: str
    dep_endpoint: str


@dataclass(frozen=True)
class LoadRoute:
    point: str
    path: str
    offered_rps: float
    workers: int


@dataclass(frozen=True)
class Injection:
    id: str
    scenario: str
    point: str
    rate_rps: float
    burst: int
    delay_ms: float = 0.0


@dataclass(frozen=True)
class Plan:
    raw: dict[str, Any]
    name: str
    host: str
    dep_base_latency_ms: float
    shaper_queue_timeout_ms: float
    slow_threshold_ms: float
    points: list[PointDef]
    load_routes: list[LoadRoute]
    timing: dict[str, Any]
    protect: dict[str, Any]
    campaign_signal_delay_ms: float
    injections: list[Injection]
    shared_a: Injection
    shared_b: Injection
    signal_probe: Injection

    @classmethod
    def load(cls, path: Path | str | None = None, *, quick: bool = False) -> "Plan":
        raw = read_json(path) if path else read_json(Path(__file__).resolve().parent.parent / "plans" / "drill-plan.json")
        return cls.from_dict(raw, quick=quick)

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, quick: bool = False) -> "Plan":
        topo = raw.get("topology", {})
        timing = dict(raw.get("timing", {}))
        if quick:
            timing = _scale_timing(timing, 0.35)
        points = [
            PointDef(p["point"], p["path"], p.get("dep_endpoint", p["path"]))
            for p in raw.get("points", [])
        ]
        load_routes = [
            LoadRoute(r["point"], r["path"], float(r.get("offered_rps", 100)), int(r.get("workers", 4)))
            for r in raw.get("load", {}).get("routes", [])
        ]
        camp = raw.get("campaign", {})
        injections = [
            Injection(
                id=i["id"], scenario=i.get("scenario", i["id"]), point=i["point"],
                rate_rps=float(i["rate_rps"]), burst=int(i.get("burst", 10)),
                delay_ms=float(i.get("delay_ms", 0)),
            )
            for i in camp.get("injections", [])
        ]
        sc = raw.get("shared_check", {})
        sa = sc.get("lease_a", {})
        sb = sc.get("lease_b", {})
        sp = raw.get("signal_delay_probe", {})
        return cls(
            raw=raw,
            name=raw.get("name", "drill-plan"),
            host=topo.get("host", "127.0.0.1"),
            dep_base_latency_ms=float(topo.get("dep_base_latency_ms", 2)),
            shaper_queue_timeout_ms=float(topo.get("shaper_queue_timeout_ms", 500)),
            slow_threshold_ms=float(topo.get("slow_threshold_ms", 120)),
            points=points,
            load_routes=load_routes,
            timing=timing,
            protect=raw.get("protect", {"rps_ratio": 0.6, "confirm_samples": 2}),
            campaign_signal_delay_ms=float(camp.get("signal_delay_ms", 0)),
            injections=injections,
            shared_a=Injection(
                id=sa.get("id", "shared-A"), scenario="shared-check", point=sa["point"],
                rate_rps=float(sa.get("rate_rps", 80)), burst=int(sa.get("burst", 16)),
                delay_ms=float(sa.get("delay_ms", 0)),
            ),
            shared_b=Injection(
                id=sb.get("id", "shared-B"), scenario="shared-check", point=sb["point"],
                rate_rps=float(sb.get("rate_rps", 30)), burst=int(sb.get("burst", 6)),
                delay_ms=float(sb.get("delay_ms", 80)),
            ),
            signal_probe=Injection(
                id=sp.get("id", "signal-probe"), scenario="signal-delay", point=sp["point"],
                rate_rps=float(sp.get("rate_rps", 25)), burst=int(sp.get("burst", 5)),
                delay_ms=float(sp.get("delay_ms", 0)),
            ),
        )

    def point_path_map(self) -> dict[str, str]:
        return {p.point: p.path for p in self.points}

    def route_config_json(self) -> list[dict[str, Any]]:
        return [
            {"point": r.point, "path": r.path, "offered_rps": r.offered_rps, "workers": r.workers}
            for r in self.load_routes
        ]

    def timing_ms(self, key: str, default: int) -> int:
        return int(self.timing.get(key, default))


def _scale_timing(timing: dict[str, Any], scale: float) -> dict[str, Any]:
    """quick 模式压缩所有时长; 测量窗口保留下限以保证速率估计稳定。"""
    out: dict[str, Any] = {}
    measure_keys = ("baseline_ms", "measure_ms", "baseline_window_ms")
    for k, v in timing.items():
        if isinstance(v, dict):
            out[k] = _scale_timing(v, scale)
        elif k.endswith("_ms") and isinstance(v, (int, float)):
            if v == 0:
                # 显式零值(如 signal_trial.delay_a_ms=0 的零延迟对照组)必须原样保留,
                # 不能被 quick 缩放的下限抬升, 否则对照实验失去零延迟基线。
                out[k] = 0
            else:
                floor = 800 if any(m in k for m in measure_keys) else 120
                out[k] = max(floor, int(round(v * scale)))
        else:
            out[k] = v
    return out
