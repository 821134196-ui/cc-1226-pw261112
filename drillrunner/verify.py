"""真实本地流量残留限制验证。

在所有演练阶段结束后, 用独立于负载生成器的探针进程逻辑(本模块线程池,
仍是真实 loopback TCP HTTP 流量)对每个限速点:
  1. 检查 shaper 控制面: 租约数/有效策略必须为 0;
  2. 突发探针: 高并发突发请求必须全部 200、无 429、延迟正常
     (残留低速桶会导致 429 或秒级串行化);
  3. 持续探针: 闭环绕流吞吐必须高于绝对下限;
  4. (可选)与直连依赖源站的突发对比, 代理开销不得让突发耗时放大超过阈值。
"""
from __future__ import annotations

import argparse
import http.client
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from .clients import ShaperClient
from .util import write_json


def _one_get(base_url: str, path: str, timeout: float) -> tuple[Optional[int], float, Optional[str]]:
    u = urlparse(base_url)
    t0 = time.monotonic()
    try:
        conn = http.client.HTTPConnection(u.hostname or "127.0.0.1", u.port or 80, timeout=timeout)
        try:
            conn.request("GET", path, headers={"Accept": "application/json"})
            resp = conn.getresponse()
            resp.read()
            return resp.status, (time.monotonic() - t0) * 1000.0, None
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return None, (time.monotonic() - t0) * 1000.0, f"{type(exc).__name__}: {exc}"


def _percentile(sorted_values: list[float], p: float) -> Optional[float]:
    if not sorted_values:
        return None
    idx = min(len(sorted_values) - 1, int(round(p * (len(sorted_values) - 1))))
    return round(sorted_values[idx], 2)


def burst_probe(base_url: str, path: str, *, n: int = 96, concurrency: int = 24,
                timeout: float = 5.0) -> dict[str, Any]:
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(lambda _: _one_get(base_url, path, timeout), range(n)))
    wall = max(1e-6, time.monotonic() - t0)
    lat = sorted(r[1] for r in results if r[0] is not None)
    statuses: dict[int, int] = {}
    errors = 0
    for status, _ms, err in results:
        if status is None:
            errors += 1
        else:
            statuses[status] = statuses.get(status, 0) + 1
    ok = statuses.get(200, 0)
    throttled = statuses.get(429, 0)
    return {
        "kind": "burst", "target": base_url, "path": path,
        "requests": n, "concurrency": concurrency,
        "ok_2xx": ok, "rate_limited_429": throttled,
        "http_other": sum(c for s, c in statuses.items() if s not in (200, 429)),
        "connection_errors": errors,
        "wall_s": round(wall, 3), "rps": round(n / wall, 1),
        "latency_p50_ms": _percentile(lat, 0.50),
        "latency_p95_ms": _percentile(lat, 0.95),
        "latency_max_ms": round(max((r[1] for r in results), default=0.0), 2),
        "statuses": {str(k): v for k, v in sorted(statuses.items())},
    }


def sustained_probe(base_url: str, path: str, *, duration_s: float = 2.5,
                   workers: int = 8, timeout: float = 5.0) -> dict[str, Any]:
    stop = time.monotonic() + duration_s
    counters = {"ok": 0, "throttled": 0, "other": 0, "errors": 0}
    latencies: list[float] = []
    lock = threading.Lock()

    def worker() -> None:
        while time.monotonic() < stop:
            status, ms, _err = _one_get(base_url, path, timeout)
            with lock:
                latencies.append(ms)
                if status == 200:
                    counters["ok"] += 1
                elif status == 429:
                    counters["throttled"] += 1
                elif status is None:
                    counters["errors"] += 1
                else:
                    counters["other"] += 1

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    t0 = time.monotonic()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    wall = max(1e-6, time.monotonic() - t0)
    lat = sorted(latencies)
    total = sum(counters.values())
    return {
        "kind": "sustained", "target": base_url, "path": path,
        "duration_s": duration_s, "workers": workers,
        "requests": total, **counters,
        "rps": round(total / wall, 1),
        "ok_rps": round(counters["ok"] / wall, 1),
        "latency_p50_ms": _percentile(lat, 0.50),
        "latency_p95_ms": _percentile(lat, 0.95),
    }


def verify_topology(
    shaper_url: str,
    routes: list[dict[str, str]],
    *,
    direct_url: Optional[str] = None,
    burst_n: int = 96,
    sustained_s: float = 2.5,
    min_sustained_ok_rps: float = 150.0,
    burst_wall_ratio_max: float = 3.0,
) -> dict[str, Any]:
    """执行完整残留验证, 返回结构化结果; passed=True 表示无任何残留限制。"""
    shaper = ShaperClient(shaper_url)
    state = shaper.state()
    checks: list[dict[str, Any]] = []
    route_results: list[dict[str, Any]] = []
    residual: list[dict[str, Any]] = []

    state_clean = state.get("lease_count", 0) == 0 and state.get("point_count", 0) == 0
    checks.append({"name": "control_state_zero_leases", "passed": state_clean,
                   "detail": {"lease_count": state.get("lease_count"),
                              "point_count": state.get("point_count"),
                              "points": state.get("points")}})
    if not state_clean:
        residual.append({"type": "active_leases", "state": state})

    for route in routes:
        point, path = route["point"], route["path"]
        burst = burst_probe(shaper_url, path, n=burst_n, concurrency=24)
        sustained = sustained_probe(shaper_url, path, duration_s=sustained_s, workers=8)
        entry: dict[str, Any] = {"point": point, "path": path, "burst": burst, "sustained": sustained}

        burst_ok = (
            burst["ok_2xx"] == burst["requests"]
            and burst["rate_limited_429"] == 0
            and burst["connection_errors"] == 0
            and burst["wall_s"] <= 5.0
        )
        checks.append({"name": f"burst_no_residual_limit:{point}", "passed": burst_ok,
                       "detail": {k: burst[k] for k in
                                  ("requests", "ok_2xx", "rate_limited_429", "connection_errors",
                                   "wall_s", "rps", "latency_p95_ms")}})
        if not burst_ok:
            residual.append({"type": "burst_throttled_or_slow", "point": point, "burst": burst})

        sust_ok = sustained["throttled"] == 0 and sustained["errors"] == 0 \
            and sustained["ok_rps"] >= min_sustained_ok_rps
        checks.append({"name": f"sustained_throughput_baseline:{point}", "passed": sust_ok,
                       "detail": {"ok_rps": sustained["ok_rps"],
                                  "min_required": min_sustained_ok_rps,
                                  "throttled": sustained["throttled"],
                                  "latency_p95_ms": sustained["latency_p95_ms"]}})
        if not sust_ok:
            residual.append({"type": "sustained_throughput_low", "point": point, "sustained": sustained})

        if direct_url:
            direct_burst = burst_probe(direct_url, path, n=burst_n, concurrency=24)
            ratio = round(burst["wall_s"] / max(1e-6, direct_burst["wall_s"]), 2)
            proxy_ok = direct_burst["ok_2xx"] == burst_n and ratio <= burst_wall_ratio_max
            checks.append({"name": f"proxy_overhead_vs_direct:{point}", "passed": proxy_ok,
                           "detail": {"shaper_wall_s": burst["wall_s"],
                                      "direct_wall_s": direct_burst["wall_s"],
                                      "wall_ratio": ratio, "max_allowed": burst_wall_ratio_max,
                                      "direct_statuses": direct_burst["statuses"]}})
            entry["direct_burst"] = direct_burst
            entry["burst_wall_ratio_vs_direct"] = ratio
            if not proxy_ok:
                residual.append({"type": "proxy_slow_vs_direct", "point": point, "ratio": ratio})
        route_results.append(entry)

    passed = all(c["passed"] for c in checks)
    return {
        "ok": passed,
        "verified_epoch_ms": int(time.time() * 1000),
        "shaper_url": shaper_url,
        "direct_url": direct_url,
        "checks": checks,
        "routes": route_results,
        "residual_limits": residual,
        "conclusion": "未发现残留限制: 控制面租约为 0, 真实突发/持续流量全部正常放行"
        if passed else "发现残留限制或恢复不完整, 见 residual_limits",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner verify")
    parser.add_argument("--shaper-url", required=True)
    parser.add_argument("--direct-url", default=None)
    parser.add_argument("--routes-json", default=None,
                        help='[{"point":"p.orders","path":"/orders"}]; 默认读 plans/drill-plan.json')
    parser.add_argument("--out", default=None)
    parser.add_argument("--burst-n", type=int, default=96)
    args = parser.parse_args(argv)

    if args.routes_json:
        routes = json_loads(args.routes_json)
    else:
        from .model import Plan
        routes = [{"point": p.point, "path": p.path} for p in Plan.load().points]

    result = verify_topology(args.shaper_url, routes, direct_url=args.direct_url, burst_n=args.burst_n)
    if args.out:
        write_json(args.out, result)
    print(json_dumps(result))
    return 0 if result["ok"] else 1


def json_loads(s: str) -> Any:
    import json
    return json.loads(s)


def json_dumps(obj: Any) -> str:
    import json
    return json.dumps(obj, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    raise SystemExit(main())
