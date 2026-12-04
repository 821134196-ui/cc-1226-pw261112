"""role: shaper —— 限速代理(数据面) + 租约注册表(控制面)。

数据面: 接收真实 loopback HTTP 流量, 按"限速点"匹配路由到上游依赖,
        对每个点执行 令牌桶限速 + 固定附加延迟; 令牌等待超过队列超时
        则返回真实的 429(带 Retry-After), 与生产限速点行为一致。
控制面: /control/leases* 提供租约 acquire/heartbeat/release/reset,
        /control/state 暴露引用计数与调和后的有效策略, /stats 暴露流量指标。
后台:   守护线程周期 sweep 过期租约 —— 控制进程掉线后 TTL 到期自动释放。
"""
from __future__ import annotations

import argparse
import http.client
import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from .httpapi import QuietHandler, install_term_handler, start_role_server
from .registry import EffectivePolicy, LeaseRegistry
from .tokens import TokenBucket

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
}


class PointStats:
    def __init__(self, point: str) -> None:
        self.point = point
        self.lock = threading.Lock()
        self.requests = 0
        self.forwarded = 0
        self.throttled = 0
        self.upstream_errors = 0
        self.slow_forwarded = 0
        self.wait_ms_sum = 0.0
        self.delay_ms_sum = 0.0
        self.latencies_ms: deque[float] = deque(maxlen=4000)
        self.started_at = time.time()

    def record_latency(self, ms: float) -> None:
        with self.lock:
            self.latencies_ms.append(round(ms, 3))

    def snapshot(self) -> dict:
        with self.lock:
            lat = sorted(self.latencies_ms)
            p50 = _percentile(lat, 0.50)
            p95 = _percentile(lat, 0.95)
            p99 = _percentile(lat, 0.99)
            return {
                "point": self.point,
                "requests": self.requests,
                "forwarded": self.forwarded,
                "throttled": self.throttled,
                "upstream_errors": self.upstream_errors,
                "slow_forwarded": self.slow_forwarded,
                "wait_ms_avg": round(self.wait_ms_sum / max(1, self.requests), 3),
                "delay_ms_avg": round(self.delay_ms_sum / max(1, self.forwarded), 3),
                "latency_p50_ms": p50,
                "latency_p95_ms": p95,
                "latency_p99_ms": p99,
                "uptime_s": round(time.time() - self.started_at, 3),
            }

    def reset(self) -> None:
        with self.lock:
            self.requests = self.forwarded = self.throttled = 0
            self.upstream_errors = self.slow_forwarded = 0
            self.wait_ms_sum = self.delay_ms_sum = 0.0
            self.latencies_ms.clear()
            self.started_at = time.time()


def _percentile(sorted_values: list[float], p: float) -> Optional[float]:
    if not sorted_values:
        return None
    idx = min(len(sorted_values) - 1, int(round(p * (len(sorted_values) - 1))))
    return round(sorted_values[idx], 3)


class PointRuntime:
    """一个限速点的数据面运行时: 当前有效策略 + 令牌桶 + 统计。"""

    def __init__(self, point: str, queue_timeout_s: float, slow_threshold_ms: float) -> None:
        self.point = point
        self.queue_timeout_s = queue_timeout_s
        self.slow_threshold_ms = slow_threshold_ms
        self.lock = threading.Lock()
        self.effective: Optional[EffectivePolicy] = None
        self.bucket: Optional[TokenBucket] = None
        self.stats = PointStats(point)

    def apply(self, eff: Optional[EffectivePolicy]) -> None:
        with self.lock:
            self.effective = eff
            if eff is None:
                self.bucket = None
                return
            if self.bucket is None:
                self.bucket = TokenBucket(eff.rate_rps, eff.burst)
            else:
                self.bucket.reconfigure(eff.rate_rps, eff.burst)

    def policy(self) -> Optional[EffectivePolicy]:
        with self.lock:
            return self.effective

    def shape(self) -> tuple[bool, float]:
        """返回 (是否放行, 令牌等待毫秒)。策略为空直接放行。"""
        with self.lock:
            eff = self.effective
            bucket = self.bucket
            timeout = self.queue_timeout_s
        if eff is None or bucket is None:
            return True, 0.0
        t0 = time.monotonic()
        ok = bucket.acquire(timeout=timeout)
        return ok, (time.monotonic() - t0) * 1000.0


class ShaperApp:
    def __init__(
        self,
        routes: list[dict[str, str]],
        upstream_url: str,
        queue_timeout_ms: float,
        slow_threshold_ms: float,
    ) -> None:
        self.upstream = urlparse(upstream_url)
        self.upstream_url = upstream_url.rstrip("/")
        # path 前缀 -> point, 按长度降序以便最长前缀匹配
        self.routes: list[tuple[str, str]] = sorted(
            ((r["path"], r["point"]) for r in routes), key=lambda x: len(x[0]), reverse=True
        )
        self.routes_by_point = {point: path for path, point in self.routes}
        self.queue_timeout_s = queue_timeout_ms / 1000.0
        self.slow_threshold_ms = slow_threshold_ms
        self.runtimes: dict[str, PointRuntime] = {
            point: PointRuntime(point, self.queue_timeout_s, slow_threshold_ms)
            for _, point in self.routes
        }
        self.registry = LeaseRegistry(on_change=self._on_change)
        self._stop = threading.Event()
        self._sweeper = threading.Thread(target=self._sweep_loop, name="lease-sweeper", daemon=True)
        self._sweeper.start()

    def _on_change(self, point: str, eff: Optional[EffectivePolicy]) -> None:
        rt = self.runtimes.get(point)
        if rt is not None:
            rt.apply(eff)

    def _sweep_loop(self) -> None:
        while not self._stop.wait(0.1):
            try:
                self.registry.sweep()
            except Exception:  # noqa: BLE001 - 回收线程不能死
                pass

    def shutdown(self) -> None:
        self._stop.set()

    def match_point(self, path: str) -> Optional[str]:
        for prefix, point in self.routes:
            if path == prefix or path.startswith(prefix.rstrip("/") + "/") or prefix == "/":
                return point
        return None

    def stats_snapshot(self) -> dict:
        return {
            "ok": True,
            "role": "shaper",
            "upstream": self.upstream_url,
            "now_epoch_ms": int(time.time() * 1000),
            "points": {p: rt.stats.snapshot() for p, rt in self.runtimes.items()},
            "control": self.registry.state(),
        }

    def reset_stats(self) -> None:
        for rt in self.runtimes.values():
            rt.stats.reset()

    def control_state(self) -> dict:
        """注册表状态 + 补全所有已配置限速点(即使当前无租约, 也显式给出空视图)。"""
        st = self.registry.state()
        for point in self.runtimes:
            if point not in st["points"]:
                st["points"][point] = {"effective": None, "lease_count": 0, "leases": []}
        st["configured_point_count"] = len(self.runtimes)
        return st


def _forward(app: ShaperApp, handler: BaseHTTPRequestHandler, body: bytes) -> tuple[int, list[tuple[str, str]], bytes]:
    """把请求转发到上游依赖, 返回 (status, 响应头列表, body)。"""
    u = app.upstream
    conn = http.client.HTTPConnection(u.hostname or "127.0.0.1", u.port or 80, timeout=10)
    try:
        headers: dict[str, str] = {}
        for k, v in handler.headers.items():
            if k.lower() in HOP_BY_HOP:
                continue
            headers[k] = v
        conn.request(handler.command, handler.path, body=body if body else None, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        out_headers = [(k, v) for k, v in resp.getheaders() if k.lower() not in HOP_BY_HOP]
        return resp.status, out_headers, raw
    finally:
        conn.close()


def build_handler(app: ShaperApp) -> type[BaseHTTPRequestHandler]:
    class ShaperHandler(QuietHandler):
        # ---------- 控制面 ----------
        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path == "/health":
                self.send_json({"ok": True, "role": "shaper", "leases": app.registry.lease_count()})
            elif path == "/stats":
                self.send_json(app.stats_snapshot())
            elif path == "/control/state":
                self.send_json(app.control_state())
            else:
                self._handle_data("GET")

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path == "/control/leases":
                self._acquire_lease()
            elif path.endswith("/heartbeat") and path.startswith("/control/leases/"):
                lease_id = path[len("/control/leases/"):-len("/heartbeat")]
                ok = app.registry.heartbeat(lease_id)
                self.send_json({"ok": ok, "lease_id": lease_id}, status=200 if ok else 404)
            elif path == "/control/reset":
                payload = self.read_json_body()
                points = app.registry.reset(owner=payload.get("owner"))
                self.send_json({"ok": True, "cleared_points": points, "state": app.control_state()})
            elif path == "/control/stats/reset":
                app.reset_stats()
                self.send_json({"ok": True})
            else:
                self._handle_data("POST")

        def do_DELETE(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path.startswith("/control/leases/"):
                lease_id = path[len("/control/leases/"):]
                eff = app.registry.release(lease_id)
                self.send_json({"ok": True, "lease_id": lease_id,
                                "effective": eff.to_dict() if eff is not None else None})
            else:
                self.send_json({"error": "not_found"}, status=404)

        def _acquire_lease(self) -> None:
            try:
                req = self.read_json_body()
                lease_id = str(req["lease_id"])
                point = str(req["point"])
                rate = float(req["rate_rps"])
                burst = int(req.get("burst", 10))
                delay = float(req.get("delay_ms", 0.0))
                ttl = req.get("ttl_ms")
                ttl_ms = int(ttl) if ttl is not None else None
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                self.send_json({"error": f"invalid lease request: {exc}"}, status=400)
                return
            if point not in app.routes_by_point:
                self.send_json({"error": f"unknown point {point!r}; known: {sorted(app.routes_by_point)}"}, status=400)
                return
            if rate < 0 or burst < 1 or delay < 0:
                self.send_json({"error": "rate/burst/delay must be non-negative (burst>=1)"}, status=400)
                return
            eff = app.registry.acquire(
                lease_id=lease_id,
                owner=str(req.get("owner", "unknown")),
                step_id=str(req.get("step_id", "")),
                point=point,
                rate_rps=rate,
                burst=burst,
                delay_ms=delay,
                ttl_ms=ttl_ms,
            )
            self.send_json({"ok": True, "effective": eff.to_dict()})

        # ---------- 数据面 ----------
        def _handle_data(self, method: str) -> None:
            path = urlparse(self.path).path
            point = app.match_point(path)
            if point is None:
                self.send_json({"error": "no route for path", "path": path}, status=404)
                return
            rt = app.runtimes[point]
            rt.stats.requests += 1
            t_start = time.monotonic()
            body = b""
            if method == "POST":
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                    body = self.rfile.read(length) if length > 0 else b""
                except Exception:  # noqa: BLE001
                    body = b""
            try:
                allowed, wait_ms = rt.shape()
                rt.stats.wait_ms_sum += wait_ms
                if not allowed:
                    rt.stats.throttled += 1
                    retry_after = max(1, int(round(rt.queue_timeout_s * 1000)))
                    self.send_json(
                        {"error": "rate_limited", "point": point, "path": path,
                         "retry_after_ms": retry_after},
                        status=429,
                    )
                    rt.stats.record_latency((time.monotonic() - t_start) * 1000)
                    return
                eff = rt.policy()
                if eff is not None and eff.delay_ms > 0:
                    time.sleep(eff.delay_ms / 1000.0)
                    rt.stats.delay_ms_sum += eff.delay_ms
                try:
                    status, out_headers, resp_body = _forward(app, self, body)
                except Exception as exc:  # noqa: BLE001 - 上游不可达也要给出真实错误
                    rt.stats.upstream_errors += 1
                    self.send_json({"error": "upstream_error", "point": point, "detail": str(exc)}, status=502)
                    rt.stats.record_latency((time.monotonic() - t_start) * 1000)
                    return
                rt.stats.forwarded += 1
                total_ms = (time.monotonic() - t_start) * 1000
                if total_ms >= app.slow_threshold_ms:
                    rt.stats.slow_forwarded += 1
                rt.stats.record_latency(total_ms)
                self.send_response(status)
                sent_ct = False
                for k, v in out_headers:
                    if k.lower() == "content-length":
                        continue
                    if k.lower() == "content-type":
                        sent_ct = True
                    self.send_header(k, v)
                if not sent_ct:
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(resp_body)))
                self.end_headers()
                try:
                    self.wfile.write(resp_body)
                except BrokenPipeError:
                    pass
            finally:
                pass

    return ShaperHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner shaper")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--ready-file", type=Path, default=None)
    parser.add_argument("--upstream", required=True, help="上游依赖基址, 如 http://127.0.0.1:PORT")
    parser.add_argument("--routes-json", required=True, help='[{"point":"p.orders","path":"/orders"}]')
    parser.add_argument("--queue-timeout-ms", type=float, default=500)
    parser.add_argument("--slow-threshold-ms", type=float, default=120)
    args = parser.parse_args(argv)

    routes = json.loads(args.routes_json)
    app = ShaperApp(routes, args.upstream, args.queue_timeout_ms, args.slow_threshold_ms)
    server = start_role_server(build_handler(app), args.ready_file, args.host, args.port)

    def _shutdown() -> None:
        app.shutdown()
        server.shutdown()
        server.server_close()

    install_term_handler(_shutdown)
    try:
        while True:
            time.sleep(3600)
    except SystemExit:
        _shutdown()
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
