"""role: load —— 真实本地流量生成器 + 保护(熔断)执行端。

- 按计划为每条路由启动若干工作线程, 以目标 offered_rps 节奏向 shaper 发
  真实 HTTP GET(loopback TCP), 记录状态码/延迟/错误。
- 每个点一个熔断器状态; 收到经 relay 转发来的 /control/protect open/close
  后切换: open 时工作线程在本地短路(shed), 不再向限速点发请求 —— 这就是
  "保护动作"; 信号延迟越久, 延迟窗口内穿过限速点的真实请求越多。
- /metrics 输出累计计数、近期延迟分位、熔断状态与保护事件时间线。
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

from .httpapi import QuietHandler, install_term_handler, start_role_server
from .tokens import Pacer
from .util import now_ms


class RouteWorker:
    def __init__(self, point: str, path: str, shaper_url: str, offered_rps: float, workers: int) -> None:
        self.point = point
        self.path = path
        from urllib.parse import urlparse

        parsed = urlparse(shaper_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 80
        # 每个工作线程各自持有一个 Pacer, 速率为 offered/workers;
        # 不能跨线程共享同一个 Pacer(否则锁内 sleep 会把多线程串行化)。
        self.per_worker_rps = max(1.0, offered_rps / max(1, workers))
        self.stop_event = threading.Event()
        self.threads: list[threading.Thread] = []
        self.workers = workers
        # 指标
        self.lock = threading.Lock()
        self.attempt = 0
        self.ok = 0
        self.throttled = 0
        self.http_error = 0
        self.error = 0
        self.shed = 0
        self.latency_sum_ms = 0.0
        self.latency_samples: deque[float] = deque(maxlen=4000)
        # 熔断
        self.breaker_open = False
        self.breaker_changed_epoch_ms = None
        self.protect_events: deque[dict] = deque(maxlen=200)

    def set_breaker(self, action: str, signal_id: str = "", reason: str = "") -> dict:
        with self.lock:
            if action == "open":
                self.breaker_open = True
            elif action == "close":
                self.breaker_open = False
            else:
                return {"ok": False, "error": f"unknown action {action}"}
            self.breaker_changed_epoch_ms = now_ms()
            ev = {
                "signal_id": signal_id,
                "action": action,
                "reason": reason,
                "acted_epoch_ms": self.breaker_changed_epoch_ms,
                "breaker_open": self.breaker_open,
            }
            self.protect_events.append(ev)
            return {"ok": True, "point": self.point, **ev}

    def is_open(self) -> bool:
        with self.lock:
            return self.breaker_open

    def run(self) -> None:
        for i in range(self.workers):
            t = threading.Thread(target=self._worker_loop, name=f"load-{self.point}-{i}", daemon=True)
            t.start()
            self.threads.append(t)

    def stop(self) -> None:
        self.stop_event.set()

    def _worker_loop(self) -> None:
        pacer = Pacer(self.per_worker_rps)
        while not self.stop_event.is_set():
            pacer.wait()
            if self.stop_event.is_set():
                break
            if self.is_open():
                with self.lock:
                    self.shed += 1
                self.stop_event.wait(0.02)
                continue
            t0 = time.monotonic()
            status = None
            try:
                conn = http.client.HTTPConnection(self.host, self.port, timeout=3.0)
                try:
                    conn.request("GET", self.path, headers={"Accept": "application/json"})
                    resp = conn.getresponse()
                    resp.read()
                    status = resp.status
                finally:
                    conn.close()
                ms = (time.monotonic() - t0) * 1000.0
                with self.lock:
                    self.attempt += 1
                    self.latency_sum_ms += ms
                    self.latency_samples.append(round(ms, 3))
                    if status == 200:
                        self.ok += 1
                    elif status == 429:
                        self.throttled += 1
                    else:
                        self.http_error += 1
            except Exception:  # noqa: BLE001 - 真实网络错误计入指标而非崩溃
                with self.lock:
                    self.attempt += 1
                    self.error += 1

    def metrics(self) -> dict:
        with self.lock:
            lat = sorted(self.latency_samples)
            p50 = _pct(lat, 0.50)
            p95 = _pct(lat, 0.95)
            return {
                "point": self.point,
                "path": self.path,
                "workers": self.workers,
                "breaker_open": self.breaker_open,
                "breaker_changed_epoch_ms": self.breaker_changed_epoch_ms,
                "attempt": self.attempt,
                "ok": self.ok,
                "throttled_429": self.throttled,
                "http_error": self.http_error,
                "connection_error": self.error,
                "shed_local": self.shed,
                "latency_avg_ms": round(self.latency_sum_ms / max(1, self.ok), 3),
                "latency_p50_ms": p50,
                "latency_p95_ms": p95,
                "protect_events": list(self.protect_events),
            }

    def reset_metrics(self) -> None:
        with self.lock:
            self.attempt = self.ok = self.throttled = self.http_error = self.error = self.shed = 0
            self.latency_sum_ms = 0.0
            self.latency_samples.clear()


def _pct(values: list[float], p: float) -> Optional[float]:
    if not values:
        return None
    idx = min(len(values) - 1, int(round(p * (len(values) - 1))))
    return round(values[idx], 3)


class LoadApp:
    def __init__(self, shaper_url: str, routes: list[dict]) -> None:
        self.shaper_url = shaper_url.rstrip("/")
        self.workers: dict[str, RouteWorker] = {}
        for r in routes:
            w = RouteWorker(
                point=r["point"], path=r["path"], shaper_url=self.shaper_url,
                offered_rps=float(r.get("offered_rps", 100)), workers=int(r.get("workers", 4)),
            )
            self.workers[r["point"]] = w

    def start(self) -> None:
        for w in self.workers.values():
            w.run()

    def stop(self) -> None:
        for w in self.workers.values():
            w.stop()

    def protect(self, payload: dict) -> dict:
        action = str(payload.get("action", "open"))
        points = payload.get("points") or list(self.workers.keys())
        signal_id = str(payload.get("signal_id", ""))
        reason = str(payload.get("reason", ""))
        results = {}
        for point in points:
            w = self.workers.get(point)
            if w is None:
                results[point] = {"ok": False, "error": "unknown point"}
            else:
                results[point] = w.set_breaker(action, signal_id=signal_id, reason=reason)
        return {"ok": all(v.get("ok") for v in results.values()), "results": results,
                "received_epoch_ms": now_ms()}

    def metrics(self) -> dict:
        return {"ok": True, "role": "load", "shaper_url": self.shaper_url,
                "now_epoch_ms": now_ms(),
                "routes": {p: w.metrics() for p, w in self.workers.items()}}

    def reset_metrics(self) -> None:
        for w in self.workers.values():
            w.reset_metrics()
        for w in self.workers.values():
            w.protect_events.clear()


def build_handler(app: LoadApp) -> type[BaseHTTPRequestHandler]:
    class LoadHandler(QuietHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self.send_json({"ok": True, "role": "load", "routes": list(app.workers)})
            elif path == "/metrics":
                self.send_json(app.metrics())
            else:
                self.send_json({"error": "not_found"}, status=404)

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/control/protect":
                payload = self.read_json_body()
                self.send_json(app.protect(payload))
            elif path == "/control/breaker/close-all":
                self.send_json(app.protect({"action": "close", "points": list(app.workers)}))
            elif path == "/metrics/reset":
                app.reset_metrics()
                self.send_json({"ok": True})
            else:
                self.send_json({"error": "not_found"}, status=404)

    return LoadHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner load")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--ready-file", type=Path, default=None)
    parser.add_argument("--shaper-url", required=True)
    parser.add_argument("--routes-json", required=True)
    args = parser.parse_args(argv)

    routes = json.loads(args.routes_json)
    app = LoadApp(args.shaper_url, routes)
    app.start()
    server = start_role_server(build_handler(app), args.ready_file, args.host, args.port)

    def _shutdown() -> None:
        app.stop()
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
