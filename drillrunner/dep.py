"""role: dep —— 本地依赖源站(被测下游)。

纯标准库 HTTP 服务, 只监听 loopback。提供 /orders /catalog /search 等
确定性小响应, 并按路径计数; 可用 --base-latency-ms 注入固定基础延迟。
"""
from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any

from .httpapi import QuietHandler, install_term_handler, start_role_server

_PAYLOADS: dict[str, Any] = {
    "/orders": [
        {"id": f"ORD-{i:05d}", "sku": f"SKU-{i % 97:03d}", "qty": (i % 5) + 1, "amount": round(9.9 + i * 0.7, 2)}
        for i in range(24)
    ],
    "/catalog": [
        {"id": f"CAT-{i:04d}", "name": f"商品 {i}", "price": round(1.0 + i * 1.37, 2), "stock": (i * 13) % 500}
        for i in range(64)
    ],
    "/search": [
        {"id": f"HIT-{i:04d}", "title": f"搜索结果 {i}", "score": round(1 - i * 0.01, 4)}
        for i in range(12)
    ],
}


class DepApp:
    def __init__(self, base_latency_ms: float) -> None:
        self.base_latency_ms = base_latency_ms
        self.lock = threading.Lock()
        self.counts: dict[str, int] = {}
        self.started_at = time.time()

    def bump(self, path: str) -> None:
        key = path.split("?", 1)[0]
        with self.lock:
            self.counts[key] = self.counts.get(key, 0) + 1

    def stats(self) -> dict:
        with self.lock:
            return {"ok": True, "role": "dep", "uptime_s": round(time.time() - self.started_at, 3),
                    "base_latency_ms": self.base_latency_ms, "counts": dict(self.counts)}


def build_handler(app: DepApp) -> type[BaseHTTPRequestHandler]:
    class DepHandler(QuietHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self.send_json(app.stats())
                return
            if path == "/dep/stats":
                self.send_json(app.stats())
                return
            app.bump(self.path)
            if app.base_latency_ms > 0:
                time.sleep(app.base_latency_ms / 1000.0)
            payload = _PAYLOADS.get(path)
            if payload is None:
                self.send_json({"error": "not_found", "path": path}, status=404)
                return
            body = json.dumps({"path": path, "server": "depd", "items": payload}, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Dep-Request", f"{time.time_ns() % 10_000_000_000}")
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] == "/dep/reset":
                with app.lock:
                    app.counts.clear()
                self.send_json({"ok": True})
                return
            self.send_json({"error": "method_not_allowed"}, status=405)

    return DepHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner dep")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--ready-file", type=Path, default=None)
    parser.add_argument("--base-latency-ms", type=float, default=2.0)
    args = parser.parse_args(argv)

    app = DepApp(args.base_latency_ms)
    server = start_role_server(build_handler(app), args.ready_file, args.host, args.port)
    install_term_handler(server.shutdown)
    try:
        while True:
            time.sleep(3600)
    except SystemExit:
        server.shutdown()
        server.server_close()
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
