"""role: relay —— 保护信号延迟中继(故障注入点 signal.protect)。

监测/控制器把"保护信号"(如熔断 open/close)POST 到本进程 /signal;
中继按当前配置的 delay_ms 延迟后转发到受保护进程(load)的 /control/protect。
每次信号记录完整时间线(接收/开始转发/送达), 用于实测"保护信号延迟"
对影响窗口的放大作用。延迟可运行时调整(注入/清除)。
"""
from __future__ import annotations

import argparse
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any

from .httpapi import QuietHandler, install_term_handler, request_json, start_role_server
from .util import now_ms


class RelayApp:
    def __init__(self, target_url: str) -> None:
        self.target_url = target_url.rstrip("/")
        self.lock = threading.Lock()
        self.delay_ms = 0.0
        self.events: deque[dict[str, Any]] = deque(maxlen=500)
        self._seq = 0

    def set_delay(self, delay_ms: float) -> dict:
        with self.lock:
            self.delay_ms = max(0.0, float(delay_ms))
            return {"ok": True, "delay_ms": self.delay_ms}

    def get_config(self) -> dict:
        with self.lock:
            return {"ok": True, "delay_ms": self.delay_ms, "target": self.target_url}

    def record(self, event: dict) -> None:
        with self.lock:
            self.events.append(event)

    def list_events(self) -> list[dict]:
        with self.lock:
            return list(self.events)

    def clear_events(self) -> None:
        with self.lock:
            self.events.clear()

    def submit(self, payload: dict) -> dict:
        with self.lock:
            self._seq += 1
            seq = self._seq
            delay = self.delay_ms
        signal_id = str(payload.get("signal_id") or f"sig-{seq}-{now_ms()}")
        recv_at = now_ms()
        event = {
            "seq": seq,
            "signal_id": signal_id,
            "action": payload.get("action"),
            "points": payload.get("points", []),
            "configured_delay_ms": delay,
            "recv_epoch_ms": recv_at,
            "forward_start_epoch_ms": None,
            "delivered_epoch_ms": None,
            "downstream_status": None,
            "error": None,
        }
        self.record(event)
        thread = threading.Thread(
            target=self._deliver, args=(event, payload, delay), name=f"relay-deliver-{seq}", daemon=True
        )
        thread.start()
        return {"ok": True, "signal_id": signal_id, "scheduled_delay_ms": delay, "recv_epoch_ms": recv_at}

    def _deliver(self, event: dict, payload: dict, delay_ms: float) -> None:
        try:
            if delay_ms > 0:
                time.sleep(delay_ms / 1000.0)
            event["forward_start_epoch_ms"] = now_ms()
            status, data = request_json(
                "POST", f"{self.target_url}/control/protect", payload, timeout=5.0
            )
            event["delivered_epoch_ms"] = now_ms()
            event["downstream_status"] = status
            event["downstream_response"] = data
        except Exception as exc:  # noqa: BLE001
            event["delivered_epoch_ms"] = now_ms()
            event["error"] = f"{type(exc).__name__}: {exc}"
        # deque 里的 dict 是同一引用, 字段更新即可见


def build_handler(app: RelayApp) -> type[BaseHTTPRequestHandler]:
    class RelayHandler(QuietHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self.send_json({"ok": True, "role": "relay", **app.get_config()})
            elif path == "/relay/config":
                self.send_json(app.get_config())
            elif path == "/relay/events":
                self.send_json({"ok": True, "events": app.list_events()})
            else:
                self.send_json({"error": "not_found"}, status=404)

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/relay/config":
                payload = self.read_json_body()
                self.send_json(app.set_delay(float(payload.get("delay_ms", 0))))
            elif path == "/signal":
                payload = self.read_json_body()
                self.send_json(app.submit(payload), status=202)
            elif path == "/relay/events/clear":
                app.clear_events()
                self.send_json({"ok": True})
            else:
                self.send_json({"error": "not_found"}, status=404)

    return RelayHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drillrunner relay")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--ready-file", type=Path, default=None)
    parser.add_argument("--target", required=True, help="受保护进程控制基址, 如 http://127.0.0.1:PORT")
    args = parser.parse_args(argv)

    app = RelayApp(args.target)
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
