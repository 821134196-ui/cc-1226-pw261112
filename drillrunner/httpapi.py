"""标准库 HTTP 辅助: 轻量 JSON 客户端 + 角色服务器启动/就绪探测。"""
from __future__ import annotations

import http.client
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlparse

from .util import log


class HTTPError(RuntimeError):
    def __init__(self, status: int, body: str, url: str):
        super().__init__(f"HTTP {status} for {url}: {body[:200]}")
        self.status = status
        self.body = body
        self.url = url


def request_json(
    method: str,
    url: str,
    payload: Optional[dict] = None,
    *,
    timeout: float = 5.0,
    expect_status: Optional[tuple[int, ...]] = None,
) -> tuple[int, Any]:
    """发起 HTTP 请求并解析 JSON。返回 (status, json_or_None)。"""
    u = urlparse(url)
    body = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(body))
    conn = http.client.HTTPConnection(u.hostname or "127.0.0.1", u.port or 80, timeout=timeout)
    try:
        conn.request(method, u.path or "/", body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        status = resp.status
        data: Any = None
        if raw:
            try:
                data = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                data = {"_raw": raw.decode("utf-8", "replace")}
        if expect_status and status not in expect_status:
            raise HTTPError(status, raw.decode("utf-8", "replace"), url)
        return status, data
    finally:
        conn.close()


def get_json(url: str, timeout: float = 5.0) -> Any:
    _, data = request_json("GET", url, timeout=timeout, expect_status=(200,))
    return data


def post_json(url: str, payload: Optional[dict] = None, timeout: float = 5.0) -> Any:
    _, data = request_json("POST", url, payload, timeout=timeout, expect_status=(200,))
    return data


def delete_json(url: str, timeout: float = 5.0) -> Any:
    _, data = request_json("DELETE", url, timeout=timeout, expect_status=(200,))
    return data


def wait_health(health_url: str, timeout: float = 15.0, interval: float = 0.1) -> dict:
    """轮询健康检查 URL 直到返回 {"ok": true}。传入完整的 /health 地址。"""
    deadline = time.monotonic() + timeout
    last_err: Optional[Exception] = None
    while time.monotonic() < deadline:
        try:
            data = get_json(health_url, timeout=1.5)
            if isinstance(data, dict) and data.get("ok"):
                return data
        except Exception as exc:  # noqa: BLE001 - 启动期连接拒绝是正常的
            last_err = exc
        time.sleep(interval)
    raise RuntimeError(f"health check failed for {health_url}: {last_err}")


def reserve_port() -> int:
    """让内核分配一个空闲 loopback 端口(仅用于手工固定端口场景的提示)。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


class QuietHandler(BaseHTTPRequestHandler):
    """所有角色 handler 的基类: 安静日志 + 通用 JSON 应答。"""

    server_version = "drillrunner/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003 - stdlib 签名
        return  # 角色日志统一重定向到文件, 不逐请求打印

    # --- 工具 ---
    def send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        if not raw:
            return {}
        return json.loads(raw.decode("utf-8"))


class DrillThreadingHTTPServer(ThreadingHTTPServer):
    """多线程 HTTP 服务器: 放大 listen backlog, 避免突发并发新连接在
    高背景流量下因 accept 队列过小触发 SYN 重传(表现为 ~1s 量级尾延迟)。"""

    request_queue_size = 128
    daemon_threads = True
    allow_reuse_address = True


def start_role_server(
    handler_cls: type[BaseHTTPRequestHandler],
    ready_file: Optional[Path],
    host: str = "127.0.0.1",
    port: int = 0,
) -> ThreadingHTTPServer:
    """创建并在后台线程启动角色服务器; 写 ready 文件。返回 server。"""
    server = DrillThreadingHTTPServer((host, port), handler_cls)
    actual_port = int(server.server_address[1])
    if ready_file is not None:
        ready_file.parent.mkdir(parents=True, exist_ok=True)
        ready_file.write_text(
            json.dumps({"pid": os_getpid(), "host": host, "port": actual_port}),
            encoding="utf-8",
        )
    thread = threading.Thread(target=server.serve_forever, name=f"role-{handler_cls.__name__}", daemon=True)
    thread.start()
    log(f"{handler_cls.__name__} listening on http://{host}:{actual_port}")
    return server


def os_getpid() -> int:
    import os

    return os.getpid()


def install_term_handler(shutdown: Callable[[], None]) -> None:
    """角色进程收到 SIGTERM/SIGINT 时优雅退出。"""
    import signal

    def _handler(signum: int, frame: Any) -> None:  # noqa: ARG001
        try:
            shutdown()
        finally:
            raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)
