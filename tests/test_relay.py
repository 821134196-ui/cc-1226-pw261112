"""信号延迟中继进程的真实 HTTP 测试: 延迟可配置且实际送达被推迟。"""
import json
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from drillrunner.clients import RelayClient
from drillrunner.supervisor import ProcessSupervisor

RECEIVED: list[tuple[float, dict]] = []


class ReceiverHandler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n)
        try:
            payload = json.loads(body.decode())
        except Exception:  # noqa: BLE001
            payload = {}
        RECEIVED.append((time.time(), payload))
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):  # noqa: A003
        pass


class TestSignalRelay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        RECEIVED.clear()
        cls.receiver = ThreadingHTTPServer(("127.0.0.1", 0), ReceiverHandler)
        cls.receiver.daemon_threads = True
        cls.recv_port = cls.receiver.server_address[1]
        threading.Thread(target=cls.receiver.serve_forever, daemon=True).start()
        cls.tmp = Path(tempfile.mkdtemp(prefix="drill-relay-test-"))
        cls.sup = ProcessSupervisor(cls.tmp / "run")
        cls.relay = cls.sup.spawn_role(
            "relay", "relay", ["--target", f"http://127.0.0.1:{cls.recv_port}"])
        cls.client = RelayClient(cls.relay.url)

    @classmethod
    def tearDownClass(cls):
        cls.sup.stop_all()
        cls.receiver.shutdown()
        cls.receiver.server_close()

    def _wait_signal(self, signal_id, timeout=6.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for ts, payload in RECEIVED:
                if payload.get("signal_id") == signal_id:
                    return ts, payload
            time.sleep(0.05)
        return None, None

    def test_delays_signal_by_configured_ms(self):
        self.client.set_delay(300)
        t0 = time.time()
        self.client.send_signal({"signal_id": "sig-delayed", "action": "open", "points": ["p"]})
        ts, payload = self._wait_signal("sig-delayed")
        self.assertIsNotNone(payload, "中继未送达信号")
        elapsed = (ts - t0) * 1000
        self.assertGreaterEqual(elapsed, 250, f"延迟未生效: {elapsed:.0f}ms")
        self.assertLess(elapsed, 2000)
        ev = next(e for e in self.client.events() if e["signal_id"] == "sig-delayed")
        channel = ev["forward_start_epoch_ms"] - ev["recv_epoch_ms"]
        self.assertGreaterEqual(channel, 250)
        self.assertLess(channel, 1500)

    def test_zero_delay_delivers_immediately(self):
        self.client.set_delay(0)
        t0 = time.time()
        self.client.send_signal({"signal_id": "sig-fast", "action": "close", "points": ["p"]})
        ts, payload = self._wait_signal("sig-fast")
        self.assertIsNotNone(payload)
        self.assertLess((ts - t0) * 1000, 800)


if __name__ == "__main__":
    unittest.main()
