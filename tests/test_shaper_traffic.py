"""通过真实子进程(dep + shaper)与真实 loopback HTTP 流量验证数据面。"""
import tempfile
import unittest
from pathlib import Path

from drillrunner.clients import ShaperClient
from drillrunner.httpapi import HTTPError
from drillrunner.monitor import measure_point_rps
from drillrunner.supervisor import ProcessSupervisor
from drillrunner.verify import burst_probe, sustained_probe


class TestShaperRealTraffic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="drill-shaper-test-"))
        cls.sup = ProcessSupervisor(cls.tmp / "run")
        cls.dep = cls.sup.spawn_role("dep", "dep", ["--base-latency-ms", "1"])
        routes = '[{"point":"p.orders","path":"/orders"},{"point":"p.catalog","path":"/catalog"}]'
        cls.shaper = cls.sup.spawn_role(
            "shaper", "shaper",
            ["--upstream", cls.dep.url, "--routes-json", routes,
             "--queue-timeout-ms", "300", "--slow-threshold-ms", "80"],
        )
        cls.client = ShaperClient(cls.shaper.url)

    @classmethod
    def tearDownClass(cls):
        cls.sup.stop_all()

    def test_01_baseline_burst_all_ok(self):
        b = burst_probe(self.shaper.url, "/orders", n=40, concurrency=12)
        self.assertEqual(b["ok_2xx"], 40, b)
        self.assertEqual(b["rate_limited_429"], 0, b)
        self.assertEqual(b["connection_errors"], 0, b)

    def test_02_lease_throttles_real_traffic_and_release_restores(self):
        self.client.reset()
        self.client.reset_stats()
        self.client.acquire({
            "lease_id": "test-throttle", "owner": "unit-test", "point": "p.orders",
            "rate_rps": 20, "burst": 4, "delay_ms": 0, "ttl_ms": 30000,
        })
        try:
            # 持续真实流量: 8 并发闭环
            slow = sustained_probe(self.shaper.url, "/orders", duration_s=2.0, workers=8)
            self.assertLessEqual(slow["ok_rps"], 45, f"限速未生效: {slow}")
            self.assertGreaterEqual(slow["throttled"], 1, f"应出现真实 429: {slow}")
            # 计数器侧: 转发速率也应被压在令牌速率附近
            rps, deltas = measure_point_rps(self.client, "p.orders", 1.2)
            self.assertLessEqual(rps, 40, f"转发 rps 异常: {rps} deltas={deltas}")
        finally:
            self.client.release("test-throttle")

        # 释放后: 控制面清空 + 真实流量恢复
        self.assertIsNone(self.client.state()["points"].get("p.orders", {}).get("effective"))
        fast = sustained_probe(self.shaper.url, "/orders", duration_s=2.0, workers=8)
        self.assertEqual(fast["throttled"], 0, fast)
        self.assertGreaterEqual(fast["ok_rps"], 150, f"释放后吞吐未恢复: {fast}")

    def test_03_shared_point_refcount_over_http(self):
        self.client.reset()
        self.client.acquire({"lease_id": "A", "owner": "sa", "point": "p.catalog",
                             "rate_rps": 80, "burst": 16})
        self.client.acquire({"lease_id": "B", "owner": "sb", "point": "p.catalog",
                             "rate_rps": 30, "burst": 6, "delay_ms": 80})
        st = self.client.state()["points"]["p.catalog"]
        self.assertEqual(st["lease_count"], 2)
        self.assertEqual(st["effective"]["rate_rps"], 30)
        self.assertEqual(st["effective"]["delay_ms"], 80)

        # 撤回 A: B 仍在(client.release 直接返回撤回后的调和有效策略 dict)
        eff = self.client.release("A")
        self.assertEqual(eff["lease_ids"], ["B"])
        st = self.client.state()["points"]["p.catalog"]
        self.assertEqual(st["lease_count"], 1)
        self.assertEqual(st["leases"][0]["lease_id"], "B")
        self.assertEqual(st["effective"]["rate_rps"], 30)

        # 撤回 B: 点清空
        self.client.release("B")
        st = self.client.state()["points"]["p.catalog"]
        self.assertEqual(st["lease_count"], 0)
        self.assertIsNone(st["effective"])

    def test_04_ttl_lease_auto_expires(self):
        self.client.reset()
        self.client.acquire({"lease_id": "ttl1", "owner": "ttl", "point": "p.orders",
                             "rate_rps": 10, "burst": 2, "ttl_ms": 500})
        def empty():
            return self.client.state()["lease_count"] == 0
        self.assertTrue(_wait(empty, 5.0), "TTL 租约未被回收")

    def test_05_unknown_point_rejected(self):
        with self.assertRaises(HTTPError) as cm:
            self.client.acquire({"lease_id": "x", "owner": "t", "point": "nope",
                                "rate_rps": 10})
        self.assertEqual(cm.exception.status, 400)


def _wait(pred, timeout):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.1)
    return False


if __name__ == "__main__":
    unittest.main()
