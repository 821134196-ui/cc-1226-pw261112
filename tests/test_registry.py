"""LeaseRegistry 引用计数 / 共享点调和 / TTL 回收的单元测试。"""
import unittest

from drillrunner.registry import LeaseRegistry


class TestLeaseRegistry(unittest.TestCase):
    def setUp(self):
        self.changes = []
        self.reg = LeaseRegistry(on_change=lambda p, eff: self.changes.append((p, eff)))
        self.clock = [1_000_000.0]  # time.time() 秒

    def _clock_now(self):
        return self.clock[0]

    def test_single_lease_acquire_and_release_clears_point(self):
        reg = LeaseRegistry(clock=self._clock_now)
        eff = reg.acquire(lease_id="L1", owner="S1", point="P", rate_rps=10, burst=2)
        self.assertEqual(eff.rate_rps, 10)
        self.assertIsNotNone(reg.effective("P"))
        after = reg.release("L1")
        self.assertIsNone(after)
        self.assertIsNone(reg.effective("P"))
        self.assertEqual(reg.lease_count(), 0)

    def test_shared_point_withdraw_one_keeps_other(self):
        """核心不变量: 撤回一个情景不得清掉另一个仍需要的共享限制。"""
        reg = LeaseRegistry(clock=self._clock_now)
        reg.acquire(lease_id="A", owner="scenario-A", point="shared", rate_rps=80, burst=16)
        reg.acquire(lease_id="B", owner="scenario-B", point="shared", rate_rps=30, burst=6, delay_ms=80)

        eff = reg.effective("shared")
        self.assertEqual(eff.lease_ids, ("A", "B"))
        self.assertEqual(eff.rate_rps, 30)       # 最严速率
        self.assertEqual(eff.burst, 6)           # 最严突发
        self.assertEqual(eff.delay_ms, 80)       # 最大延迟

        after_a = reg.release("A")
        self.assertIsNotNone(after_a, "撤回 A 后点必须仍有策略")
        self.assertEqual(after_a.lease_ids, ("B",))
        self.assertEqual(after_a.rate_rps, 30)
        self.assertEqual(reg.lease_count(), 1)

        state = reg.state()
        self.assertEqual(state["points"]["shared"]["lease_count"], 1)
        self.assertEqual(state["points"]["shared"]["leases"][0]["lease_id"], "B")

        after_b = reg.release("B")
        self.assertIsNone(after_b, "最后一个租约撤回后点才清空")
        self.assertEqual(reg.state()["point_count"], 0)

    def test_reconcile_relaxes_when_tight_lease_removed(self):
        """更严的租约撤回后, 策略应按剩余宽松租约调和(放宽而非清空)。"""
        reg = LeaseRegistry(clock=self._clock_now)
        reg.acquire(lease_id="loose", owner="A", point="P", rate_rps=100, burst=20)
        reg.acquire(lease_id="tight", owner="B", point="P", rate_rps=20, burst=4)
        self.assertEqual(reg.effective("P").rate_rps, 20)
        reg.release("tight")
        eff = reg.effective("P")
        self.assertIsNotNone(eff)
        self.assertEqual(eff.rate_rps, 100)
        self.assertEqual(eff.burst, 20)

    def test_release_unknown_lease_returns_none(self):
        self.assertIsNone(self.reg.release("does-not-exist"))

    def test_reset_by_owner_isolation(self):
        self.reg.acquire(lease_id="a1", owner="owner-A", point="P1", rate_rps=10)
        self.reg.acquire(lease_id="b1", owner="owner-B", point="P2", rate_rps=10)
        cleared = self.reg.reset(owner="owner-A")
        self.assertEqual(cleared, ["P1"])
        self.assertEqual(self.reg.lease_count(), 1)
        self.assertIsNotNone(self.reg.effective("P2"))
        self.assertIsNone(self.reg.effective("P1"))
        self.reg.reset()
        self.assertEqual(self.reg.lease_count(), 0)

    def test_ttl_expiry_sweep_releases_without_controller(self):
        """控制进程掉线后: 租约 TTL 过期被 sweep 回收, 限制自动释放。"""
        reg = LeaseRegistry(clock=self._clock_now)
        reg.acquire(lease_id="t1", owner="dead-controller", point="P",
                    rate_rps=10, burst=2, ttl_ms=1000)
        self.assertIsNotNone(reg.effective("P"))
        # 时间快进 1.1s
        self.clock[0] += 1.1
        changed = reg.sweep()
        self.assertEqual(changed, ["P"])
        self.assertIsNone(reg.effective("P"))
        self.assertEqual(reg.lease_count(), 0)

    def test_heartbeat_extends_ttl(self):
        reg = LeaseRegistry(clock=self._clock_now)
        reg.acquire(lease_id="h1", owner="c", point="P", rate_rps=10, ttl_ms=1000)
        self.clock[0] += 0.8
        self.assertTrue(reg.heartbeat("h1"))
        self.clock[0] += 0.8  # 距创建 1.6s, 但距心跳仅 0.8s
        self.assertIsNotNone(reg.effective("P"))
        self.clock[0] += 0.3  # 距心跳 1.1s -> 过期
        self.assertIsNone(reg.effective("P"))

    def test_on_change_callback_fires_with_none_on_last_release(self):
        reg = LeaseRegistry(on_change=lambda p, e: self.changes.append((p, e)))
        reg.acquire(lease_id="x", owner="o", point="Q", rate_rps=5)
        reg.release("x")
        points = [p for p, _ in self.changes]
        self.assertIn("Q", points)
        self.assertEqual(self.changes[-1], ("Q", None))


if __name__ == "__main__":
    unittest.main()
