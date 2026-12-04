"""TokenBucket 与 Pacer 的行为测试(真实短时间 + 可注入时钟)。"""
import time
import unittest

from drillrunner.tokens import Pacer, TokenBucket


class FakeClock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s


class TestTokenBucket(unittest.TestCase):
    def test_burst_allows_capacity_then_paces(self):
        clk = FakeClock()
        b = TokenBucket(rate_rps=10, burst=4, time_func=clk)
        # 初始桶满: 4 个令牌立即取到
        for _ in range(4):
            self.assertTrue(b.try_acquire())
        self.assertFalse(b.try_acquire())  # 桶空

    def test_refill_and_acquire_with_timeout(self):
        clk = FakeClock()
        b = TokenBucket(rate_rps=100, burst=1, time_func=clk)
        self.assertTrue(b.try_acquire())
        # 没有令牌; 真实 sleep 由 condition 等待驱动, 这里用短超时验证返回 False
        t0 = time.monotonic()
        ok = b.acquire(timeout=0.05)
        self.assertFalse(ok)
        self.assertLess(time.monotonic() - t0, 1.0)

    def test_real_rate_approximately_holds(self):
        b = TokenBucket(rate_rps=50, burst=5)
        deadline = time.monotonic() + 0.6
        got = 0
        while time.monotonic() < deadline:
            if b.acquire(timeout=0.2):
                got += 1
        # 0.6s 内: 初始 5 突发 + ~30 补充 ≈ 35; 宽松下界防止调度抖动误报
        self.assertGreaterEqual(got, 20)
        self.assertLessEqual(got, 45)

    def test_reconfigure_tightens_and_relaxes(self):
        b = TokenBucket(rate_rps=100, burst=100)
        b.reconfigure(rate_rps=1, burst=1)
        snap = b.snapshot()
        self.assertEqual(snap["rate_rps"], 1.0)
        self.assertEqual(snap["burst"], 1)
        self.assertLessEqual(snap["tokens"], 1.0)
        b.reconfigure(rate_rps=1000, burst=1000)
        self.assertEqual(b.snapshot()["burst"], 1000)


class TestPacer(unittest.TestCase):
    def test_pacer_spaces_calls(self):
        p = Pacer(rate_rps=100)  # 10ms 间隔
        t0 = time.monotonic()
        for _ in range(10):
            p.wait()
        elapsed = time.monotonic() - t0
        # 10 次等待至少约 9 个间隔 ≈ 90ms(允许调度余量)
        self.assertGreaterEqual(elapsed, 0.07)


if __name__ == "__main__":
    unittest.main()
