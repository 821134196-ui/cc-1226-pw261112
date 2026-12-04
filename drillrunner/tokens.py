"""令牌桶与发送节奏器 —— 限速数据面的核心原语(纯标准库、线程安全)。"""
from __future__ import annotations

import threading
import time
from typing import Callable


class TokenBucket:
    """带突发容量的令牌桶。

    - rate_rps: 持续放行速率(令牌/秒)
    - burst:    突发容量(桶上限)
    acquire(timeout): 阻塞等待一个令牌; 超时返回 False。
    reconfigure(): 运行中调整速率/突发, 保留已有令牌(并夹到新容量内),
                    这样撤回一个租约、策略从 30 调和回 80 时不会凭空放大突发。
    """

    def __init__(
        self,
        rate_rps: float,
        burst: int,
        time_func: Callable[[], float] = time.monotonic,
    ) -> None:
        self._time = time_func
        self._cond = threading.Condition()
        self.rate = float(rate_rps)
        self.capacity = float(max(1, int(burst)))
        self.tokens = self.capacity
        self._last = self._time()

    def _refill_locked(self, now: float) -> None:
        elapsed = now - self._last
        if elapsed > 0:
            if self.rate > 0:
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self._last = now

    def reconfigure(self, rate_rps: float, burst: int) -> None:
        with self._cond:
            now = self._time()
            self._refill_locked(now)
            self.rate = float(max(0.0, rate_rps))
            self.capacity = float(max(1, int(burst)))
            self.tokens = min(self.tokens, self.capacity)
            self._last = now
            self._cond.notify_all()

    def acquire(self, timeout: float | None = None) -> bool:
        """获取 1 个令牌。timeout=None 无限等待; 返回是否成功。

        令牌补充/速率计算使用可注入时钟(便于确定性测试); 超时截止使用
        真实单调时钟, 因为 Condition.wait 的超时也是真实时间。
        """
        real_deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        with self._cond:
            while True:
                now = self._time()
                self._refill_locked(now)
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return True
                if self.rate <= 0:
                    wait_s = 0.05
                else:
                    wait_s = (1.0 - self.tokens) / self.rate
                if real_deadline is not None:
                    remaining = real_deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    wait_s = min(wait_s, remaining)
                self._cond.wait(max(0.001, wait_s))

    def try_acquire(self) -> bool:
        return self.acquire(timeout=0.0)

    def snapshot(self) -> dict:
        with self._cond:
            now = self._time()
            self._refill_locked(now)
            return {
                "rate_rps": self.rate,
                "burst": int(self.capacity),
                "tokens": round(self.tokens, 3),
            }


class Pacer:
    """每线程发送节奏器: 按 rate_rps 均匀发起; 请求超时导致落后时不追发突发。"""

    def __init__(self, rate_rps: float, time_func: Callable[[], float] = time.monotonic) -> None:
        self.min_interval = 1.0 / rate_rps if rate_rps and rate_rps > 0 else 0.0
        self._time = time_func
        self._lock = threading.Lock()
        self._next_at = self._time()

    def wait(self) -> None:
        if self.min_interval <= 0:
            return
        with self._lock:
            now = self._time()
            target = self._next_at
            if now < target:
                time.sleep(target - now)
                now = self._time()
            self._next_at = max(target, now) + self.min_interval
