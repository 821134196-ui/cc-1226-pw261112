"""演练控制器使用的各本地角色 HTTP 客户端(全部只访问 loopback)。"""
from __future__ import annotations

import time
from typing import Any, Optional

from .httpapi import delete_json, get_json, post_json, request_json


class ShaperClient:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def health(self) -> dict:
        return get_json(f"{self.base}/health")

    def stats(self) -> dict:
        return get_json(f"{self.base}/stats")

    def state(self) -> dict:
        return get_json(f"{self.base}/control/state")

    def acquire(self, lease: dict) -> Optional[dict]:
        """获取租约, 返回调和后的有效策略 dict(无策略时为 None)。"""
        data = post_json(f"{self.base}/control/leases", lease)
        return data.get("effective") if isinstance(data, dict) else None

    def heartbeat(self, lease_id: str) -> bool:
        try:
            _, data = request_json("POST", f"{self.base}/control/leases/{lease_id}/heartbeat",
                                   payload={}, timeout=3.0, expect_status=(200,))
            return bool(data.get("ok"))
        except Exception:  # noqa: BLE001
            return False

    def release(self, lease_id: str) -> Optional[dict]:
        """撤回租约, 返回该点撤回后的有效策略 dict(点清空时为 None)。"""
        data = delete_json(f"{self.base}/control/leases/{lease_id}")
        return data.get("effective") if isinstance(data, dict) else None

    def reset(self, owner: Optional[str] = None) -> dict:
        return post_json(f"{self.base}/control/reset", {"owner": owner} if owner else {})

    def reset_stats(self) -> dict:
        return post_json(f"{self.base}/control/stats/reset", {})


class RelayClient:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def health(self) -> dict:
        return get_json(f"{self.base}/health")

    def set_delay(self, delay_ms: float) -> dict:
        return post_json(f"{self.base}/relay/config", {"delay_ms": delay_ms})

    def send_signal(self, payload: dict) -> dict:
        _, data = request_json("POST", f"{self.base}/signal", payload, timeout=5.0,
                               expect_status=(200, 202))
        return data

    def events(self) -> list[dict]:
        return get_json(f"{self.base}/relay/events")["events"]

    def clear_events(self) -> dict:
        return post_json(f"{self.base}/relay/events/clear", {})


class LoadClient:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def health(self) -> dict:
        return get_json(f"{self.base}/health")

    def metrics(self) -> dict:
        return get_json(f"{self.base}/metrics")

    def protect(self, payload: dict) -> dict:
        return post_json(f"{self.base}/control/protect", payload)

    def close_all(self) -> dict:
        return post_json(f"{self.base}/control/breaker/close-all", {})

    def reset_metrics(self) -> dict:
        return post_json(f"{self.base}/metrics/reset", {})


def wait_until(predicate, timeout: float, interval: float = 0.1, what: str = "condition") -> bool:
    """轮询直到 predicate() 为真或超时; 返回是否满足。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:  # noqa: BLE001 - 轮询期间角色可能暂时不可达
            pass
        time.sleep(interval)
    return False
