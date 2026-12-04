"""租约注册表: 多个故障步骤/情景共享同一限速点时的引用计数与策略调和。

关键不变量(本演练器的核心正确性):
  1. 每个注入动作获得一个带唯一 lease_id 的租约, 归属某个 scenario/owner。
  2. 一个限速点的**有效策略**由该点上所有**未过期**租约调和得到:
       rate  = min(各租约 rate)      —— 最严限速生效
       burst = min(各租约 burst)
       delay = max(各租约 delay_ms)  —— 最大附加延迟生效
     即 "最严组合" 语义: 后来的更严格限制会收紧; 撤回其中一个租约后,
     有效策略按剩余租约重新调和(可能放宽), 但只要还有租约, 该点就
     **绝不被清空**。
  3. 撤回最后一个租约时, 该点有效策略才变为 None, 数据面恢复直通。
  4. 租约可带 TTL 与心跳: 控制进程(SIGKILL 掉线)后心跳停止,
     过期租约被 sweep 回收, 限制自动释放 —— 不依赖控制进程存活。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Optional


@dataclass(frozen=True)
class EffectivePolicy:
    """一个限速点当前对数据面生效的策略(调和结果)。"""

    point: str
    rate_rps: float
    burst: int
    delay_ms: float
    lease_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict:
        return {
            "point": self.point,
            "rate_rps": self.rate_rps,
            "burst": self.burst,
            "delay_ms": self.delay_ms,
            "lease_ids": list(self.lease_ids),
        }


@dataclass
class Lease:
    lease_id: str
    owner: str
    step_id: str
    point: str
    rate_rps: float
    burst: int
    delay_ms: float
    created_epoch_ms: int
    ttl_ms: Optional[int] = None
    expires_epoch_ms: Optional[int] = None

    def is_expired(self, now_ms: int) -> bool:
        return self.expires_epoch_ms is not None and self.expires_epoch_ms <= now_ms

    def to_dict(self) -> dict:
        return {
            "lease_id": self.lease_id,
            "owner": self.owner,
            "step_id": self.step_id,
            "point": self.point,
            "rate_rps": self.rate_rps,
            "burst": self.burst,
            "delay_ms": self.delay_ms,
            "created_epoch_ms": self.created_epoch_ms,
            "ttl_ms": self.ttl_ms,
            "expires_epoch_ms": self.expires_epoch_ms,
        }


ChangeCallback = Callable[[str, Optional[EffectivePolicy]], None]


class LeaseRegistry:
    """线程安全的租约注册表。on_change(point, effective|None) 在策略变化时回调。"""

    def __init__(
        self,
        clock: Callable[[], float] = time.time,
        on_change: Optional[ChangeCallback] = None,
    ) -> None:
        self._lock = threading.RLock()
        self._leases: dict[str, Lease] = {}
        self._clock = clock
        self._on_change = on_change

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)

    # ---------- 租约生命周期 ----------

    def acquire(
        self,
        *,
        lease_id: str,
        owner: str,
        step_id: str = "",
        point: str,
        rate_rps: float,
        burst: int = 10,
        delay_ms: float = 0.0,
        ttl_ms: Optional[int] = None,
    ) -> EffectivePolicy:
        with self._lock:
            self._sweep_locked()
            now = self._now_ms()
            expires = now + int(ttl_ms) if ttl_ms else None
            lease = Lease(
                lease_id=lease_id,
                owner=owner,
                step_id=step_id,
                point=point,
                rate_rps=float(rate_rps),
                burst=max(1, int(burst)),
                delay_ms=float(delay_ms),
                created_epoch_ms=now,
                ttl_ms=int(ttl_ms) if ttl_ms else None,
                expires_epoch_ms=expires,
            )
            self._leases[lease_id] = lease
            eff = self._reconcile_locked(point)
            self._emit(point, eff)
            return eff  # type: ignore[return-value]

    def heartbeat(self, lease_id: str) -> bool:
        """续租: 按租约自带 ttl_ms 顺延过期时间。租约不存在/无 TTL 返回 False。"""
        with self._lock:
            lease = self._leases.get(lease_id)
            if lease is None or lease.ttl_ms is None:
                return False
            lease.expires_epoch_ms = self._now_ms() + lease.ttl_ms
            return True

    def release(self, lease_id: str) -> Optional[EffectivePolicy]:
        """撤回单个租约。返回该点撤回后的有效策略(None 表示该点已无限制)。"""
        with self._lock:
            lease = self._leases.pop(lease_id, None)
            if lease is None:
                return None
            eff = self._reconcile_locked(lease.point)
            self._emit(lease.point, eff)
            return eff

    def release_owner(self, owner: str) -> list[str]:
        """撤回某个情景/控制会话持有的全部租约, 返回受影响点列表。"""
        with self._lock:
            ids = [lid for lid, l in self._leases.items() if l.owner == owner]
            return self.release_many(ids)

    def release_many(self, lease_ids: list[str]) -> list[str]:
        with self._lock:
            points: set[str] = set()
            for lid in lease_ids:
                lease = self._leases.pop(lid, None)
                if lease is not None:
                    points.add(lease.point)
            changed: list[str] = []
            for point in sorted(points):
                eff = self._reconcile_locked(point)
                self._emit(point, eff)
                changed.append(point)
            return changed

    def reset(self, owner: Optional[str] = None) -> list[str]:
        """清空全部(或指定 owner 的)租约。演练结束/紧急恢复使用。"""
        with self._lock:
            if owner is None:
                points = sorted({l.point for l in self._leases.values()})
                self._leases.clear()
            else:
                doomed = [lid for lid, l in self._leases.items() if l.owner == owner]
                points = sorted({self._leases[lid].point for lid in doomed})
                for lid in doomed:
                    del self._leases[lid]
            for point in points:
                self._emit(point, None)
            return points

    def sweep(self) -> list[str]:
        """回收过期租约并调和受影响点。返回策略发生变化的点。"""
        with self._lock:
            return self._sweep_locked()

    # ---------- 查询 ----------

    def effective(self, point: str) -> Optional[EffectivePolicy]:
        with self._lock:
            self._sweep_locked()
            return self._reconcile_locked(point)

    def get_lease(self, lease_id: str) -> Optional[Lease]:
        with self._lock:
            return self._leases.get(lease_id)

    def lease_count(self) -> int:
        with self._lock:
            self._sweep_locked()
            return len(self._leases)

    def state(self) -> dict:
        with self._lock:
            self._sweep_locked()
            points: dict[str, dict] = {}
            for point in sorted({l.point for l in self._leases.values()}):
                leases = [
                    l.to_dict()
                    for l in sorted(
                        (l for l in self._leases.values() if l.point == point),
                        key=lambda x: (x.created_epoch_ms, x.lease_id),
                    )
                ]
                eff = self._reconcile_locked(point)
                points[point] = {
                    "effective": eff.to_dict() if eff is not None else None,
                    "lease_count": len(leases),
                    "leases": leases,
                }
            return {
                "now_epoch_ms": self._now_ms(),
                "lease_count": len(self._leases),
                "point_count": len(points),
                "points": points,
            }

    # ---------- 内部 ----------

    def _active_locked(self, point: str) -> list[Lease]:
        now = self._now_ms()
        return [
            l
            for l in self._leases.values()
            if l.point == point and not l.is_expired(now)
        ]

    def _reconcile_locked(self, point: str) -> Optional[EffectivePolicy]:
        leases = self._active_locked(point)
        if not leases:
            return None
        return EffectivePolicy(
            point=point,
            rate_rps=min(l.rate_rps for l in leases),
            burst=min(l.burst for l in leases),
            delay_ms=max(l.delay_ms for l in leases),
            lease_ids=tuple(sorted(l.lease_id for l in leases)),
        )

    def _sweep_locked(self) -> list[str]:
        now = self._now_ms()
        expired = [lid for lid, l in self._leases.items() if l.is_expired(now)]
        if not expired:
            return []
        points = sorted({self._leases[lid].point for lid in expired})
        for lid in expired:
            del self._leases[lid]
        for point in points:
            self._emit(point, self._reconcile_locked(point))
        return points

    def _emit(self, point: str, eff: Optional[EffectivePolicy]) -> None:
        if self._on_change is not None:
            self._on_change(point, eff)
