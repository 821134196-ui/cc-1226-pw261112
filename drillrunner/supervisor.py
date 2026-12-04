"""ProcessSupervisor: 只管理演练器自带的本地测试角色进程。

安全边界:
  - 只会 spawn `drillrunner <role>` 这一个 Python 模块的内置角色
    (dep/shaper/relay/load/controller), 计划文件里没有任何可执行命令;
  - 所有角色强制监听 127.0.0.1;
  - 每个进程有独立日志与 ready 文件(含实际端口);
  - stop_all 按依赖逆序 SIGTERM->等待->SIGKILL, 并可做进程/端口残留检查。
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .httpapi import wait_health
from .util import REPO_ROOT, env_pythonpath, log


@dataclass
class RoleProcess:
    name: str
    role: str
    proc: subprocess.Popen
    ready_file: Path
    log_file: Path
    log_handle: Any
    port: Optional[int] = None
    url: Optional[str] = None

    def alive(self) -> bool:
        return self.proc.poll() is None


@dataclass
class Topology:
    supervisor: "ProcessSupervisor"
    run_dir: Path
    dep_url: str
    shaper_url: str
    load_url: str
    relay_url: str
    role_urls: dict[str, str] = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "run_dir": str(self.run_dir),
            "dep_url": self.dep_url,
            "shaper_url": self.shaper_url,
            "load_url": self.load_url,
            "relay_url": self.relay_url,
            "pids": {name: rp.proc.pid for name, rp in self.supervisor.roles.items()},
            "ports": {name: rp.port for name, rp in self.supervisor.roles.items()},
        }


class ProcessSupervisor:
    def __init__(self, run_dir: Path | str) -> None:
        self.run_dir = Path(run_dir)
        self.logs_dir = self.run_dir / "logs"
        self.ready_dir = self.run_dir / "ready"
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.ready_dir.mkdir(parents=True, exist_ok=True)
        self.roles: dict[str, RoleProcess] = {}
        self._extra: list[subprocess.Popen] = []
        self._extra_logs: list[Any] = []

    # ---------- 进程启动 ----------

    def spawn_role(
        self,
        name: str,
        role: str,
        role_args: list[str],
        *,
        health_path: str = "/health",
        ready_timeout: float = 25.0,
    ) -> RoleProcess:
        ready_file = self.ready_dir / f"{name}.json"
        if ready_file.exists():
            ready_file.unlink()
        log_file = self.logs_dir / f"{name}.log"
        log_handle = log_file.open("ab", buffering=0)
        cmd = [sys.executable, "-m", "drillrunner", role, *role_args,
               "--ready-file", str(ready_file)]
        env = os.environ.copy()
        env["PYTHONPATH"] = env_pythonpath()
        env["PYTHONUNBUFFERED"] = "1"
        proc = subprocess.Popen(
            cmd,
            cwd=str(REPO_ROOT),
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,  # 独立进程组, 便于整组清理
        )
        rp = RoleProcess(name=name, role=role, proc=proc, ready_file=ready_file,
                         log_file=log_file, log_handle=log_handle)
        self.roles[name] = rp
        port = self._wait_ready(ready_file, proc, ready_timeout)
        rp.port = port
        rp.url = f"http://127.0.0.1:{port}"
        wait_health(f"{rp.url}{health_path}", timeout=15.0)
        log(f"角色 {name}({role}) 就绪 pid={proc.pid} url={rp.url}")
        return rp

    def spawn_session(
        self,
        name: str,
        argv: list[str],
        *,
        log_name: Optional[str] = None,
    ) -> tuple[subprocess.Popen, Path, Any]:
        """启动一个演练控制会话(如 controller), 由调用方决定等待/杀死。"""
        log_file = self.logs_dir / f"{log_name or name}.log"
        log_handle = log_file.open("ab", buffering=0)
        cmd = [sys.executable, "-m", "drillrunner", *argv]
        env = os.environ.copy()
        env["PYTHONPATH"] = env_pythonpath()
        env["PYTHONUNBUFFERED"] = "1"
        proc = subprocess.Popen(
            cmd, cwd=str(REPO_ROOT), stdout=log_handle, stderr=subprocess.STDOUT,
            env=env, start_new_session=True,
        )
        self._extra.append(proc)
        self._extra_logs.append(log_handle)
        log(f"会话 {name} 已启动 pid={proc.pid} cmd={' '.join(argv[:3])}...")
        return proc, log_file, log_handle

    def _wait_ready(self, ready_file: Path, proc: subprocess.Popen, timeout: float) -> int:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"角色进程提前退出 code={proc.returncode}; 见日志 {ready_file.parent.parent / 'logs'}"
                )
            if ready_file.exists():
                try:
                    info = json.loads(ready_file.read_text(encoding="utf-8"))
                    return int(info["port"])
                except (json.JSONDecodeError, KeyError, ValueError):
                    pass
            time.sleep(0.05)
        raise TimeoutError(f"等待 ready 文件超时: {ready_file}")

    # ---------- 拓扑便捷装配 ----------

    def start_topology(self, plan: Any) -> Topology:
        dep = self.spawn_role(
            "dep", "dep",
            ["--host", plan.host, "--base-latency-ms", str(plan.dep_base_latency_ms)],
        )
        dep_url = dep.url or ""
        shaper_routes = [{"point": p.point, "path": p.path} for p in plan.points]
        shaper = self.spawn_role(
            "shaper", "shaper",
            ["--host", plan.host, "--upstream", dep_url,
             "--routes-json", json.dumps(shaper_routes, ensure_ascii=False),
             "--queue-timeout-ms", str(plan.shaper_queue_timeout_ms),
             "--slow-threshold-ms", str(plan.slow_threshold_ms)],
        )
        shaper_url = shaper.url or ""
        load = self.spawn_role(
            "load", "load",
            ["--host", plan.host, "--shaper-url", shaper_url,
             "--routes-json", json.dumps(plan.route_config_json(), ensure_ascii=False)],
        )
        load_url = load.url or ""
        relay = self.spawn_role(
            "relay", "relay",
            ["--host", plan.host, "--target", f"{load_url}"],
        )
        relay_url = relay.url or ""
        topo = Topology(
            supervisor=self, run_dir=self.run_dir,
            dep_url=dep_url, shaper_url=shaper_url, load_url=load_url, relay_url=relay_url,
            role_urls={"dep": dep_url, "shaper": shaper_url, "load": load_url, "relay": relay_url},
        )
        (self.run_dir / "topology.json").write_text(
            json.dumps(topo.as_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return topo

    # ---------- 清理与检查 ----------

    def stop_role(self, name: str, timeout: float = 6.0) -> None:
        rp = self.roles.get(name)
        if rp is None:
            return
        if rp.proc.poll() is None:
            try:
                os.killpg(os.getpgid(rp.proc.pid), signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                rp.proc.terminate()
            try:
                rp.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(rp.proc.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    rp.proc.kill()
                rp.proc.wait(timeout=3)
        try:
            rp.log_handle.close()
        except Exception:  # noqa: BLE001
            pass

    def stop_all(self, timeout: float = 6.0) -> None:
        # 依赖逆序: relay -> load -> shaper -> dep
        for name in ("relay", "load", "shaper", "dep"):
            self.stop_role(name, timeout=timeout)
        for proc, handle in zip(self._extra, self._extra_logs):
            if proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=3)
                except Exception:  # noqa: BLE001
                    proc.kill()
            try:
                handle.close()
            except Exception:  # noqa: BLE001
                pass
        log("所有本地测试进程已停止")

    def leftover_processes(self) -> list[dict]:
        """返回仍存活的受管角色(用于恢复完整性/进程卫生检查)。"""
        out = []
        for name, rp in self.roles.items():
            if rp.alive():
                out.append({"name": name, "pid": rp.proc.pid, "url": rp.url})
        return out

    def ports_listening(self) -> dict[str, bool]:
        result = {}
        for name, rp in self.roles.items():
            if rp.port is None:
                continue
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(0.3)
            try:
                sock.connect(("127.0.0.1", rp.port))
                result[name] = True
            except OSError:
                result[name] = False
            finally:
                sock.close()
        return result


def stop_manual_run(run_dir: Path | str) -> dict:
    """`drill down`: 依据 ready 文件中的 pid 停止 `drill up` 启动的角色。"""
    run_dir = Path(run_dir)
    ready_dir = run_dir / "ready"
    stopped: list[dict] = []
    if ready_dir.exists():
        for rf in sorted(ready_dir.glob("*.json")):
            try:
                info = json.loads(rf.read_text(encoding="utf-8"))
                pid = int(info["pid"])
            except Exception:  # noqa: BLE001
                continue
            try:
                os.kill(pid, signal.SIGTERM)
                stopped.append({"ready": rf.name, "pid": pid, "signal": "SIGTERM"})
            except ProcessLookupError:
                stopped.append({"ready": rf.name, "pid": pid, "signal": "already_gone"})
            except PermissionError:
                stopped.append({"ready": rf.name, "pid": pid, "signal": "permission_denied"})
    time.sleep(1.0)
    # 确认
    still = []
    for item in stopped:
        pid = item["pid"]
        try:
            os.kill(pid, 0)
            still.append(pid)
        except ProcessLookupError:
            pass
    for pid in still:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    return {"stopped": stopped, "still_alive_after_term": still}
