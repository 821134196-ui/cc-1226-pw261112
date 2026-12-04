"""通用小工具: 时间、JSON、路径、日志。"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RESULTS_DIR = REPO_ROOT / "results"


def now_ms() -> int:
    """墙钟毫秒(跨进程同一台机器, 用于事件关联)。"""
    return int(time.time() * 1000)


def mono_s() -> float:
    """单调时钟秒(进程内耗时测量)。"""
    return time.monotonic()


def scale_ms(value: float, scale: float, floor: int = 0) -> int:
    return max(floor, int(round(float(value) * scale)))


def dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False)


def write_json(path: Path | str, obj: Any) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(dumps(obj), encoding="utf-8")
    tmp.replace(path)
    return path


def read_json(path: Path | str) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_plan(path: Path | str | None) -> dict[str, Any]:
    if path is None:
        path = REPO_ROOT / "plans" / "drill-plan.json"
    return read_json(path)


def log(msg: str) -> None:
    """统一进度日志(带时间戳, 写 stdout)。"""
    ts = time.strftime("%H:%M:%S")
    print(f"[drill {ts}] {msg}", flush=True)


def env_pythonpath() -> str:
    parts = [str(REPO_ROOT)]
    existing = os.environ.get("PYTHONPATH", "")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


def is_loopback(host: str) -> bool:
    return host in ("127.0.0.1", "::1", "localhost", "0.0.0.0")
