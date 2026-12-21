# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:17:57
# @Author  : yangyuexiong
# @File    : healthcheck.py

"""容器探针：区分 API/Worker 的 liveness、readiness 与 draining 状态，严格校验本实例身份心跳。"""

import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from typing import Literal
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _locate_worker_health_file(config) -> Path:
    """按实例隔离命名空间定位当前容器专属健康文件（显式 WORKER_HEALTH_FILE 优先，其次 WORKER_RUNTIME_DIR）。"""
    from app.core.settings import sanitize_worker_instance_id

    explicit = (config.WORKER_HEALTH_FILE or "").strip()
    if explicit:
        return Path(explicit)

    runtime_dir = (config.WORKER_RUNTIME_DIR or "").strip()
    if not runtime_dir:
        raise RuntimeError("未配置 WORKER_HEALTH_FILE 或 WORKER_RUNTIME_DIR")

    root = Path(runtime_dir)
    instance_id = (config.WORKER_INSTANCE_ID or "").strip()
    if instance_id:
        return root / f"instance-{sanitize_worker_instance_id(instance_id)}" / "health.json"

    # 容器内每个副本独立 tmpfs 下通常仅存在单个 instance-*/health.json；若存在多个则要求显式指定 WORKER_INSTANCE_ID
    matches = sorted(root.glob("instance-*/health.json"))
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise RuntimeError("当前实例运行目录尚未生成健康标识文件")
    hostname = (os.environ.get("HOSTNAME") or "").strip()
    if hostname:
        candidate = root / f"instance-{sanitize_worker_instance_id(hostname)}" / "health.json"
        if candidate.is_file():
            return candidate
    raise RuntimeError("检测到多个实例健康文件，请显式指定 WORKER_INSTANCE_ID 或 WORKER_HEALTH_FILE")


async def check_worker(*, mode: Literal["liveness", "readiness"] = "liveness") -> None:
    """核对本实例登记的 worker 心跳与就绪态：排空期间 liveness 通过、readiness 撤销。"""
    from app.core.config import get_config
    from app.db.session import AsyncSessionLocal, close_db
    from app.models.base import shanghai_now
    from app.models.run import RunWorkerHeartbeat
    from app.core.settings import read_worker_health_marker

    config = get_config()
    health_path = _locate_worker_health_file(config)
    marker = read_worker_health_marker(health_path)
    if marker is None:
        raise RuntimeError("无法读取当前 worker 健康标识")

    identifier = str(marker["worker_id"]).strip()
    expected_instance = (config.WORKER_INSTANCE_ID or "").strip()
    if expected_instance and identifier != expected_instance:
        raise RuntimeError("健康标识文件中的 worker_id 与本实例身份不匹配")

    marker_state = str(marker.get("state") or "ready")
    readiness_file = marker.get("readiness_file")

    if mode == "readiness":
        if marker_state != "ready":
            raise RuntimeError(f"当前 worker 处于非就绪状态：{marker_state}")
        if isinstance(readiness_file, str) and readiness_file:
            rpath = Path(readiness_file)
            rmarker = read_worker_health_marker(rpath)
            if rmarker is None or str(rmarker.get("worker_id") or "").strip() != identifier:
                raise RuntimeError("当前 worker 就绪标记已撤销")

    try:
        async with AsyncSessionLocal() as db:
            heartbeat = await db.get(RunWorkerHeartbeat, identifier)
            cutoff = shanghai_now(naive=True) - timedelta(seconds=config.WORKER_STALE_SECONDS)
            if heartbeat is None or heartbeat.stopped_at is not None or heartbeat.last_seen_at < cutoff:
                raise RuntimeError("当前 worker 心跳已失效")
            if mode == "readiness" and bool(heartbeat.draining):
                raise RuntimeError("当前 worker 正在优雅排空，停止认领新任务")
            # 优雅排空期间（heartbeat.draining=True）保持容器 liveness 通过，避免被容器编排提前 SIGKILL。
    finally:
        await close_db()


def main() -> None:
    """以退出码向 Docker 返回探针结果，不打印私有配置或上游异常。"""
    try:
        target = sys.argv[1] if len(sys.argv) > 1 else "api"
        mode: Literal["liveness", "readiness"] = "liveness"
        if "--mode" in sys.argv:
            idx = sys.argv.index("--mode")
            raw_mode = sys.argv[idx + 1] if idx + 1 < len(sys.argv) else "liveness"
            mode = "readiness" if raw_mode == "readiness" else "liveness"
        if target == "worker-ready":
            target, mode = "worker", "readiness"
        elif target == "api-ready":
            target, mode = "api", "readiness"

        if target == "worker":
            asyncio.run(asyncio.wait_for(check_worker(mode=mode), timeout=5))
        else:
            endpoint = "/health/ready" if mode == "readiness" else "/health/live"
            with urlopen(f"http://127.0.0.1:8000{endpoint}", timeout=3) as response:
                payload = json.load(response)
                if response.status != 200 or payload.get("status") != "ok":
                    raise RuntimeError("API 健康协议不匹配")
    except Exception:
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
