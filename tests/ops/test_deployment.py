# -*- coding: utf-8 -*-
"""验证纯后端 Docker Compose 布局、preflight/healthcheck 脚本与 12-Factor 配置加载。"""

import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from cryptography.fernet import Fernet
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import BaseConfig, resolve_env_files
from app.models.base import shanghai_now
from app.models.run import RunWorkerHeartbeat
from tests.support.paths import REPO_ROOT

ROOT = REPO_ROOT


def test_docker_directory_layout_and_pure_backend_assets() -> None:
    """确认所有容器编排与启动脚本收口在 docker/ 下，根目录无旧版编排或前端残留。"""
    assert not (ROOT / "Dockerfile").exists()
    assert not (ROOT / "Dockerfile.sandbox").exists()
    assert not (ROOT / "Dockerfile.code-sandbox").exists()
    assert not (ROOT / "docker-compose.yml").exists()
    assert not (ROOT / "docker-compose.local.yml").exists()
    assert not (ROOT / "docker-compose.production.yml").exists()
    assert not (ROOT / "docker-compose.sandbox.yml").exists()
    assert not (ROOT / "deploy").exists()
    assert not (ROOT / "web").exists()
    assert not (ROOT / "ypoint_cli").exists()
    assert not (ROOT / "Makefile").exists()
    assert not (ROOT / "local_run.py").exists()
    assert not (ROOT / "scripts").exists()
    assert not (ROOT / "postman").exists()
    for env_file in (".env.development", ".env.production", ".env.staging", ".env.test"):
        assert not (ROOT / env_file).exists(), f"不应提交旧环境文件: {env_file}"

    for rel in (
        "docker/Dockerfile",
        "docker/Dockerfile.code-sandbox",
        "docker/docker-compose.yml",
        "docker/docker-compose.local.yml",
        "docker/entrypoint.sh",
        "docker/redis-entrypoint.sh",
        "docker/healthcheck.py",
        "docker/preflight.py",
        "docker/opensandbox.toml.example",
        ".env.example",
        ".dockerignore",
    ):
        assert (ROOT / rel).is_file(), f"缺少纯后端部署资产: {rel}"


@pytest.mark.skipif(shutil.which("docker") is None, reason="需要 Docker Compose")
def test_docker_compose_profiles_and_local_overlay_parse_cleanly() -> None:
    """验证默认核心栈、sandbox/observability Profile 以及 local 热挂载覆盖均可独立解析。"""
    base = subprocess.run(
        ["docker", "compose", "-f", str(ROOT / "docker/docker-compose.yml"), "config", "--format", "json"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert base.returncode == 0, base.stderr
    base_cfg = json.loads(base.stdout)
    services = base_cfg["services"]
    assert set(services) == {"db", "redis", "migrate", "api", "worker"}
    assert "web" not in services
    assert "sandbox" not in services
    assert "phoenix" not in services
    for svc_name in ("api", "worker"):
        svc = services[svc_name]
        assert svc["read_only"] is True
        assert svc["cap_drop"] == ["ALL"]
        assert svc["environment"]["DB_BACKEND"] == "postgresql"
        assert svc["environment"]["REDIS_ENABLED"] == "true"

    full = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(ROOT / "docker/docker-compose.yml"),
            "--profile",
            "sandbox",
            "--profile",
            "observability",
            "config",
            "--format",
            "json",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert full.returncode == 0, full.stderr
    full_services = json.loads(full.stdout)["services"]
    assert {"sandbox", "phoenix"} <= set(full_services)
    assert any(v["target"] == "/var/run/docker.sock" for v in full_services["sandbox"]["volumes"])
    assert any(p["target"] == 6006 for p in full_services["phoenix"]["ports"])

    local = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(ROOT / "docker/docker-compose.yml"),
            "-f",
            str(ROOT / "docker/docker-compose.local.yml"),
            "config",
            "--format",
            "json",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert local.returncode == 0, local.stderr
    local_services = json.loads(local.stdout)["services"]
    for svc_name in ("migrate", "api", "worker"):
        ro_mounts = {v["target"] for v in local_services[svc_name]["volumes"] if v.get("read_only")}
        assert {"/app/app", "/app/migrations", "/app/sandbox", "/app/docker", "/app/alembic.ini"} <= ro_mounts


def test_preflight_validates_production_secrets_and_artifact_dir(tmp_path: Path) -> None:
    """验证 docker/preflight.py 校验生产环境标志、密钥强度、Fernet 密钥与可写持久化目录。"""
    artifact_dir = tmp_path / "artifacts"
    base_env = {
        **os.environ,
        "ENV": "production",
        "FAST_API_ENV": "production",
        "DEBUG": "False",
        "SECRET_KEY": "a" * 40,
        "CREDENTIAL_ENCRYPTION_KEY": Fernet.generate_key().decode(),
        "ARTIFACT_STORAGE_DIR": str(artifact_dir),
        "YPOINT_SANDBOX_REQUIRED": "0",
    }
    ok = subprocess.run(
        [sys.executable, str(ROOT / "docker/preflight.py")],
        cwd=ROOT,
        env=base_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert ok.returncode == 0, ok.stderr
    assert artifact_dir.is_dir()

    weak_secret = subprocess.run(
        [sys.executable, str(ROOT / "docker/preflight.py")],
        cwd=ROOT,
        env={**base_env, "SECRET_KEY": "change-me"},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert weak_secret.returncode != 0
    assert "SECRET_KEY" in weak_secret.stderr

    rel_dir = subprocess.run(
        [sys.executable, str(ROOT / "docker/preflight.py")],
        cwd=ROOT,
        env={**base_env, "ARTIFACT_STORAGE_DIR": "relative/path"},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert rel_dir.returncode != 0
    assert "绝对路径" in rel_dir.stderr


def test_worker_probe_rejects_own_stale_heartbeat_even_with_another_live_worker(tmp_path: Path) -> None:
    """健康探针必须匹配自身 UUID；其他活跃 worker 不能掩盖本进程心跳失联。"""
    database = tmp_path / "heartbeats.sqlite"
    marker = tmp_path / "worker-id"
    marker.write_text("this-worker", encoding="utf-8")

    async def prepare() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as connection:
            await connection.run_sync(RunWorkerHeartbeat.__table__.create)
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            db.add(RunWorkerHeartbeat(id="this-worker", started_at=now, last_seen_at=now - timedelta(seconds=90)))
            db.add(RunWorkerHeartbeat(id="other-worker", started_at=now, last_seen_at=now))
        await engine.dispose()

    asyncio.run(prepare())
    environment = os.environ.copy()
    environment.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
            "WORKER_HEALTH_FILE": str(marker),
        },
    )
    command = [sys.executable, str(ROOT / "docker/healthcheck.py"), "worker"]
    stale = subprocess.run(command, env=environment, capture_output=True, timeout=15)
    assert stale.returncode == 1
    marker.write_text("other-worker", encoding="utf-8")
    live = subprocess.run(command, env=environment, capture_output=True, timeout=15)
    assert live.returncode == 0


def test_12_factor_env_loading_defaults_and_zero_mysql(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """验证 12-Factor 配置解析：无 .env.* 也可仅靠环境变量与默认值启动，默认 PostgreSQL 且无 MySQL 字段。"""
    monkeypatch.delenv("ENV_FILE", raising=False)
    missing = tmp_path / "nonexistent.env"
    monkeypatch.setenv("ENV_FILE", str(missing))
    with pytest.raises(FileNotFoundError):
        resolve_env_files()

    custom_env = tmp_path / "custom.env"
    custom_env.write_text("APP_NAME=custom-ypoint\nDB_BACKEND=postgresql\n", encoding="utf-8")
    monkeypatch.setenv("ENV_FILE", str(custom_env))
    assert resolve_env_files() == [custom_env.resolve()]

    cfg = BaseConfig(_env_file=())
    assert cfg.APP_NAME == "y-point"
    assert cfg.DB_BACKEND == "postgresql"
    assert cfg.AGENT_DEFAULT_MAX_OUTPUT_TOKENS is None
    assert cfg.CODE_SANDBOX_TIMEOUT_SECONDS == 300
    assert not hasattr(cfg, "mysql_url")
    assert not hasattr(cfg, "mysql_async_url")
    assert not hasattr(cfg, "SCRIPT_SANDBOX_IMAGE")
