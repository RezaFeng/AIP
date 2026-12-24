# -*- coding: utf-8 -*-
"""验证统一前后端 Docker Compose 布局、preflight/healthcheck 脚本与 12-Factor 配置加载。"""

import asyncio
from datetime import timedelta
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from botocore.exceptions import ClientError
from cryptography.fernet import Fernet
import pytest
from sqlalchemy.engine import make_url

from app import ops as app_ops
from app.core.config import BaseConfig, get_config, resolve_env_files
from app.models.base import shanghai_now
from app.models.run import RunWorkerHeartbeat
from tests.support.paths import REPO_ROOT
from tests.support.postgres import isolated_postgres_db
from tests.support.s3 import InMemoryS3Client

ROOT = REPO_ROOT


def test_docker_directory_layout_and_monorepo_assets() -> None:
    """确认容器编排与启动脚本收口在 docker/ 下，根目录包含统一前端 web/ 且无旧版编排残留。"""
    assert not (ROOT / "Dockerfile").exists()
    assert not (ROOT / "Dockerfile.sandbox").exists()
    assert not (ROOT / "Dockerfile.code-sandbox").exists()
    assert not (ROOT / "docker-compose.yml").exists()
    assert not (ROOT / "docker-compose.local.yml").exists()
    assert not (ROOT / "docker-compose.production.yml").exists()
    assert not (ROOT / "docker-compose.sandbox.yml").exists()
    assert not (ROOT / "deploy").exists()
    assert (ROOT / "web" / "package.json").is_file()
    assert not (ROOT / "loom_cli").exists()
    assert not (ROOT / "Makefile").exists()
    assert not (ROOT / "local_run.py").exists()
    assert not (ROOT / "scripts").exists()
    assert not (ROOT / "postman").exists()
    for env_file in (".env.development", ".env.production", ".env.staging", ".env.test"):
        assert not (ROOT / env_file).exists(), f"不应提交旧环境文件: {env_file}"

    for rel in (
        "docker/Dockerfile",
        "docker/Dockerfile.code-sandbox",
        "docker/Dockerfile.web",
        "docker/Dockerfile.web.dockerignore",
        "docker/nginx.web.conf",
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
        assert (ROOT / rel).is_file(), f"缺少部署资产: {rel}"


@pytest.mark.skipif(shutil.which("docker") is None, reason="需要 Docker Compose")
def test_docker_compose_profiles_and_local_overlay_parse_cleanly() -> None:
    """验证默认核心栈（含必选 Phoenix）、sandbox Profile 以及 local 热挂载覆盖均可独立解析。"""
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
    assert set(services) == {"db", "redis", "rustfs", "phoenix", "migrate", "api", "worker", "web"}
    assert "sandbox" not in services
    assert any(p["target"] == 6006 for p in services["phoenix"]["ports"])
    web_svc = services["web"]
    assert web_svc["read_only"] is True
    assert web_svc["cap_drop"] == ["ALL"]
    assert any(p["target"] == 8080 for p in web_svc["ports"])
    rustfs = services["rustfs"]
    assert any(p["target"] == 9000 for p in rustfs["ports"])
    assert any(p["target"] == 9001 for p in rustfs["ports"])
    assert any(v["target"] == "/data" for v in rustfs["volumes"])
    assert "rustfs-data" in base_cfg["volumes"]
    assert "artifacts-data" not in base_cfg["volumes"]
    for svc_name in ("api", "worker"):
        svc = services[svc_name]
        assert svc["read_only"] is True
        assert svc["cap_drop"] == ["ALL"]
        assert "DB_BACKEND" not in svc["environment"]
        assert "REDIS_ENABLED" not in svc["environment"]
        assert svc["environment"]["ARTIFACT_S3_ENDPOINT_URL"] == "http://rustfs:9000"
        assert "ARTIFACT_STORAGE_DIR" not in svc["environment"]
        assert "rustfs" in svc["depends_on"]

    full = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(ROOT / "docker/docker-compose.yml"),
            "--profile",
            "sandbox",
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
    web_local = local_services["web"]
    web_ro_mounts = {v["target"] for v in web_local["volumes"] if v.get("read_only")}
    assert {"/web/src", "/web/public", "/web/index.html", "/web/vite.config.ts"} <= web_ro_mounts
    assert web_local["environment"]["API_PROXY_TARGET"] == "http://api:8000"
    assert web_local["environment"]["S3_PROXY_TARGET"] == "http://rustfs:9000"


def test_preflight_validates_production_secrets_and_s3_storage(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证 docker/preflight.py 校验生产环境密钥与 S3 配置，拒绝默认 rustfsadmin 并自动建桶。"""
    preflight = importlib.import_module("docker.preflight")
    cfg = get_config()
    fernet_key = Fernet.generate_key().decode()

    # 1. 合法生产配置自动通过并调用 ensure_s3_bucket 创建缺失的桶
    monkeypatch.setattr(cfg, "ENV", "production")
    monkeypatch.setattr(cfg, "DEBUG", False)
    monkeypatch.setattr(cfg, "SECRET_KEY", "s" * 40)
    monkeypatch.setattr(cfg, "CREDENTIAL_ENCRYPTION_KEY", fernet_key)
    monkeypatch.setattr(cfg, "ARTIFACT_S3_BUCKET", "prod-artifacts")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ENDPOINT_URL", "http://rustfs:9000")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_REGION", "us-east-1")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ACCESS_KEY_ID", "prod-access-key-01")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_SECRET_ACCESS_KEY", "prod-secret-key-99")
    monkeypatch.setenv("LOOM_SANDBOX_REQUIRED", "0")

    assert "prod-artifacts" not in fake_s3.buckets
    preflight.main()
    assert "prod-artifacts" in fake_s3.buckets

    # 2. 缺失 Bucket / 非法 Endpoint / 缺失密钥 / 弱凭据均被明确拒绝
    with monkeypatch.context() as mp:
        mp.setattr(cfg, "ARTIFACT_S3_BUCKET", "")
        with pytest.raises(SystemExit, match="ARTIFACT_S3_BUCKET"):
            preflight.main()

    with monkeypatch.context() as mp:
        mp.setattr(cfg, "ARTIFACT_S3_ENDPOINT_URL", "ftp://rustfs:9000")
        with pytest.raises(SystemExit, match="http/https"):
            preflight.main()

    with monkeypatch.context() as mp:
        mp.setattr(cfg, "ARTIFACT_S3_SECRET_ACCESS_KEY", "")
        with pytest.raises(SystemExit, match="ARTIFACT_S3_SECRET_ACCESS_KEY"):
            preflight.main()

    for weak in ("rustfsadmin", "minioadmin", "change-me-s3"):
        with monkeypatch.context() as mp:
            mp.setattr(cfg, "ARTIFACT_S3_ACCESS_KEY_ID", weak)
            with pytest.raises(SystemExit, match="rustfsadmin"):
                preflight.main()

    with monkeypatch.context() as mp:
        mp.setattr(
            fake_s3,
            "head_bucket",
            lambda **_kw: (_ for _ in ()).throw(
                ClientError({"Error": {"Code": "403", "Message": "Forbidden"}, "ResponseMetadata": {"HTTPStatusCode": 403}}, "HeadBucket")
            ),
        )
        with pytest.raises(SystemExit, match="自动创建失败"):
            preflight.main()

    # 3. 独立子进程 CLI 校验：弱 SECRET_KEY 与默认 rustfsadmin 凭据立即非零退出
    base_env = {
        **os.environ,
        "ENV": "production",
        "FAST_API_ENV": "production",
        "DEBUG": "False",
        "SECRET_KEY": "a" * 40,
        "CREDENTIAL_ENCRYPTION_KEY": fernet_key,
        "ARTIFACT_S3_BUCKET": "prod-artifacts",
        "ARTIFACT_S3_ENDPOINT_URL": "http://rustfs:9000",
        "ARTIFACT_S3_ACCESS_KEY_ID": "prod-access-key-01",
        "ARTIFACT_S3_SECRET_ACCESS_KEY": "prod-secret-key-99",
        "LOOM_SANDBOX_REQUIRED": "0",
    }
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

    default_s3_cred = subprocess.run(
        [sys.executable, str(ROOT / "docker/preflight.py")],
        cwd=ROOT,
        env={**base_env, "ARTIFACT_S3_ACCESS_KEY_ID": "rustfsadmin", "ARTIFACT_S3_SECRET_ACCESS_KEY": "rustfsadmin"},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert default_s3_cred.returncode != 0
    assert "rustfsadmin" in default_s3_cred.stderr


def test_ops_cli_exposes_expected_subcommands(capsys: pytest.CaptureFixture[str]) -> None:
    """验证 app/ops.py 暴露 create-admin 与 sync-platform-skills 子命令，已彻底移除本地到 S3 迁移命令。"""
    assert not hasattr(app_ops, "migrate_local_artifacts_to_s3")
    with pytest.raises(SystemExit) as help_exc:
        app_ops.main(["--help"])
    assert help_exc.value.code == 0
    help_text = capsys.readouterr().out
    assert "create-admin" in help_text
    assert "sync-platform-skills" in help_text
    assert "migrate-s3" not in help_text

    with pytest.raises(SystemExit) as bad_cmd:
        app_ops.main(["migrate-s3"])
    assert bad_cmd.value.code == 2


def test_worker_probe_rejects_own_stale_heartbeat_even_with_another_live_worker(tmp_path: Path) -> None:
    """健康探针必须匹配自身 UUID；其他活跃 worker 不能掩盖本进程心跳失联（真实 PG16 单轨验证）。"""
    marker = tmp_path / "worker-id"
    marker.write_text("this-worker", encoding="utf-8")

    async def exercise() -> None:
        async with isolated_postgres_db("worker_probe") as (engine, sessions, _db_name):
            async with sessions.begin() as db:
                now = shanghai_now(naive=True)
                db.add(RunWorkerHeartbeat(id="this-worker", started_at=now, last_seen_at=now - timedelta(seconds=90)))
                db.add(RunWorkerHeartbeat(id="other-worker", started_at=now, last_seen_at=now))
            pg_url = make_url(engine.url.render_as_string(hide_password=False))
            environment = os.environ.copy()
            environment.update(
                {
                    "POSTGRESQL_HOSTNAME": pg_url.host or "127.0.0.1",
                    "POSTGRESQL_PORT": str(pg_url.port or 5432),
                    "POSTGRESQL_USERNAME": pg_url.username or "postgres",
                    "POSTGRESQL_PASSWORD": pg_url.password or "",
                    "POSTGRESQL_DATABASE": pg_url.database or "postgres",
                    "WORKER_HEALTH_FILE": str(marker),
                },
            )
            command = [sys.executable, str(ROOT / "docker/healthcheck.py"), "worker"]
            stale = await asyncio.to_thread(subprocess.run, command, env=environment, capture_output=True, timeout=15)
            assert stale.returncode == 1
            marker.write_text("other-worker", encoding="utf-8")
            live = await asyncio.to_thread(subprocess.run, command, env=environment, capture_output=True, timeout=15)
            assert live.returncode == 0

    asyncio.run(exercise())


def test_12_factor_env_loading_defaults_and_zero_mysql(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """验证 12-Factor 配置解析：无 .env.* 也可仅靠环境变量与默认值启动，纯 PostgreSQL/Redis 单轨且无 MySQL 字段。"""
    monkeypatch.delenv("ENV_FILE", raising=False)
    missing = tmp_path / "nonexistent.env"
    monkeypatch.setenv("ENV_FILE", str(missing))
    with pytest.raises(FileNotFoundError):
        resolve_env_files()

    custom_env = tmp_path / "custom.env"
    custom_env.write_text("APP_NAME=custom-loom\n", encoding="utf-8")
    monkeypatch.setenv("ENV_FILE", str(custom_env))
    assert resolve_env_files() == [custom_env.resolve()]

    cfg = BaseConfig(_env_file=())
    assert cfg.APP_NAME == "loom"
    assert cfg.database_url.startswith("postgresql+asyncpg://")
    assert not hasattr(cfg, "DB_BACKEND")
    assert not hasattr(cfg, "SQLITE_DATABASE")
    assert not hasattr(cfg, "REDIS_ENABLED")
    assert not hasattr(cfg, "WORKER_SNAPSHOT_ARCHIVE_TO_S3")
    assert cfg.ARTIFACT_S3_BUCKET == "loom"
    assert cfg.ARTIFACT_S3_ENDPOINT_URL == "http://127.0.0.1:9000"
    assert cfg.AGENT_DEFAULT_MAX_OUTPUT_TOKENS is None
    assert cfg.CODE_SANDBOX_TIMEOUT_SECONDS == 300
    assert not hasattr(cfg, "ARTIFACT_STORAGE_DIR")
    assert not hasattr(cfg, "ARTIFACT_STORAGE_BACKEND")
    assert not hasattr(cfg, "mysql_url")
    assert not hasattr(cfg, "mysql_async_url")
    assert not hasattr(cfg, "SCRIPT_SANDBOX_IMAGE")
