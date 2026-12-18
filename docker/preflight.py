# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:17:57
# @Author  : yangyuexiong
# @File    : preflight.py

"""启动容器前校验生产密钥、S3 对象存储、数据库角色最小权限，并仅清理本实例命名空间临时文件。"""

import asyncio
import os
from pathlib import Path
import shutil
import sys
from typing import Literal
from urllib.parse import urlsplit
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from botocore.exceptions import BotoCoreError, ClientError  # noqa: E402
from cryptography.fernet import Fernet  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

from app.core.config import get_config  # noqa: E402
from app.db.session import PgRoleProbeResult, probe_pg_service_role  # noqa: E402
from app.services.artifacts.blob import ensure_s3_bucket  # noqa: E402
from app.services.worker.runtime import sanitize_worker_instance_id  # noqa: E402

_WEAK_S3_CREDENTIALS = frozenset({"rustfsadmin", "minioadmin", "change-me", "changeme", "admin", "password"})


def _is_weak_s3_credential(value: str) -> bool:
    lowered = value.strip().lower()
    return lowered in _WEAK_S3_CREDENTIALS or lowered.startswith("change-me")


def _normalize_cors_origins(raw_origins) -> list[str]:
    if raw_origins is None:
        return []
    if isinstance(raw_origins, str):
        return [part.strip() for part in raw_origins.split(",") if part.strip()]
    origins: list[str] = []
    for item in raw_origins:
        if isinstance(item, str):
            for part in item.split(","):
                cleaned = part.strip()
                if cleaned:
                    origins.append(cleaned)
    return origins


def _cleanup_stale_tmp_files(
    tmp_dir: Path | None = None,
    *,
    runtime_dir: Path | None = None,
    instance_id: str | None = None,
) -> list[Path]:
    """仅清理当前实例拥有的命名空间内残留临时文件，绝不跨副本清理共享目录中的其他实例文件。"""
    removed: list[Path] = []
    resolved_runtime = runtime_dir
    if resolved_runtime is None:
        raw_rt = (os.environ.get("WORKER_RUNTIME_DIR") or "").strip()
        if raw_rt:
            resolved_runtime = Path(raw_rt)

    resolved_instance = (instance_id or os.environ.get("WORKER_INSTANCE_ID") or "").strip()
    if resolved_runtime is not None:
        # 多副本保护：仅当明确绑定本实例身份时才清理 instance-<id>/tmp，绝不清扫整个共享 runtime_dir
        if not resolved_instance:
            return removed
        safe_id = sanitize_worker_instance_id(resolved_instance)
        own_tmp = resolved_runtime / f"instance-{safe_id}" / "tmp"
        if own_tmp.is_dir():
            for entry in own_tmp.iterdir():
                try:
                    if entry.is_symlink() or entry.is_file():
                        entry.unlink(missing_ok=True)
                        removed.append(entry)
                    elif entry.is_dir():
                        shutil.rmtree(entry, ignore_errors=True)
                        removed.append(entry)
                except OSError:
                    pass
        return removed

    root = tmp_dir if tmp_dir is not None else Path(os.environ.get("TMPDIR") or "/tmp")
    if not root.is_dir():
        return removed
    pattern = f"yp-{sanitize_worker_instance_id(resolved_instance)}-*" if resolved_instance else "yp-*"
    for entry in root.glob(pattern):
        try:
            if entry.is_symlink() or entry.is_file():
                entry.unlink(missing_ok=True)
                removed.append(entry)
            elif entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
                removed.append(entry)
        except OSError:
            pass
    return removed


async def verify_database_role(
    database_url: str,
    *,
    service_role: Literal["migrate", "api", "worker"],
) -> PgRoleProbeResult:
    """复用 PostgreSQL 三角色最小权限探针，校验 migrate / api / worker 实际数据库身份。"""
    engine = create_async_engine(database_url, pool_pre_ping=True)
    try:
        async with engine.connect() as conn:
            return await probe_pg_service_role(conn, service_role=service_role)
    finally:
        await engine.dispose()


def _validate_s3_storage(config) -> None:
    bucket = (config.ARTIFACT_S3_BUCKET or "").strip()
    if not bucket:
        raise SystemExit("部署必须配置 ARTIFACT_S3_BUCKET")

    endpoint_url = (config.ARTIFACT_S3_ENDPOINT_URL or "").strip()
    if not endpoint_url:
        raise SystemExit("部署必须配置 ARTIFACT_S3_ENDPOINT_URL")
    parsed = urlsplit(endpoint_url)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        raise SystemExit(f"对象存储端点地址非法（仅允许 http/https）：{endpoint_url}")

    access_key = (config.ARTIFACT_S3_ACCESS_KEY_ID or "").strip()
    secret_key = (config.ARTIFACT_S3_SECRET_ACCESS_KEY or "").strip()
    if not access_key or not secret_key:
        raise SystemExit("部署必须配置 ARTIFACT_S3_ACCESS_KEY_ID 与 ARTIFACT_S3_SECRET_ACCESS_KEY")
    if _is_weak_s3_credential(access_key) or _is_weak_s3_credential(secret_key):
        raise SystemExit("生产/预发布环境禁止使用默认或弱 S3 凭据（如 rustfsadmin），请更换独立密钥")

    try:
        ensure_s3_bucket(
            config.to_artifact_settings(),
            cors_origins=_normalize_cors_origins(config.ALLOW_ORIGINS),
        )
    except (ClientError, BotoCoreError, ValueError, OSError) as exc:
        raise SystemExit(f"对象存储桶检查或自动创建失败：{bucket} ({type(exc).__name__})") from None


def main() -> None:
    """拒绝不完整的部署配置，校验对象存储桶与可选数据库角色权限，并仅清理本实例临时命名空间。"""
    config = get_config()
    if config.DEBUG or config.ENV_NAME not in {"production", "staging"}:
        raise SystemExit("部署容器要求 DEBUG=False，ENV 为 production 或 staging")
    if len(config.SECRET_KEY) < 32 or config.SECRET_KEY in {"change-me", "your-secret-key"}:
        raise SystemExit("部署必须配置独立的至少 32 字符 SECRET_KEY")
    try:
        Fernet(config.CREDENTIAL_ENCRYPTION_KEY.encode())
    except (ValueError, TypeError):
        raise SystemExit("部署必须配置有效的 CREDENTIAL_ENCRYPTION_KEY") from None
    _validate_s3_storage(config)

    runtime_dir = Path(config.WORKER_RUNTIME_DIR) if config.WORKER_RUNTIME_DIR.strip() else None
    instance_id = config.WORKER_INSTANCE_ID.strip() or (os.environ.get("HOSTNAME") or "").strip() or None
    _cleanup_stale_tmp_files(runtime_dir=runtime_dir, instance_id=instance_id)

    service_role = (os.getenv("YPOINT_SERVICE_ROLE") or "").strip().lower()
    if service_role in {"migrate", "api", "worker"} and config.database_url.startswith("postgresql"):
        try:
            probe = asyncio.run(
                asyncio.wait_for(
                    verify_database_role(config.database_url, service_role=service_role),  # type: ignore[arg-type]
                    timeout=10,
                )
            )
        except Exception as exc:
            raise SystemExit(f"数据库角色权限探针执行失败：{type(exc).__name__}") from None
        if not probe.ok:
            raise SystemExit("数据库角色权限不符合安全边界：" + "；".join(probe.violations))

    if os.getenv("YPOINT_SANDBOX_REQUIRED") == "1":
        service_url = (config.SANDBOX_SERVICE_URL or "").strip()
        if not service_url:
            raise SystemExit("独立沙箱服务未配置：请设置 SANDBOX_SERVICE_URL")
        parsed = urlsplit(service_url)
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
            raise SystemExit(f"独立沙箱服务地址非法（仅允许 http/https）：{service_url}")
        health_url = f"{service_url.rstrip('/')}/health"
        try:
            with urllib.request.urlopen(health_url, timeout=10) as resp:
                if resp.status != 200:
                    raise SystemExit(f"独立沙箱服务健康检查失败：{health_url} HTTP {resp.status}")
        except Exception as exc:
            raise SystemExit(f"独立沙箱服务不可达：{health_url} ({type(exc).__name__})") from None


if __name__ == "__main__":
    main()
