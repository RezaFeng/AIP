# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:17:57
# @Author  : yangyuexiong
# @File    : preflight.py

"""启动容器前校验生产密钥、S3 对象存储配置并确保目标存储桶就绪，不输出凭据。"""

import os
from pathlib import Path
import shutil
import sys
from urllib.parse import urlsplit
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from botocore.exceptions import BotoCoreError, ClientError  # noqa: E402
from cryptography.fernet import Fernet  # noqa: E402

from app.core.config import get_config  # noqa: E402
from app.services.artifacts.blob import ensure_s3_bucket  # noqa: E402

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


def _cleanup_stale_tmp_files(tmp_dir: Path | None = None) -> None:
    """启动预检时安全清理持久化 /tmp 卷中可能残留的 yp-* 临时文件。"""
    root = tmp_dir if tmp_dir is not None else Path(os.environ.get("TMPDIR") or "/tmp")
    if not root.is_dir():
        return
    for entry in root.glob("yp-*"):
        try:
            if entry.is_symlink() or entry.is_file():
                entry.unlink(missing_ok=True)
            elif entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
        except OSError:
            pass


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
    """
    拒绝不完整的部署配置，并自动检查/创建对象存储桶。
    检查项要求：
    - 运行环境：使用 production 或 staging，并关闭 DEBUG
    - JWT 密钥：长度至少 32 个字符，拒绝示例值
    - 供应商凭据加密密钥：符合 Fernet 密钥格式
    - 对象存储：配置有效的 S3 Bucket/Endpoint/凭据（拒绝 rustfsadmin 等弱密钥）并确保桶存在
    - 独立沙箱：当部署要求启用沙箱时，检查 SANDBOX_SERVICE_URL 配置与 OpenSandbox 服务健康状态
    """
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
    _cleanup_stale_tmp_files()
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
