# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:17:57
# @Author  : yangyuexiong
# @File    : preflight.py

"""启动容器前校验生产密钥及必要的私有目录，不输出凭据。"""

import os
import sys
from urllib.parse import urlsplit
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cryptography.fernet import Fernet  # noqa: E402

from app.core.config import get_config  # noqa: E402


def main() -> None:
    """
    拒绝不完整的部署配置，并准备运行用户拥有的目录。
    检查项要求
    运行环境：使用 production 或 staging，并关闭 DEBUG
    JWT密钥：长度至少 32 个字符，拒绝指定的示例值
    供应商凭据加密密钥：符合 Fernet 密钥格式
    持久化目录：使用绝对路径，目录能够创建并且可写
    独立沙箱：当部署要求启用沙箱时，检查 SANDBOX_SERVICE_URL 配置与 OpenSandbox 服务健康状态
    :return:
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
    for value in (config.ARTIFACT_STORAGE_DIR, config.SCRIPT_SANDBOX_STORAGE_DIR):
        path = Path(value)
        if not path.is_absolute():
            raise SystemExit("容器部署的持久化目录必须使用绝对路径")
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not os.access(path, os.W_OK):
            raise SystemExit("持久化目录不可写，请检查部署 UID/GID 和挂载权限")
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
