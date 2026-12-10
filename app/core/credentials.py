# -*- coding: utf-8 -*-
"""供应商凭据与连接密钥加解密原语（支持 MultiFernet 平滑密钥轮换）。"""

import json
from typing import Any

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from app.core.config import get_config
from app.core.custom_exception import CustomException


def _cipher(encryption_key: str | None = None) -> Fernet | MultiFernet:
    """读取独立加密密钥并构造凭据加解密器；支持逗号分隔多密钥实现无停机轮换。"""
    raw = get_config().CREDENTIAL_ENCRYPTION_KEY if encryption_key is None else encryption_key
    if not raw or not str(raw).strip():
        raise CustomException(status_code=503, custom_code=10005, detail="未配置供应商凭据加密密钥")
    parts = [part.strip() for part in str(raw).split(",") if part.strip()]
    if not parts:
        raise CustomException(status_code=503, custom_code=10005, detail="未配置供应商凭据加密密钥")
    try:
        fernets = [Fernet(part.encode()) for part in parts]
    except (ValueError, TypeError):
        raise CustomException(status_code=503, custom_code=10005, detail="供应商凭据加密密钥无效") from None
    return fernets[0] if len(fernets) == 1 else MultiFernet(fernets)


def encrypt_credentials(
    api_key: str | None,
    custom_headers: dict[str, str],
    *,
    encryption_key: str | None = None,
) -> str | None:
    """加密 API 密钥与自定义请求头，空凭据不占用密文列。"""
    if not api_key and not custom_headers:
        return None
    payload = json.dumps(
        {
            "api_key": api_key,
            "custom_headers": custom_headers,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return _cipher(encryption_key).encrypt(payload.encode()).decode()


def decrypt_credentials(
    ciphertext: str | None,
    *,
    encryption_key: str | None = None,
) -> tuple[str | None, dict[str, str]]:
    """解密供应商或 MCP 凭据，密钥错误或数据损坏时给出非敏感错误。"""
    if not ciphertext:
        return None, {}
    try:
        payload = json.loads(_cipher(encryption_key).decrypt(ciphertext.encode()))
        api_key = payload.get("api_key")
        headers = payload.get("secret_headers") if "secret_headers" in payload else payload.get("custom_headers", {})
        if (api_key is not None and not isinstance(api_key, str)) or not isinstance(headers, dict):
            raise ValueError("invalid credential shape")
        if not all(isinstance(key, str) and isinstance(value, str) for key, value in headers.items()):
            raise ValueError("invalid header shape")
        return api_key, headers
    except (InvalidToken, ValueError, KeyError, TypeError, json.JSONDecodeError):
        raise CustomException(status_code=503, custom_code=10005, detail="供应商凭据无法解密") from None


def encrypt_provider_credentials(
    secret_payload: dict[str, Any],
    *,
    encryption_key: str | None = None,
) -> str | None:
    """加密内网供应商扩展凭据（支持 api_key、secret_headers、access_key/secret_key、client_secret）。"""
    normalized: dict[str, Any] = {}
    for key in ("api_key", "access_key", "secret_key", "client_id", "client_secret"):
        val = secret_payload.get(key)
        if isinstance(val, str) and val:
            normalized[key] = val
    secret_headers = secret_payload.get("secret_headers")
    if isinstance(secret_headers, dict) and secret_headers:
        normalized["secret_headers"] = {str(k): str(v) for k, v in secret_headers.items()}
    if not normalized:
        return None
    raw = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))
    return _cipher(encryption_key).encrypt(raw.encode()).decode()


def decrypt_provider_credentials(
    ciphertext: str | None,
    *,
    encryption_key: str | None = None,
) -> dict[str, Any]:
    """解密内网供应商扩展凭据，并无缝兼容历史 api_key + custom_headers 密文格式。"""
    empty: dict[str, Any] = {
        "api_key": None,
        "secret_headers": {},
        "access_key": None,
        "secret_key": None,
        "client_id": None,
        "client_secret": None,
    }
    if not ciphertext:
        return empty
    try:
        payload = json.loads(_cipher(encryption_key).decrypt(ciphertext.encode()))
        if not isinstance(payload, dict):
            raise ValueError("invalid credential payload")
        headers = payload.get("secret_headers")
        if headers is None:
            headers = payload.get("custom_headers") or {}
        if not isinstance(headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items()):
            raise ValueError("invalid secret headers")
        result = dict(empty)
        result["secret_headers"] = dict(headers)
        for key in ("api_key", "access_key", "secret_key", "client_id", "client_secret"):
            val = payload.get(key)
            if val is not None and not isinstance(val, str):
                raise ValueError(f"invalid {key}")
            result[key] = val or None
        return result
    except (InvalidToken, ValueError, KeyError, TypeError, json.JSONDecodeError):
        raise CustomException(status_code=503, custom_code=10005, detail="供应商凭据无法解密") from None
