"""供应商凭据与连接密钥统一 Fernet/MultiFernet 加解密原语。"""

import json
from typing import Any

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from app.core.config import get_config
from app.core.custom_exception import CustomException

_SECRET_STR_KEYS = ("api_key", "access_key", "secret_key", "client_id", "client_secret")


def _cipher(encryption_key: str | None = None) -> Fernet | MultiFernet:
    raw = get_config().CREDENTIAL_ENCRYPTION_KEY if encryption_key is None else encryption_key
    parts = [part.strip() for part in str(raw or "").split(",") if part.strip()]
    if not parts:
        raise CustomException(status_code=503, custom_code=10005, detail="未配置供应商凭据加密密钥")
    try:
        fernets = [Fernet(part.encode()) for part in parts]
    except (ValueError, TypeError):
        raise CustomException(status_code=503, custom_code=10005, detail="供应商凭据加密密钥无效") from None
    return fernets[0] if len(fernets) == 1 else MultiFernet(fernets)


def _encrypt_payload(payload: dict[str, Any], encryption_key: str | None = None) -> str | None:
    if not payload:
        return None
    return _cipher(encryption_key).encrypt(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()).decode()


def _decrypt_payload(ciphertext: str | None, encryption_key: str | None = None) -> dict[str, Any]:
    if not ciphertext:
        return {}
    try:
        payload = json.loads(_cipher(encryption_key).decrypt(ciphertext.encode()))
        if not isinstance(payload, dict):
            raise ValueError("invalid payload")
        headers = payload.get("secret_headers") or {}
        if not isinstance(headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items()):
            raise ValueError("invalid secret headers")
        if any(payload.get(k) is not None and not isinstance(payload.get(k), str) for k in _SECRET_STR_KEYS):
            raise ValueError("invalid secret field")
        return payload
    except (InvalidToken, ValueError, KeyError, TypeError, json.JSONDecodeError):
        raise CustomException(status_code=503, custom_code=10005, detail="供应商凭据无法解密") from None


def encrypt_credentials(api_key: str | None, custom_headers: dict[str, str], *, encryption_key: str | None = None) -> str | None:
    payload: dict[str, Any] = {}
    if api_key:
        payload["api_key"] = api_key
    if custom_headers:
        payload["secret_headers"] = dict(custom_headers)
    return _encrypt_payload(payload, encryption_key)


def decrypt_credentials(ciphertext: str | None, *, encryption_key: str | None = None) -> tuple[str | None, dict[str, str]]:
    payload = _decrypt_payload(ciphertext, encryption_key)
    return payload.get("api_key"), dict(payload.get("secret_headers") or {})


def encrypt_provider_credentials(secret_payload: dict[str, Any], *, encryption_key: str | None = None) -> str | None:
    normalized: dict[str, Any] = {k: v for k in _SECRET_STR_KEYS if isinstance((v := secret_payload.get(k)), str) and v}
    if isinstance(headers := secret_payload.get("secret_headers"), dict) and headers:
        normalized["secret_headers"] = {str(k): str(v) for k, v in headers.items()}
    return _encrypt_payload(normalized, encryption_key)


def decrypt_provider_credentials(ciphertext: str | None, *, encryption_key: str | None = None) -> dict[str, Any]:
    payload = _decrypt_payload(ciphertext, encryption_key)
    return {**{k: payload.get(k) or None for k in _SECRET_STR_KEYS}, "secret_headers": dict(payload.get("secret_headers") or {})}
