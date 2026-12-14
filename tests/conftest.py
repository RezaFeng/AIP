from collections.abc import Iterator
import sys

import bcrypt
from cryptography.fernet import Fernet
from loguru import logger
import pytest
from sqlalchemy import event
from sqlalchemy.engine import Engine

logger.remove()
logger.add(sys.stderr, level="WARNING")

from app.core.config import get_config  # noqa: E402
from app.core.settings import ArtifactStorageSettings  # noqa: E402
from app.core.tenant import tenant_scope  # noqa: E402
import app.services.artifacts.blob as _blob_module  # noqa: E402
import app.services.artifacts.derived as _derived_module  # noqa: E402
from app.services.agents.service import register_agent_governance_plugins  # noqa: E402
from app.services.artifacts.store import register_artifact_plugins  # noqa: E402
from app.services.mcp.tool_source import register_mcp_tool_source  # noqa: E402
from app.services.providers.catalog import register_provider_governance_plugins  # noqa: E402
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook  # noqa: E402
from app.services.sandbox.sessions import register_sandbox_plugins  # noqa: E402
from app.services.sessions.delegation import register_delegation_plugins  # noqa: E402
from app.services.sessions.service import register_session_plugins  # noqa: E402
from app.services.skills.tool_source import register_skill_tool_sources  # noqa: E402
from app.services.tools.approval import register_tool_approval_interrupt_handler  # noqa: E402
from app.services.tools.assembly import register_builtin_tool_sources  # noqa: E402
from tests.support.s3 import InMemoryS3Client  # noqa: E402


@pytest.fixture(autouse=True)
def _default_test_tenant_scope() -> Iterator[None]:
    """默认在租户 1 作用域下运行单元测试；HTTP 请求由 MyMiddleware 强制重置为 UNSET。"""
    with tenant_scope(1):
        yield


@pytest.fixture(autouse=True)
def fake_s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryS3Client]:
    """为每条测试自动注入独立内存 S3 客户端，100% 离线覆盖真实 S3 存储路径。"""
    cfg = get_config()
    buckets = {cfg.ARTIFACT_S3_BUCKET or "y-point", "y-point"}
    client = InMemoryS3Client(initial_buckets=buckets)
    _blob_module.clear_s3_client_cache()
    _derived_module.clear_derived_l1_cache()

    def _get_fake_s3_client(settings: ArtifactStorageSettings | None = None) -> InMemoryS3Client:
        active = settings if settings is not None else ArtifactStorageSettings()
        if not active.s3_bucket:
            raise ValueError("未配置私有对象存储桶")
        if bool(active.s3_access_key_id) != bool(active.s3_secret_access_key):
            raise ValueError("对象存储访问密钥必须成对配置")
        return client

    monkeypatch.setattr(_blob_module, "_get_s3_client", _get_fake_s3_client)
    yield client
    _blob_module.clear_s3_client_cache()
    _derived_module.clear_derived_l1_cache()


@event.listens_for(Engine, "connect")
def _fast_sqlite_for_tests(dbapi_connection, _connection_record) -> None:
    if "sqlite" in type(dbapi_connection).__module__:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA synchronous=OFF")
        cursor.execute("PRAGMA temp_store=MEMORY")
        cursor.close()


_ORIG_BCRYPT_GENSALT = bcrypt.gensalt


def _fast_bcrypt_gensalt(rounds: int = 4, prefix: bytes = b"2b") -> bytes:
    return _ORIG_BCRYPT_GENSALT(rounds=rounds, prefix=prefix)


bcrypt.gensalt = _fast_bcrypt_gensalt

register_builtin_tool_sources()
register_artifact_plugins()
register_sandbox_plugins()
register_session_plugins()
register_delegation_plugins()
register_skill_tool_sources()
register_mcp_tool_source()
register_agent_governance_plugins()
register_provider_governance_plugins()
register_ag_ui_delivery_hook()
register_tool_approval_interrupt_handler()

_cfg = get_config()
if not _cfg.CREDENTIAL_ENCRYPTION_KEY:
    _cfg.CREDENTIAL_ENCRYPTION_KEY = Fernet.generate_key().decode()
