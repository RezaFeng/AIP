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

from app.composition import assemble_plugins, is_plugin_registries_frozen, unfreeze_plugin_registries  # noqa: E402
from app.core.config import get_config  # noqa: E402
from app.core.settings import ArtifactStorageSettings  # noqa: E402
from app.core.tenant import tenant_scope  # noqa: E402
import app.db.redis_client as _redis_module  # noqa: E402
import app.services.artifacts.blob as _blob_module  # noqa: E402
import app.services.artifacts.derived as _derived_module  # noqa: E402
import app.services.runtime.streaming.bus as _bus_module  # noqa: E402
from tests.support.redis import InMemoryRedisClient  # noqa: E402
from tests.support.s3 import InMemoryS3Client  # noqa: E402


def pytest_collectstart() -> None:
    """收集阶段保护：防止前序测试模块顶层导入 app.main 触发生产冻结后阻塞后续测试模块收集。"""
    if is_plugin_registries_frozen():
        unfreeze_plugin_registries()


def pytest_collectreport() -> None:
    if is_plugin_registries_frozen():
        unfreeze_plugin_registries()


@pytest.fixture(autouse=True)
def _ensure_test_registries_mutable() -> Iterator[None]:
    """受控测试解冻夹具：确保导入 app.main 或主动测试冻结后，单测仍可安全打桩与重置，并在用例结束时恢复可写。"""
    if is_plugin_registries_frozen():
        unfreeze_plugin_registries()
    yield
    if is_plugin_registries_frozen():
        unfreeze_plugin_registries()


@pytest.fixture(autouse=True)
def _isolate_global_memory_runtime() -> Iterator[None]:
    """防止收集期导入 app.main 将全局 PG16 AsyncSessionLocal 注入记忆出站增强器，避免纯离线单测跨事件循环泄漏 asyncpg 连接。"""
    from app.db.session import AsyncSessionLocal
    from app.services.memory.hooks import MEMORY_PLUGIN_NAME
    from app.services.memory.service import _RUNTIME_SLOT
    from app.services.runtime.contracts import unregister_wire_request_enricher

    def _clear_if_global_session() -> None:
        rt = _RUNTIME_SLOT.get()
        if rt is not None and rt.sessions is AsyncSessionLocal:
            _RUNTIME_SLOT.clear()
            unregister_wire_request_enricher(MEMORY_PLUGIN_NAME)

    _clear_if_global_session()
    try:
        yield
    finally:
        if is_plugin_registries_frozen():
            unfreeze_plugin_registries()
        _clear_if_global_session()


@pytest.fixture(autouse=True)
def _default_test_tenant_scope() -> Iterator[None]:
    """默认在租户 1 作用域下运行单元测试；HTTP 请求由 MyMiddleware 强制重置为 UNSET。"""
    with tenant_scope(1):
        yield


@pytest.fixture(autouse=True)
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryRedisClient]:
    """为每条测试自动注入独立内存 Redis 客户端，100% 离线覆盖纯 Redis 路径。"""
    client = InMemoryRedisClient()
    _bus_module.reset_stream_hub()

    async def _get_fake_redis_pool() -> InMemoryRedisClient:
        return client

    async def _create_fake_redis_pool(force: bool = False) -> InMemoryRedisClient:
        if force:
            client.reset()
        _redis_module.redis_pool = client
        return client

    monkeypatch.setattr(_redis_module, "redis_pool", client)
    monkeypatch.setattr(_redis_module, "get_redis_pool", _get_fake_redis_pool)
    monkeypatch.setattr(_redis_module, "create_redis_connection_pool", _create_fake_redis_pool)
    try:
        yield client
    finally:
        _bus_module.reset_stream_hub()
        client.reset()


@pytest.fixture(autouse=True)
def fake_s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryS3Client]:
    """为每条测试自动注入独立内存 S3 客户端，100% 离线覆盖真实 S3 存储路径。"""
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_S3_BUCKET", "loom")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_PREFIX", "loom/artifacts/")
    buckets = {"loom"}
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


setattr(bcrypt, "gensalt", _fast_bcrypt_gensalt)

assemble_plugins(role="test")

_cfg = get_config()
if not _cfg.CREDENTIAL_ENCRYPTION_KEY:
    _cfg.CREDENTIAL_ENCRYPTION_KEY = Fernet.generate_key().decode()
