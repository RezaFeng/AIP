import sys

import bcrypt
from cryptography.fernet import Fernet
from loguru import logger
from sqlalchemy import event
from sqlalchemy.engine import Engine

logger.remove()
logger.add(sys.stderr, level="WARNING")

from app.core.config import get_config  # noqa: E402
from app.services.artifacts.store import register_artifact_plugins  # noqa: E402
from app.services.mcp.tool_source import register_mcp_tool_source  # noqa: E402
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook  # noqa: E402
from app.services.sandbox.sessions import register_sandbox_plugins  # noqa: E402
from app.services.sessions.delegation import register_delegation_plugins  # noqa: E402
from app.services.sessions.service import register_session_plugins  # noqa: E402
from app.services.skills.tool_source import register_skill_tool_sources  # noqa: E402
from app.services.tools.approval import register_tool_approval_interrupt_handler  # noqa: E402
from app.services.tools.assembly import register_builtin_tool_sources  # noqa: E402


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
register_ag_ui_delivery_hook()
register_tool_approval_interrupt_handler()

_cfg = get_config()
if not _cfg.CREDENTIAL_ENCRYPTION_KEY:
    _cfg.CREDENTIAL_ENCRYPTION_KEY = Fernet.generate_key().decode()
