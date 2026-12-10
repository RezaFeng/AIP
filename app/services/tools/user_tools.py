import ast
import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any
from uuid import uuid4

from jsonschema import Draft202012Validator, ValidationError
from jsonschema.exceptions import SchemaError
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, StructuredTool
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name
from sqlalchemy import delete, func, or_, select, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.run import RunCallKind, RunState
from app.core.enums.tool import (
    RecoveryPolicy,
    ScriptLanguage,
    ToolApprovalMode,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    ToolEnvironmentState,
    ToolFeedbackFailure,
    ToolInvocationState,
    ToolKind,
    ToolLeaseKind,
)
from app.core.settings import AppSettings, McpSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.tool import AgentTool, RunTool, ToolInvocation, UserTool, UserToolVersion
from app.services.auth.identity import audit
from app.services.runs.lifecycle import request_cancel
from app.services.tools.builtin.tool_results import deliver_script_result
from app.services.tools.execution import (
    ScriptInputToolError,
    ToolArgumentsError,
    ToolCapacityError,
    ToolNotSentError,
    effective_tool_timeout,
    extract_tool_runtime,
    mark_request_not_sent,
    tool_argument_error_content,
    tool_execution_slot,
    validate_tool_arguments,
)
from app.services.tools.registry import (
    InvocationAuditTarget,
    ToolCallAuthResult,
    ToolCatalogEntry,
    ToolContext,
    ToolSearchMetadata,
    ToolSourceContext,
    ToolSpec,
    list_builtin_tools,
)
from app.services.sandbox.script_runner import (
    SandboxConfigurationError,
    SandboxExecutionError,
    ScriptInputRejected,
    environment_output,
    initial_environment_fields,
    pin_script_image,
    require_script_environment,
    run_script,
)
from app.services.sandbox.sessions import resolve_default_sandbox_backend

TOOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
MAX_SOURCE_BYTES = 64 * 1024
MAX_SCHEMA_BYTES = 16 * 1024


def normalize_requirements(items: list[str] | None) -> list[str]:
    if items is None:
        return []
    if not isinstance(items, list) or len(items) > 32:
        raise ValueError("Python 依赖最多 32 项")
    result = set()
    for item in items:
        if not isinstance(item, str) or not 1 <= len(item.encode()) <= 256 or "\n" in item or "\r" in item:
            raise ValueError("每项依赖必须是 256 字节内的单行包声明")
        try:
            requirement = Requirement(item.strip())
        except InvalidRequirement as exc:
            raise ValueError("依赖需使用标准包名和版本约束，不接受文件路径或 pip 选项") from exc
        if requirement.url is not None:
            raise ValueError("依赖不接受 URL、Git 或本地文件引用")
        requirement.name = canonicalize_name(requirement.name)
        result.add(str(requirement))
    return sorted(result)


def tool_display_name(tool: UserTool) -> str:
    return tool.display_name or tool.name


def model_tool_name(tool: UserTool) -> str:
    return f"user_tool_{tool.id}_{tool.name}"


def tool_name_aliases(tools: list[UserTool], reserved_names: set[str] | frozenset[str]) -> dict[str, str]:
    counts = Counter(tool.name for tool in tools)
    reserved = set(reserved_names) | {model_tool_name(tool) for tool in tools}
    return {tool.name: model_tool_name(tool) for tool in tools if counts[tool.name] == 1 and tool.name not in reserved}


def validate_tool_definition(kind: str, name: str, fields: dict) -> tuple[str, str, bool, str]:
    if TOOL_NAME_RE.fullmatch(name) is None:
        raise ValueError("Tool 内部调用标识只能使用小写字母、数字和下划线，且以字母开头")
    if kind != ToolKind.SCRIPT:
        raise ValueError("Tool 仅支持脚本类型，MCP 工具请通过 MCP 连接管理")
    schema = fields.get("input_schema")
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise ValueError("Tool 参数结构必须是对象型 JSON Schema（type: object），不能提交示例参数或返回结果")
    if len(json.dumps(schema).encode()) > MAX_SCHEMA_BYTES:
        raise ValueError("Tool 参数结构不能超过 16 KiB")
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError("Tool 参数 JSON Schema 无效") from exc
    requirements = normalize_requirements(fields.get("requirements"))
    if requirements and fields.get("script_language") != ScriptLanguage.PYTHON:
        raise ValueError("只有 Python 脚本 Tool 可以声明 pip 依赖")
    language, source = fields.get("script_language"), fields.get("source_code")
    if language not in ScriptLanguage or not isinstance(source, str) or not 1 <= len(source.encode()) <= MAX_SOURCE_BYTES:
        raise ValueError("脚本需提供 64 KiB 内的 Python 或 Bash 源码")
    if language == ScriptLanguage.PYTHON:
        try:
            ast.parse(source)
        except SyntaxError as exc:
            raise ValueError("Python 脚本语法无效") from exc
    effect = ToolEffect.READ
    approval = bool(fields.get("requires_approval", False))
    fields["requirements"] = requirements
    fields["recovery_policy"] = RecoveryPolicy.SAFE
    fields["requires_approval"] = approval
    fields["effect"] = effect
    digest = hashlib.sha256(json.dumps(fields, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()
    return effect, kind, approval, digest


def version_fields(body: dict, previous: UserToolVersion | None = None) -> dict:
    keys = (
        "requirements",
        "input_schema",
        "script_language",
        "source_code",
        "recovery_policy",
        "requires_approval",
    )
    fields = {key: getattr(previous, key) if previous is not None else None for key in keys}
    fields.update({key: value for key, value in body.items() if key in keys})
    if fields.get("requirements") is None:
        fields["requirements"] = []
    if fields.get("requires_approval") is None:
        fields["requires_approval"] = False
    return fields


RunToolSnapshotter = Callable[[AsyncSession, str, int, int, McpSettings | None], Awaitable[Any]]

_RUN_TOOL_SNAPSHOTTERS: dict[str, RunToolSnapshotter] = {}


def register_run_tool_snapshotter(name: str, snapshotter: RunToolSnapshotter) -> None:
    _RUN_TOOL_SNAPSHOTTERS[name] = snapshotter


def unregister_run_tool_snapshotter(name: str) -> None:
    _RUN_TOOL_SNAPSHOTTERS.pop(name, None)


def can_access_script_tool(tool: UserTool, actor_id: int) -> bool:
    return tool.owner_id == actor_id or tool.visibility == Visibility.PUBLIC


def script_tool_callability(
    tool: UserTool,
    version: UserToolVersion | None,
    actor_id: int,
) -> dict:
    def blocked(reason: ToolBlockReason, message: str, action: str) -> dict:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": reason,
            "message": message,
            "action": action,
            "policy": None,
        }

    if tool.is_deleted != 0 or tool.status != 1 or not can_access_script_tool(tool, actor_id):
        return blocked(ToolBlockReason.ACCESS_DENIED, "当前用户无权使用此工具", "请所有者授权或选择其他工具")
    if not tool.enabled:
        return blocked(ToolBlockReason.DISABLED, "工具已停用", "请所有者启用工具")
    if version is None or version.is_deleted != 0 or version.status != 1:
        return blocked(ToolBlockReason.VERSION_UNAVAILABLE, "执行版本不可用", "刷新并选择已发布版本")
    if not version.verified:
        return blocked(ToolBlockReason.UNVERIFIED, "工具尚未完成验证", "请所有者先完成试运行")
    if tool.kind == ToolKind.SCRIPT and not (version.environment_image or "").strip():
        return blocked(ToolBlockReason.ENVIRONMENT_NOT_READY, "脚本运行镜像尚未固定", "请所有者准备并试运行新版本")
    if tool.kind == ToolKind.SCRIPT and version.requirements and version.environment_state != ToolEnvironmentState.READY:
        return blocked(ToolBlockReason.ENVIRONMENT_NOT_READY, "脚本依赖环境未就绪", "查看依赖准备进度或重试")
    policy = {
        "schema_version": 1,
        "mode": ToolApprovalMode.ALWAYS if version.requires_approval else ToolApprovalMode.NEVER,
        "source": "tool",
        "requires_approval": bool(version.requires_approval),
        "constraints": [],
    }
    return {
        "status": ToolCallability.APPROVAL_REQUIRED if policy["requires_approval"] else ToolCallability.DIRECT,
        "reason": None,
        "message": "审批后可调用" if policy["requires_approval"] else "可直接调用",
        "action": "在对话中确认本次操作" if policy["requires_approval"] else None,
        "policy": policy,
    }


def tool_callability_snapshot(tool: UserTool, version: UserToolVersion | None, actor_id: int) -> dict:
    return {
        "callability": script_tool_callability(tool, version, actor_id),
        "callability_checked_at": shanghai_now().isoformat(),
    }


@dataclass(frozen=True, slots=True)
class VerifiedToolSnapshot:
    run_id: str
    tool_id: int
    tool: Any
    version: Any
    tool_timeout_seconds: int | None


async def confirm_invocation_success(sessions: async_sessionmaker[AsyncSession], run_id: str, call_id: str | None) -> None:
    if not call_id:
        return
    async with sessions.begin() as audit_db:
        await audit_db.execute(
            update(ToolInvocation)
            .where(
                ToolInvocation.run_id == run_id,
                ToolInvocation.call_id == call_id,
                ToolInvocation.state == ToolInvocationState.RUNNING,
            )
            .values(state=ToolInvocationState.COMPLETED, failure_code=None)
        )


async def agent_tool_rows(db: AsyncSession, agent_id: int) -> list[AgentTool]:
    return list((await db.scalars(select(AgentTool).where(AgentTool.agent_id == agent_id).order_by(AgentTool.id))).all())


async def batch_agent_tool_bindings(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, list[tuple[int, int]]]:
    """批量读取多个 Agent 绑定的 (tool_id, tool_version) 列表，避免列表序列化 N+1。"""
    unique_ids = list(dict.fromkeys(agent_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentTool.agent_id, AgentTool.tool_id, AgentTool.tool_version)
            .where(AgentTool.agent_id.in_(unique_ids))
            .order_by(AgentTool.agent_id, AgentTool.id)
        )
    ).all()
    result: dict[int, list[tuple[int, int]]] = {aid: [] for aid in unique_ids}
    for aid, tid, ver in rows:
        result.setdefault(int(aid), []).append((int(tid), int(ver)))
    return result


async def replace_agent_tools(db: AsyncSession, agent_id: int, bindings: Sequence[tuple[int, int]]) -> None:
    """在既有事务中替换 Agent 绑定的脚本工具固定版本列表。"""
    await db.execute(delete(AgentTool).where(AgentTool.agent_id == agent_id))
    if bindings:
        db.add_all(
            [
                AgentTool(agent_id=agent_id, tool_id=tool_id, tool_version=version, is_deleted=0, status=1)
                for tool_id, version in bindings
            ]
        )


async def inspect_agent_tool_upgrades(db: AsyncSession, agent_id: int) -> list[dict[str, Any]]:
    """检查 Agent 已固定版本的脚本工具是否落后于最新已验证版本或已停用。"""
    rows = (
        await db.execute(
            select(
                AgentTool.tool_id,
                AgentTool.tool_version,
                UserTool.name,
                UserTool.current_version,
                UserTool.is_deleted,
                UserTool.enabled,
                UserTool.kind,
            )
            .outerjoin(UserTool, UserTool.id == AgentTool.tool_id)
            .where(AgentTool.agent_id == agent_id)
            .order_by(AgentTool.id)
        )
    ).all()
    if not rows:
        return []
    candidate_pairs = [
        (int(tid), int(curr))
        for tid, _pinned, name, curr, is_del, enabled, kind in rows
        if name is not None and is_del == 0 and enabled and kind == ToolKind.SCRIPT and int(curr or 0) >= 1
    ]
    verified_pairs: set[tuple[int, int]] = set()
    if candidate_pairs:
        verified_pairs = set(
            (
                await db.execute(
                    select(UserToolVersion.tool_id, UserToolVersion.version).where(
                        tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(candidate_pairs),
                        UserToolVersion.verified.is_(True),
                    )
                )
            ).all()
        )
    outdated: list[dict[str, Any]] = []
    for tool_id, pinned_ver, name, current_ver, is_deleted, enabled, kind in rows:
        available = (
            name is not None
            and is_deleted == 0
            and bool(enabled)
            and kind == ToolKind.SCRIPT
            and (int(tool_id), int(current_ver or 0)) in verified_pairs
        )
        latest = int(current_ver or pinned_ver) if available else int(pinned_ver)
        if available and latest > int(pinned_ver):
            outdated.append(
                {
                    "resource_type": "tool",
                    "resource_id": int(tool_id),
                    "name": str(name or f"tool#{tool_id}"),
                    "pinned_version": int(pinned_ver),
                    "latest_version": latest,
                }
            )
    return outdated


async def upgrade_agent_tool_bindings(
    db: AsyncSession,
    agent_id: int,
    *,
    target_ids: Sequence[int] | None = None,
) -> int:
    """将 Agent 绑定的过期脚本工具一键升级到当前最新已验证版本，返回实际升级条目数。"""
    target_set = set(target_ids) if target_ids is not None else None
    rows = (
        await db.execute(
            select(AgentTool, UserTool.current_version, UserTool.is_deleted, UserTool.enabled, UserTool.kind)
            .outerjoin(UserTool, UserTool.id == AgentTool.tool_id)
            .where(AgentTool.agent_id == agent_id)
            .order_by(AgentTool.id)
        )
    ).all()
    candidates: list[tuple[AgentTool, int]] = []
    for binding, current_ver, is_deleted, enabled, kind in rows:
        if target_set is not None and binding.tool_id not in target_set:
            continue
        if (
            is_deleted != 0
            or not enabled
            or kind != ToolKind.SCRIPT
            or not current_ver
            or int(current_ver) <= binding.tool_version
        ):
            continue
        candidates.append((binding, int(current_ver)))
    if not candidates:
        return 0
    pairs = [(b.tool_id, ver) for b, ver in candidates]
    verified_pairs = set(
        (
            await db.execute(
                select(UserToolVersion.tool_id, UserToolVersion.version).where(
                    tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(pairs),
                    UserToolVersion.verified.is_(True),
                )
            )
        ).all()
    )
    upgraded = 0
    for binding, new_ver in candidates:
        if (binding.tool_id, new_ver) in verified_pairs:
            binding.tool_version = new_ver
            upgraded += 1
    return upgraded


async def selected_tools(db: AsyncSession, tool_ids: list[int], actor_id: int, *, lock: bool = False) -> list[UserTool]:
    if len(tool_ids) != len(set(tool_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="关联的 Tool 不能重复")
    if not tool_ids:
        return []
    statement = select(UserTool).where(UserTool.id.in_(tool_ids))
    if lock:
        statement = statement.with_for_update()
    items = list(await db.scalars(statement))
    if len(items) != len(tool_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
    pairs = [(item.id, item.current_version) for item in items]
    versions = (
        await db.scalars(select(UserToolVersion).where(tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(pairs)))
    ).all()
    versions_by_pair = {(version.tool_id, version.version): version for version in versions}
    for item in items:
        version = versions_by_pair.get((item.id, item.current_version))
        if (
            item.is_deleted != 0
            or item.kind != ToolKind.SCRIPT
            or not item.enabled
            or version is None
            or not version.verified
            or not can_access_script_tool(item, actor_id)
        ):
            raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
    return items


async def validate_pinned_agent_tools(
    db: AsyncSession,
    bindings: Sequence[tuple[int, int]],
    actor_id: int,
) -> None:
    """校验历史固定绑定中的脚本工具及其指定版本号当前是否仍可用、已验证且可访问。"""
    ordered_pairs = list(bindings)
    if not ordered_pairs:
        return
    tool_ids = [tid for tid, _ver in ordered_pairs]
    if len(tool_ids) != len(set(tool_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="关联的 Tool 不能重复")
    items = list(await db.scalars(select(UserTool).where(UserTool.id.in_(tool_ids))))
    by_id = {item.id: item for item in items}
    versions = list(
        await db.scalars(
            select(UserToolVersion).where(
                tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(ordered_pairs),
                UserToolVersion.is_deleted == 0,
                UserToolVersion.status == 1,
            )
        )
    )
    versions_by_pair = {(version.tool_id, version.version): version for version in versions}
    for tid, ver_num in ordered_pairs:
        item = by_id.get(tid)
        version = versions_by_pair.get((tid, ver_num))
        if (
            item is None
            or item.is_deleted != 0
            or not item.enabled
            or item.kind != ToolKind.SCRIPT
            or not can_access_script_tool(item, actor_id)
            or version is None
            or not version.verified
        ):
            raise CustomException(
                status_code=409,
                custom_code=10005,
                detail=f"回滚引用的脚本工具 #{tid}@v{ver_num} 不可用或授权已失效",
            )


async def snapshot_run_tools(db: AsyncSession, run_id: str, agent_id: int, actor_id: int, *, settings: McpSettings | None = None) -> None:
    for snapshotter in tuple(_RUN_TOOL_SNAPSHOTTERS.values()):
        await snapshotter(db, run_id, agent_id, actor_id, settings)
    rows = await agent_tool_rows(db, agent_id)
    if not rows:
        return
    items = (
        await db.scalars(
            select(UserTool).where(
                UserTool.id.in_([row.tool_id for row in rows]),
                UserTool.is_deleted == 0,
                UserTool.kind == ToolKind.SCRIPT,
                UserTool.enabled.is_(True),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    active_rows = [row for row in rows if row.tool_id in by_id]
    if not active_rows:
        return
    pairs = list({(row.tool_id, row.tool_version) for row in active_rows})
    versions = (
        await db.scalars(select(UserToolVersion).where(tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(pairs)))
    ).all()
    versions_by_pair = {(version.tool_id, version.version): version for version in versions}
    for row in active_rows:
        version = versions_by_pair.get((row.tool_id, row.tool_version))
        if version is None or not version.verified or not can_access_script_tool(by_id[row.tool_id], actor_id):
            continue
        decision = script_tool_callability(by_id[row.tool_id], version, actor_id)
        if decision["status"] == ToolCallability.BLOCKED:
            raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
        db.add(
            RunTool(
                run_id=run_id,
                tool_id=row.tool_id,
                tool_version=row.tool_version,
                content_hash=version.content_hash,
                requires_approval=decision["policy"]["requires_approval"],
                approval_policy=decision["policy"],
                is_deleted=0,
                status=1,
            ),
        )


async def _validate_run_tool_row(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    row: RunTool,
    *,
    tool: UserTool | None = None,
    version: UserToolVersion | None = None,
) -> tuple[UserTool, UserToolVersion]:
    del run_id
    tool = tool if tool is not None else await db.get(UserTool, row.tool_id)
    if version is None:
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == row.tool_id, UserToolVersion.version == row.tool_version))
    if (
        tool is None
        or tool.is_deleted != 0
        or not tool.enabled
        or not can_access_script_tool(tool, actor_id)
        or version is None
        or not version.verified
        or version.content_hash != row.content_hash
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 授权或版本已失效")
    decision = script_tool_callability(tool, version, actor_id)
    if decision["status"] == ToolCallability.BLOCKED:
        raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
    return tool, version


async def load_run_tool(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    tool_id: int,
    *,
    run=None,
    settings: McpSettings | None = None,
) -> tuple[UserTool, UserToolVersion]:
    row_tuple = (
        await db.execute(
            select(RunTool, UserTool, UserToolVersion)
            .outerjoin(UserTool, UserTool.id == RunTool.tool_id)
            .outerjoin(
                UserToolVersion,
                (UserToolVersion.tool_id == RunTool.tool_id) & (UserToolVersion.version == RunTool.tool_version),
            )
            .where(RunTool.run_id == run_id, RunTool.tool_id == tool_id),
        )
    ).first()
    if row_tuple is None:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 授权或版本已失效")
    row, tool, version = row_tuple
    return await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version)


async def load_run_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run=None,
    settings: McpSettings | None = None,
) -> list[tuple[UserTool, UserToolVersion]]:
    rows = (
        await db.execute(
            select(RunTool, UserTool, UserToolVersion)
            .outerjoin(UserTool, UserTool.id == RunTool.tool_id)
            .outerjoin(
                UserToolVersion,
                (UserToolVersion.tool_id == RunTool.tool_id) & (UserToolVersion.version == RunTool.tool_version),
            )
            .where(RunTool.run_id == run_id)
            .order_by(RunTool.id),
        )
    ).all()
    if not rows:
        return []
    return [await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version) for row, tool, version in rows]


async def cancel_tool_runs(db: AsyncSession, tool: UserTool, *, others_only: bool = False) -> int:
    query = select(AgentRun).join(RunTool, RunTool.run_id == AgentRun.id).where(RunTool.tool_id == tool.id)
    if others_only:
        query = query.where(AgentRun.owner_id != tool.owner_id)
    count = 0
    for run in (await db.scalars(query)).all():
        if run.state not in (RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT):
            await request_cancel(db, run.id, run.owner_id)
            count += 1
    return count


async def authorize_user_tool_call(
    db: AsyncSession,
    run: AgentRun,
    tool_call_id: str,
    request_call_id: str,
    lease_token: str,
    session_allowed_names: frozenset[str] | set[str],
    approved_call_ids: frozenset[str] | set[str],
    *,
    tool_id: int,
    settings: AppSettings | None = None,
) -> ToolCallAuthResult:
    active = settings if settings is not None else AppSettings()
    try:
        item, version = await load_run_tool(db, run.id, run.owner_id, tool_id, run=run, settings=active.mcp)
    except Exception as exc:
        raise PermissionError("Tool 授权已失效") from exc
    display_name = tool_display_name(item)
    call_kind = RunCallKind.TOOL
    call_timeout = effective_tool_timeout(run.tool_timeout_seconds, kind=ToolKind.SCRIPT, settings=settings)
    verified = VerifiedToolSnapshot(
        run_id=run.id,
        tool_id=item.id,
        tool=item,
        version=version,
        tool_timeout_seconds=run.tool_timeout_seconds,
    )
    return ToolCallAuthResult(
        call_kind=call_kind,
        display_name=display_name,
        call_timeout=call_timeout,
        record_invocation=True,
        audit_target=InvocationAuditTarget(tool_id=item.id, tool_version=version.version),
        invocation_effect=version.effect,
        verified_snapshot=verified,
    )


class ScriptToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = ()
    tool_kind = ToolKind.SCRIPT
    defer_schema = False
    call_kind = RunCallKind.TOOL

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        user_tools = (
            list(context.run_tools)
            if context.run_tools is not None
            else await load_run_tools(db, run.id, run.owner_id, run=run, settings=context.settings.mcp)
        )
        selected_pairs = [(definition, version) for definition, version in user_tools if definition.kind == self.tool_kind]
        if not selected_pairs:
            return ()
        approval_policies = dict((await db.execute(select(RunTool.tool_id, RunTool.requires_approval).where(RunTool.run_id == run.id))).all())
        result: list[ToolSpec] = []
        for definition, version in selected_pairs:
            tool_name = model_tool_name(definition)
            schema = dict(version.input_schema)
            requires_approval = approval_policies.get(definition.id)
            if requires_approval is None:
                decision = script_tool_callability(definition, version, run.owner_id)
                requires_approval = bool(decision["policy"]["requires_approval"] if decision["policy"] else version.requires_approval)
            runner = self._make_runner(context, run, definition, tool_name)
            description = f"工具名称：{tool_display_name(definition)}。{definition.description}"
            tool_id = definition.id

            async def authorize_call(
                auth_db: AsyncSession,
                auth_run: AgentRun,
                tool_call_id: str,
                request_call_id: str,
                lease_token: str,
                session_allowed_names: frozenset[str] | set[str],
                approved_call_ids: frozenset[str] | set[str],
                *,
                _tool_id: int = tool_id,
                _settings: AppSettings = context.settings,
            ) -> ToolCallAuthResult:
                return await authorize_user_tool_call(
                    auth_db,
                    auth_run,
                    tool_call_id,
                    request_call_id,
                    lease_token,
                    session_allowed_names,
                    approved_call_ids,
                    tool_id=_tool_id,
                    settings=_settings,
                )

            def build_tool(
                _tool_ctx: ToolContext,
                *,
                _runner=runner,
                _name: str = tool_name,
                _description: str = description,
                _schema: dict = schema,
            ) -> BaseTool:
                return StructuredTool.from_function(
                    coroutine=_runner,
                    name=_name,
                    description=_description,
                    args_schema=_schema,
                    handle_tool_error=tool_argument_error_content,
                )

            effect = ToolEffect(version.effect)
            result.append(
                ToolSpec(
                    name=tool_name,
                    factory=build_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=bool(requires_approval),
                    effect=effect,
                    recovery=RecoveryPolicy(version.recovery_policy),
                    call_kind=self.call_kind,
                    display_name=tool_display_name(definition),
                    defer_schema=self.defer_schema,
                    tool_id=definition.id,
                    tool_kind=self.tool_kind,
                    record_invocation=True,
                    policy_verified=True,
                    require_active_on_resolve=False,
                    authorize_call=authorize_call,
                    uses_execution_slot=True,
                    search_metadata=ToolSearchMetadata(
                        raw_name=definition.name,
                        tool_id=definition.id,
                        tool_version=version.version,
                    ),
                ),
            )
        return result

    def _make_runner(self, source_context: ToolSourceContext, run: AgentRun, definition: UserTool, tool_name: str):
        sessions = source_context.sessions
        tool_id = definition.id
        active_settings = source_context.settings

        async def invoke(runnable_config: RunnableConfig = None, **arguments):
            runtime = extract_tool_runtime(runnable_config)
            tool_ctx = ToolContext(
                sessions,
                run.id,
                run.owner_id,
                run.lease_token,
                settings=active_settings,
                active_call_id=runtime.tool_call_id,
            )
            verified = runtime.verified_snapshot if isinstance(runtime.verified_snapshot, VerifiedToolSnapshot) else None
            try:
                if verified is not None and verified.run_id == run.id and verified.tool_id == tool_id:
                    selected, selected_version = verified.tool, verified.version
                    timeout = effective_tool_timeout(verified.tool_timeout_seconds, kind=selected.kind, settings=active_settings)
                else:
                    async with sessions() as current_db:
                        current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == run.id)
                        selected, selected_version = await load_run_tool(current_db, run.id, run.owner_id, tool_id, run=current)
                        timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=selected.kind, settings=active_settings)
                validate_tool_arguments(selected_version.input_schema, arguments)
                language, source = selected_version.script_language, selected_version.source_code
                environment = await require_script_environment(selected_version, settings=active_settings.script_sandbox)
            except (ToolArgumentsError, ToolNotSentError):
                raise
            except asyncio.CancelledError as exc:
                mark_request_not_sent(exc)
                raise
            except Exception as exc:
                raise ToolNotSentError("工具执行前核对失败，业务调用尚未发送") from exc

            options = {"environment": environment} if environment is not None else {}
            try:
                output = await run_script(
                    language,
                    source,
                    arguments,
                    timeout,
                    **options,
                    settings=active_settings.script_sandbox,
                    sandbox_backend=source_context.sandbox_manager.backend if source_context.sandbox_manager is not None else None,
                )
            except ScriptInputRejected as exc:
                if selected_version.effect != ToolEffect.READ:
                    raise
                raise ScriptInputToolError(
                    json.dumps(
                        {
                            "error": ToolFeedbackFailure.SCRIPT_INPUT_REJECTED,
                            "message": str(exc),
                            "retryable": True,
                            "guidance": "脚本已执行并拒绝本次输入。请依据校验提示与参数 Schema 修正真实参数，"
                            "使用新的调用 ID 再调用；不要删除真实发现项或编造审核依据。",
                        },
                        ensure_ascii=False,
                    ),
                ) from None
            if len(output.encode(errors="backslashreplace")) > active_settings.run.script_result_preview_bytes:
                await confirm_invocation_success(sessions, tool_ctx.run_id, runtime.tool_call_id)
            return await deliver_script_result(
                output,
                tool_ctx,
                tool_id=selected.id,
                tool_name=tool_name,
                call_id=runtime.tool_call_id,
            )

        return invoke


async def _current_tool_version(db: AsyncSession, tool: UserTool) -> UserToolVersion | None:
    return await db.scalar(
        select(UserToolVersion).where(UserToolVersion.tool_id == tool.id, UserToolVersion.version == tool.current_version),
    )


def _format_user_tool(tool: UserTool, version: UserToolVersion | None = None) -> dict:
    data = {
        "id": tool.id,
        "owner_id": tool.owner_id,
        "name": tool.name,
        "display_name": tool_display_name(tool),
        "model_name": model_tool_name(tool),
        "description": tool.description,
        "kind": tool.kind,
        "visibility": tool.visibility,
        "enabled": tool.enabled,
        "current_version": tool.current_version,
    }
    if version is not None:
        data.update(
            {
                "input_schema": version.input_schema,
                "effect": version.effect,
                "recovery_policy": version.recovery_policy,
                "requires_approval": version.requires_approval,
                "script_language": version.script_language,
                "source_code": version.source_code,
                "content_hash": version.content_hash,
                "verified": version.verified,
                "requirements": version.requirements,
                "environment": environment_output(version),
            },
        )
    return data


async def _callable_tool_output(db: AsyncSession, tool: UserTool, actor_id: int) -> dict:
    version = await _current_tool_version(db, tool)
    data = _format_user_tool(tool, version if tool.owner_id == actor_id else None)
    data.update(tool_callability_snapshot(tool, version, actor_id))
    if version is not None:
        data["effect"] = version.effect
        if data["callability"]["policy"]:
            data["requires_approval"] = data["callability"]["policy"]["requires_approval"]
    return data


async def _owned_script_tool(db: AsyncSession, tool_id: int, actor_id: int, *, lock: bool = False) -> UserTool:
    statement = select(UserTool).where(
        UserTool.id == tool_id,
        UserTool.owner_id == actor_id,
        UserTool.is_deleted == 0,
        UserTool.kind == ToolKind.SCRIPT,
    )
    tool = await db.scalar(statement.with_for_update() if lock else statement)
    if tool is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在")
    return tool


def _prepare_tool_fields(kind: str, name: str, fields: dict) -> tuple[dict, str, bool, str]:
    try:
        effect, _, approval, digest = validate_tool_definition(kind, name, fields)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    fields.pop("effect", None)
    fields.pop("requires_approval", None)
    return fields, effect, approval, digest


def list_builtin_capabilities() -> list[dict[str, Any]]:
    return [
        {
            "model_name": item["model_name"],
            "display_name": item.get("display_name"),
            "description": item["description"],
            "tier": item.get("tier", "system"),
            "capability_key": item.get("capability_key"),
        }
        for item in list_builtin_tools()
    ]


async def list_script_tools_page(
    db: AsyncSession,
    actor_id: int,
    *,
    query: str | None = None,
    visibility: Visibility | None = None,
    enabled: bool | None = None,
    page: int = 1,
    page_size: int = 20,
) -> dict[str, Any]:
    conditions = [
        UserTool.is_deleted == 0,
        UserTool.kind == ToolKind.SCRIPT,
        or_(UserTool.owner_id == actor_id, (UserTool.visibility == Visibility.PUBLIC) & UserTool.enabled.is_(True)),
    ]
    if visibility is not None:
        conditions.append(UserTool.visibility == visibility)
    if enabled is not None:
        conditions.append(UserTool.enabled.is_(enabled))
    if query and query.strip():
        pattern = f"%{query.strip()}%"
        conditions.append(
            or_(
                UserTool.name.ilike(pattern),
                UserTool.display_name.ilike(pattern),
                UserTool.description.ilike(pattern),
            )
        )
    total = int(await db.scalar(select(func.count(UserTool.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(UserTool)
                .where(*conditions)
                .order_by(UserTool.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    return {
        "items": [await _callable_tool_output(db, item, actor_id) for item in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


async def list_script_tool_versions(db: AsyncSession, tool_id: int, actor_id: int) -> list[dict[str, Any]]:
    tool = await _owned_script_tool(db, tool_id, actor_id)
    rows = list(
        (
            await db.scalars(
                select(UserToolVersion)
                .where(UserToolVersion.tool_id == tool.id, UserToolVersion.is_deleted == 0)
                .order_by(UserToolVersion.version.desc())
            )
        ).all()
    )
    return [
        {
            "version": row.version,
            "script_language": row.script_language,
            "requires_approval": row.requires_approval,
            "verified": row.verified,
            "content_hash": row.content_hash,
            "requirements": list(row.requirements or ()),
            "created_at": row.create_time,
        }
        for row in rows
    ]


async def create_user_tool(
    db: AsyncSession,
    *,
    payload: dict,
    name: str | None,
    display_name: str | None,
    description: str,
    actor_id: int,
    kind: str = ToolKind.SCRIPT,
    visibility: str = Visibility.PRIVATE,
) -> dict:
    if visibility != Visibility.PRIVATE:
        raise CustomException(status_code=409, custom_code=10005, detail="脚本需先私有创建并试运行")
    try:
        fields = version_fields(payload, None)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    resolved_name = name or f"tool_{uuid4().hex[:16]}"
    fields, effect, approval, digest = _prepare_tool_fields(kind, resolved_name, fields)
    tool = UserTool(
        owner_id=actor_id,
        name=resolved_name,
        display_name=display_name or resolved_name,
        description=description,
        kind=ToolKind.SCRIPT,
        visibility=visibility,
        enabled=False,
        current_version=1,
        is_deleted=0,
        status=1,
    )
    db.add(tool)
    try:
        await db.flush()
        db.add(
            UserToolVersion(
                tool_id=tool.id,
                version=1,
                effect=effect,
                requires_approval=approval,
                verified=False,
                content_hash=digest,
                is_deleted=0,
                status=1,
                **initial_environment_fields(fields["requirements"]),
                **fields,
            ),
        )
        audit(db, "tool.created", actor_id=actor_id, target_id=tool.id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 Tool 已存在") from None
    return await _callable_tool_output(db, tool, actor_id)


async def get_user_tool_detail(db: AsyncSession, tool_id: int, actor_id: int) -> dict:
    tool = await db.get(UserTool, tool_id)
    if (
        tool is None
        or tool.kind != ToolKind.SCRIPT
        or tool.is_deleted != 0
        or tool.owner_id != actor_id
        and (not tool.enabled or not can_access_script_tool(tool, actor_id))
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在")
    return await _callable_tool_output(db, tool, actor_id)


async def update_user_tool(
    db: AsyncSession,
    tool_id: int,
    *,
    expected_version: int,
    changes: dict,
    actor_id: int,
) -> dict:
    tool = await _owned_script_tool(db, tool_id, actor_id, lock=True)
    if tool.current_version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Tool 版本已变化，请刷新后重试")
    if any(value is None for value in changes.values()):
        raise CustomException(status_code=400, custom_code=10005, detail="更新字段不能为空")
    previous = await _current_tool_version(db, tool)
    visibility = changes.get("visibility", tool.visibility)
    try:
        fields = version_fields(changes, previous)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    fields, effect, approval, digest = _prepare_tool_fields(tool.kind, tool.name, fields)
    if tool.visibility == Visibility.PUBLIC and visibility == Visibility.PRIVATE:
        await cancel_tool_runs(db, tool, others_only=True)
    if changes.get("enabled") is False:
        await cancel_tool_runs(db, tool)
    execution_changed = any(
        fields[key] != getattr(previous, key)
        for key in ("requirements", "input_schema", "script_language", "source_code")
    )
    verified = previous.verified and not execution_changed
    if not verified:
        visibility = Visibility.PRIVATE
    if "display_name" in changes:
        tool.display_name = changes["display_name"]
    if "description" in changes:
        tool.description = changes["description"]
    tool.visibility = visibility
    tool.enabled = changes.get("enabled", tool.enabled) if verified else False
    tool.current_version += 1
    db.add(
        UserToolVersion(
            tool_id=tool.id,
            version=tool.current_version,
            effect=effect,
            requires_approval=approval,
            verified=verified,
            content_hash=digest,
            is_deleted=0,
            status=1,
            **initial_environment_fields(fields["requirements"], previous),
            **fields,
        ),
    )
    audit(db, "tool.updated", actor_id=actor_id, target_id=tool.id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 Tool 已存在") from None
    return await _callable_tool_output(db, tool, actor_id)


async def delete_user_tool(
    db: AsyncSession,
    tool_id: int,
    actor_id: int,
    *,
    expected_version: int | None = None,
) -> None:
    tool = await _owned_script_tool(db, tool_id, actor_id, lock=True)
    if expected_version is not None and tool.current_version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Tool 版本已变化，请刷新后重试")
    await cancel_tool_runs(db, tool)
    tool.is_deleted = 1
    tool.enabled = False
    tool.name = f"_deleted_{tool.id}"
    tool.display_name = None
    audit(db, "tool.deleted", actor_id=actor_id, target_id=tool.id)
    await db.commit()


async def test_user_tool(
    db: AsyncSession,
    tool_id: int,
    *,
    arguments: dict,
    actor_id: int,
    app_settings: AppSettings,
) -> Any:
    tool = await _owned_script_tool(db, tool_id, actor_id)
    version = await _current_tool_version(db, tool)
    if version.requirements and version.environment_state != ToolEnvironmentState.READY:
        raise CustomException(status_code=409, custom_code=10005, detail="依赖环境尚未准备成功，请查看进度或重试")
    try:
        sandbox_settings = app_settings.script_sandbox
        Draft202012Validator(version.input_schema).validate(arguments)
        await pin_script_image(db, version, settings=sandbox_settings)
        environment = await require_script_environment(version, settings=sandbox_settings)
        options = {"environment": environment} if environment is not None else {}
        sessions = async_sessionmaker(db.bind, expire_on_commit=False)
        timeout = sandbox_settings.test_timeout_seconds
        backend = resolve_default_sandbox_backend(app_settings)
        try:
            async with tool_execution_slot(sessions, actor_id, None, ToolLeaseKind.CALL, timeout, settings=app_settings.run):
                result = await asyncio.wait_for(
                    run_script(
                        version.script_language,
                        version.source_code,
                        arguments,
                        timeout,
                        settings=sandbox_settings,
                        sandbox_backend=backend,
                        **options,
                    ),
                    timeout=timeout,
                )
        finally:
            await backend.aclose()
    except ToolCapacityError as exc:
        raise CustomException(status_code=429, custom_code=10005, detail=str(exc)) from exc
    except (SandboxConfigurationError, SandboxExecutionError) as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    except TimeoutError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail="脚本试运行超时，请减少计算量或联系管理员调整执行时限") from exc
    except (ValidationError, ValueError, OSError) as exc:
        raise CustomException(status_code=400, custom_code=10005, detail="脚本试运行失败或参数无效") from exc
    tool = await _owned_script_tool(db, tool_id, actor_id, lock=True)
    await db.refresh(tool)
    if tool.current_version != version.version:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 版本已变化，请重新试运行")
    version.verified = True
    tool.enabled = True
    audit(db, "tool.verified", actor_id=actor_id, target_id=tool.id)
    await db.commit()
    return result


async def retry_user_tool_environment(
    db: AsyncSession,
    tool_id: int,
    *,
    expected_version: int,
    actor_id: int,
) -> dict:
    tool = await _owned_script_tool(db, tool_id, actor_id, lock=True)
    if tool.current_version != expected_version:
        raise CustomException(status_code=412, custom_code=10005, error_code="ETAG_MISMATCH", detail="Tool 版本已变化，请刷新后重试")
    version = await _current_tool_version(db, tool)
    if version.environment_state == ToolEnvironmentState.READY or (not version.requirements and (version.environment_image is not None or version.verified)):
        fields = version_fields({}, version)
        fields, effect, approval, digest = _prepare_tool_fields(tool.kind, tool.name, fields)
        tool.current_version += 1
        tool.visibility = Visibility.PRIVATE
        tool.enabled = False
        version = UserToolVersion(
            tool_id=tool.id,
            version=tool.current_version,
            effect=effect,
            requires_approval=approval,
            verified=False,
            content_hash=digest,
            is_deleted=0,
            status=1,
            **initial_environment_fields(fields["requirements"]),
            **fields,
        )
        db.add(version)
    elif version.environment_state == ToolEnvironmentState.FAILED:
        version.environment_state = ToolEnvironmentState.PENDING
        version.environment_error_code = None
        version.environment_error_detail = None
    else:
        raise CustomException(status_code=409, custom_code=10005, detail="依赖环境无需准备或正在准备，请稍后查看")
    audit(db, "tool.environment_retried", actor_id=actor_id, target_id=tool.id)
    await db.commit()
    return await _callable_tool_output(db, tool, actor_id)


async def list_authorized_agent_tool_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    *,
    limit_per_agent: int = 16,
) -> dict[int, list[str]]:
    """批量汇总指定 Agent 绑定的可用脚本工具摘要，供多 Agent 名册展示。"""
    unique_ids = list(dict.fromkeys(agent_ids))
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(AgentTool.agent_id, UserTool.display_name, UserTool.name, UserTool.description)
            .join(UserTool, UserTool.id == AgentTool.tool_id)
            .where(AgentTool.agent_id.in_(unique_ids), UserTool.enabled.is_(True), UserTool.is_deleted == 0)
            .order_by(AgentTool.agent_id, UserTool.id),
        )
    ).all()
    summaries: dict[int, list[str]] = {}
    for aid, display_name, tool_name, tool_desc in rows:
        bucket = summaries.setdefault(aid, [])
        if len(bucket) < limit_per_agent:
            bucket.append(f"{display_name or tool_name}: {(tool_desc or '')[:100]}")
    return summaries


async def can_access_script_result_source(db: AsyncSession, owner_id: int, tool_id: object) -> bool:
    if type(tool_id) is not int:
        return False
    script = await db.get(UserTool, tool_id, populate_existing=True)
    return script is not None and (
        script.owner_id == owner_id or (script.visibility == Visibility.PUBLIC and script.status == 1 and script.is_deleted == 0 and script.enabled)
    )


async def filter_accessible_script_result_sources(db: AsyncSession, owner_id: int, tool_ids: Sequence[object]) -> set[object]:
    int_ids = [tid for tid in tool_ids if type(tid) is int]
    if not int_ids:
        return set()
    rows = (
        await db.scalars(
            select(UserTool).where(UserTool.id.in_(int_ids)).execution_options(populate_existing=True)
        )
    ).all()
    return {
        script.id
        for script in rows
        if script.owner_id == owner_id or (script.visibility == Visibility.PUBLIC and script.status == 1 and script.is_deleted == 0 and script.enabled)
    }
