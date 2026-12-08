import asyncio
from uuid import uuid4

from fastapi import APIRouter, Depends
from jsonschema import Draft202012Validator, ValidationError
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.tool import ToolEnvironmentState, ToolKind, ToolLeaseKind
from app.core.response import api_response
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.tool import ToolInvocation, UserTool, UserToolVersion
from app.schemas.tool import ToolCreateIn, ToolEnvironmentRetryIn, ToolTestIn, ToolUpdateIn
from app.services.auth.identity import audit
from app.services.mcp.access import can_access_script_tool
from app.services.mcp.policy import tool_callability_snapshot
from app.services.tools.definitions import list_builtin_tools
from app.services.tools.definitions import model_tool_name, tool_display_name, validate_tool_definition, version_fields
from app.services.tools.sandbox.script_runner import (
    environment_output,
    initial_environment_fields,
    pin_script_image,
    require_script_environment,
)
from app.services.tools.execution import ToolCapacityError, tool_execution_slot
from app.services.tools.sandbox.sessions import resolve_default_sandbox_provider
from app.services.tools.sandbox.script_runner import SandboxConfigurationError, SandboxExecutionError, run_script
from app.services.tools.user_tools import cancel_tool_runs

router = APIRouter(prefix="/tools", tags=["tools"])


async def _version(db: AsyncSession, tool: UserTool) -> UserToolVersion:
    return await db.scalar(
        select(UserToolVersion).where(UserToolVersion.tool_id == tool.id, UserToolVersion.version == tool.current_version),
    )


def _output(tool: UserTool, version: UserToolVersion | None = None) -> dict:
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


async def _callable_output(db: AsyncSession, tool: UserTool, actor_id: int) -> dict:
    version = await _version(db, tool)
    data = _output(tool, version if tool.owner_id == actor_id else None)
    data.update(tool_callability_snapshot(tool, version, actor_id))
    if version is not None:
        data["effect"] = version.effect
        if data["callability"]["policy"]:
            data["requires_approval"] = data["callability"]["policy"]["requires_approval"]
    return data


async def _owned(db: AsyncSession, tool_id: int, actor_id: int, lock: bool = False) -> UserTool:
    statement = select(UserTool).where(
        UserTool.id == tool_id,
        UserTool.owner_id == actor_id,
        UserTool.is_deleted == 0,
        UserTool.skill_id.is_(None),
        UserTool.kind == ToolKind.SCRIPT,
    )
    tool = await db.scalar(statement.with_for_update() if lock else statement)
    if tool is None:
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在")
    return tool


def _prepare(kind: str, name: str, fields: dict) -> tuple[dict, str, bool, str]:
    try:
        effect, _, approval, digest = validate_tool_definition(kind, name, fields)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    fields.pop("effect", None)
    fields.pop("requires_approval", None)
    return fields, effect, approval, digest


@router.get("/catalog", summary="列出当前用户可选脚本 Tool")
async def list_tool_catalog(actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    items = (
        await db.scalars(
            select(UserTool)
            .where(
                UserTool.is_deleted == 0,
                UserTool.skill_id.is_(None),
                UserTool.kind == ToolKind.SCRIPT,
                or_(UserTool.owner_id == actor.id, (UserTool.visibility == Visibility.PUBLIC) & UserTool.enabled.is_(True)),
            )
            .order_by(UserTool.id.desc()),
        )
    ).all()
    return api_response(
        data={
            "builtin": list_builtin_tools(),
            "user_tools": [await _callable_output(db, item, actor.id) for item in items],
        },
        datetime_format=False,
    )


@router.get("/runs/{run_id}/calls", summary="查询本轮 Tool 调用记录")
async def list_tool_calls(run_id: str, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    run = await db.get(AgentRun, run_id)
    if run is None or run.owner_id != actor.id:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    calls = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run_id).order_by(ToolInvocation.id))).all()
    return api_response(
        data=[
            {
                "call_id": item.call_id,
                "tool_id": item.tool_id,
                "tool_version": item.tool_version,
                "mcp_connection_id": item.mcp_connection_id,
                "mcp_tool_name": item.mcp_tool_name,
                "state": item.state,
                "failure_code": item.failure_code,
                "create_time": item.create_time.isoformat(),
                "update_time": item.update_time.isoformat(),
            }
            for item in calls
        ],
        is_pop=False,
    )


@router.post("", summary="创建脚本 Tool")
async def create_tool(body: ToolCreateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    if body.visibility != Visibility.PRIVATE:
        raise CustomException(status_code=409, custom_code=10005, detail="脚本需先私有创建并试运行")
    try:
        fields = version_fields(body.model_dump(exclude_unset=True), None)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    name = body.name or f"tool_{uuid4().hex[:16]}"
    fields, effect, approval, digest = _prepare(body.kind, name, fields)
    tool = UserTool(
        owner_id=actor.id,
        name=name,
        display_name=body.display_name or name,
        description=body.description,
        kind=ToolKind.SCRIPT,
        visibility=body.visibility,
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
        audit(db, "tool.created", actor_id=actor.id, target_id=tool.id)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 Tool 已存在") from None
    return api_response(http_code=201, code=201, data=await _callable_output(db, tool, actor.id), datetime_format=False)


@router.get("/{tool_id}", summary="查询脚本 Tool 详情")
async def get_tool(tool_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    tool = await db.get(UserTool, tool_id)
    if (
        tool is None
        or tool.skill_id is not None
        or tool.kind != ToolKind.SCRIPT
        or tool.is_deleted != 0
        or tool.owner_id != actor.id
        and (not tool.enabled or not can_access_script_tool(tool, actor.id))
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在")
    return api_response(data=await _callable_output(db, tool, actor.id), datetime_format=False)


@router.put("/{tool_id}", summary="更新脚本 Tool 并发布新版本")
async def update_tool(tool_id: int, body: ToolUpdateIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    tool = await _owned(db, tool_id, actor.id, lock=True)
    if tool.current_version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 版本已变化")
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    if any(value is None for value in changes.values()):
        raise CustomException(status_code=400, custom_code=10005, detail="更新字段不能为空")
    previous = await _version(db, tool)
    visibility = changes.get("visibility", tool.visibility)
    try:
        fields = version_fields(changes, previous)
    except ValueError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    fields, effect, approval, digest = _prepare(tool.kind, tool.name, fields)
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
    audit(db, "tool.updated", actor_id=actor.id, target_id=tool.id)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10005, detail="同名 Tool 已存在") from None
    return api_response(data=await _callable_output(db, tool, actor.id), datetime_format=False)


@router.delete("/{tool_id}", summary="删除我的脚本 Tool")
async def delete_tool(tool_id: int, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    tool = await _owned(db, tool_id, actor.id, lock=True)
    await cancel_tool_runs(db, tool)
    tool.is_deleted = 1
    tool.enabled = False
    tool.name = f"_deleted_{tool.id}"
    tool.display_name = None
    audit(db, "tool.deleted", actor_id=actor.id, target_id=tool.id)
    await db.commit()
    return api_response(message="Tool 已删除")


@router.post("/{tool_id}/test", summary="在隔离环境中试运行我的脚本 Tool")
async def test_tool(tool_id: int, body: ToolTestIn, actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    tool = await _owned(db, tool_id, actor.id)
    version = await _version(db, tool)
    if version.requirements and version.environment_state != ToolEnvironmentState.READY:
        raise CustomException(status_code=409, custom_code=10005, detail="依赖环境尚未准备成功，请查看进度或重试")
    try:
        config = get_config()
        app_settings = config.to_app_settings()
        sandbox_settings = app_settings.script_sandbox
        Draft202012Validator(version.input_schema).validate(body.arguments)
        await pin_script_image(db, version, settings=sandbox_settings)
        environment = await require_script_environment(version, settings=sandbox_settings)
        options = {"environment": environment} if environment is not None else {}
        sessions = async_sessionmaker(db.bind, expire_on_commit=False)
        timeout = sandbox_settings.test_timeout_seconds
        provider = resolve_default_sandbox_provider(app_settings)
        try:
            async with tool_execution_slot(sessions, actor.id, None, ToolLeaseKind.CALL, timeout, settings=app_settings.run):
                result = await asyncio.wait_for(
                    run_script(
                        version.script_language,
                        version.source_code,
                        body.arguments,
                        timeout,
                        settings=sandbox_settings,
                        sandbox_provider=provider,
                        **options,
                    ),
                    timeout=timeout,
                )
        finally:
            await provider.aclose()
    except ToolCapacityError as exc:
        raise CustomException(status_code=429, custom_code=10005, detail=str(exc)) from exc
    except (SandboxConfigurationError, SandboxExecutionError) as exc:
        raise CustomException(status_code=400, custom_code=10005, detail=str(exc)) from exc
    except TimeoutError as exc:
        raise CustomException(status_code=400, custom_code=10005, detail="脚本试运行超时，请减少计算量或联系管理员调整执行时限") from exc
    except (ValidationError, ValueError, OSError) as exc:
        raise CustomException(status_code=400, custom_code=10005, detail="脚本试运行失败或参数无效") from exc
    tool = await _owned(db, tool_id, actor.id, lock=True)
    await db.refresh(tool)
    if tool.current_version != version.version:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 版本已变化，请重新试运行")
    version.verified = True
    tool.enabled = True
    audit(db, "tool.verified", actor_id=actor.id, target_id=tool.id)
    await db.commit()
    return api_response(data={"result": result}, datetime_format=False)


@router.post("/{tool_id}/environment/retry", summary="重试或重新准备我的脚本 Tool 依赖环境")
async def retry_tool_environment(
    tool_id: int,
    body: ToolEnvironmentRetryIn,
    actor: Admin = Depends(get_current_admin),
    db: AsyncSession = Depends(get_db_session),
):
    tool = await _owned(db, tool_id, actor.id, lock=True)
    if tool.current_version != body.expected_version:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 版本已变化")
    version = await _version(db, tool)
    if version.environment_state == ToolEnvironmentState.READY or (not version.requirements and (version.environment_image is not None or version.verified)):
        fields = version_fields({}, version)
        fields, effect, approval, digest = _prepare(tool.kind, tool.name, fields)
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
    audit(db, "tool.environment_retried", actor_id=actor.id, target_id=tool.id)
    await db.commit()
    return api_response(data=await _callable_output(db, tool, actor.id), datetime_format=False)
