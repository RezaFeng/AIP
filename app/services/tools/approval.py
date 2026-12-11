import hashlib
import hmac
import json
import re
from collections.abc import Awaitable, Callable, Sequence, Set as AbstractSet
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunCallKind, RunEventType
from app.core.enums.tool import SessionApprovalMode, SessionApprovalScope, ToolEffect, ToolInvocationState
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.models.tool import RunTool, ToolInvocation, UserTool, UserToolVersion
from app.services.artifacts.store import resolve_owned_artifact_names
from app.services.auth.identity import audit
from app.services.runs.events import append_tool_event
from app.services.runs.interrupts import register_interrupt_handler
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences
from app.services.tools.user_tools import model_tool_name, tool_display_name

SessionGrantCandidateProvider = Callable[[AsyncSession, AgentRun, RunRuntimeSettings], Awaitable[dict[str, dict]]]
ApprovalActionBinder = Callable[[AsyncSession, str], Awaitable[dict[str, dict]]]
DenialRuleProvider = Callable[[AsyncSession, str], Awaitable[dict[str, tuple[ToolEffect, tuple[Any, ...]]]]]
ApprovalPreviewProvider = Callable[[dict], dict]


class ApprovalPolicyStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None: ...

    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool: ...


_SESSION_GRANT_PROVIDERS: dict[str, SessionGrantCandidateProvider] = {}
_APPROVAL_ACTION_BINDERS: dict[str, ApprovalActionBinder] = {}
_DENIAL_RULE_PROVIDERS: dict[str, DenialRuleProvider] = {}
_APPROVAL_POLICY_STORES: dict[str, ApprovalPolicyStore] = {}
_APPROVAL_PREVIEW_PROVIDERS: dict[str, ApprovalPreviewProvider] = {}


def register_approval_preview_provider(tool_name: str, provider: ApprovalPreviewProvider) -> None:
    _APPROVAL_PREVIEW_PROVIDERS[tool_name] = provider


def register_approval_policy_store(name: str, store: ApprovalPolicyStore) -> None:
    _APPROVAL_POLICY_STORES[name] = store


def unregister_approval_policy_store(name: str) -> None:
    _APPROVAL_POLICY_STORES.pop(name, None)


def register_session_grant_provider(name: str, provider: SessionGrantCandidateProvider) -> None:
    _SESSION_GRANT_PROVIDERS[name] = provider


def register_approval_action_binder(name: str, binder: ApprovalActionBinder) -> None:
    _APPROVAL_ACTION_BINDERS[name] = binder


def register_denial_rule_provider(name: str, provider: DenialRuleProvider) -> None:
    _DENIAL_RULE_PROVIDERS[name] = provider


async def _candidates(
    db: AsyncSession,
    run: AgentRun,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict[str, dict]:
    active = run_settings or RunRuntimeSettings()
    if run.require_mcp_approval or active.force_tool_approval:
        return {}
    result: dict[str, dict] = {}
    for provider in tuple(_SESSION_GRANT_PROVIDERS.values()):
        result.update(await provider(db, run, active))
    return result


async def _load_approval_policy_record(db: AsyncSession, run: AgentRun) -> tuple[str, str, dict | None, int] | None:
    for store_name, store in tuple(_APPROVAL_POLICY_STORES.items()):
        found = await store.read(db, run)
        if found is not None:
            scope_id, policy, version = found
            return store_name, scope_id, policy, version
    return None


async def _active_session_policy(
    db: AsyncSession,
    run: AgentRun,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict | None:
    active = run_settings or RunRuntimeSettings()
    record = await _load_approval_policy_record(db, run)
    if record is None:
        return None
    _, _, raw_policy, _ = record
    policy = raw_policy or {}
    if policy.get("mode") not in (SessionApprovalMode.ALLOW_TOOLS, SessionApprovalMode.ALLOW_ALL):
        return None
    if policy["mode"] == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all:
        return None
    return policy


def is_automation_auto_approved(
    run: AgentRun | None,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> bool:
    """判断自动化运行是否处于显式 auto_approve 且未触发全局强制审批硬红线。"""
    active = run_settings or RunRuntimeSettings()
    return (
        run is not None
        and run.automation_id is not None
        and run.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value
        and not run.require_mcp_approval
        and not active.force_tool_approval
    )


async def allowed_session_tools(
    db: AsyncSession,
    run: AgentRun,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict[str, dict]:
    active = run_settings or RunRuntimeSettings()
    if is_automation_auto_approved(run, run_settings=active):
        return await _candidates(db, run, run_settings=active)
    policy = await _active_session_policy(db, run, run_settings=active)
    if policy is None:
        return {}
    saved = policy.get("tools", [])
    return {name: token for name, token in (await _candidates(db, run, run_settings=active)).items() if token in saved}


async def is_session_tool_allowed(
    db: AsyncSession,
    run: AgentRun,
    tool_name: str,
    *,
    token: dict | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> bool:
    active = run_settings or RunRuntimeSettings()
    if run.require_mcp_approval or active.force_tool_approval:
        return False
    if is_automation_auto_approved(run, run_settings=active):
        resolved_token = token if token is not None else (await _candidates(db, run, run_settings=active)).get(tool_name)
        return resolved_token is not None
    policy = await _active_session_policy(db, run, run_settings=active)
    if policy is None:
        return False
    saved = policy.get("tools", [])
    if not saved:
        return False
    resolved_token = token if token is not None else (await _candidates(db, run, run_settings=active)).get(tool_name)
    return resolved_token is not None and resolved_token in saved


async def prepare_session_grant(
    db: AsyncSession,
    run: AgentRun,
    actions: list[dict],
    scope: SessionApprovalScope,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    if scope == SessionApprovalScope.ONCE:
        return {}
    active = run_settings or RunRuntimeSettings()
    record = await _load_approval_policy_record(db, run)
    if record is None:
        raise ValueError("当前运行没有可授权的活动会话")
    store_name, scope_id, raw_existing, current_version = record
    if scope == SessionApprovalScope.ALL and not active.session_allow_all:
        raise ValueError("部署不允许本对话全部允许")
    candidates = await _candidates(db, run, run_settings=active)
    names = {action["name"] for action in actions}
    if not actions or any(
        action["name"] not in candidates
        or any(action.get(key) != candidates[action["name"]][key] for key in ("connection_id", "remote_name") if key in candidates[action["name"]])
        for action in actions
    ):
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    if scope == SessionApprovalScope.TOOL and len(names) != 1:
        raise ValueError("本对话允许此工具仅接受同一工具的审批动作")
    selected = list(candidates.values()) if scope == SessionApprovalScope.ALL else [candidates[next(iter(names))]]
    existing = raw_existing or {}
    if existing.get("mode") == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all:
        existing = {}
    def _grant_token_key(item: dict) -> tuple:
        if item.get("connection_id") is not None or item.get("remote_name") is not None:
            return ("mcp", item.get("connection_id"), item.get("remote_name"))
        return ("script", item.get("tool_id"), item.get("tool_version"))

    merged = {_grant_token_key(item): item for item in existing.get("tools", [])}
    merged.update({_grant_token_key(item): item for item in selected})
    mode = (
        SessionApprovalMode.ALLOW_ALL
        if scope == SessionApprovalScope.ALL or existing.get("mode") == SessionApprovalMode.ALLOW_ALL
        else SessionApprovalMode.ALLOW_TOOLS
    )
    return {
        "store_name": store_name,
        "session_id": scope_id,
        "version": current_version,
        "policy": {
            "mode": mode,
            "tools": list(merged.values()),
        },
    }


async def save_session_grant(db: AsyncSession, run: AgentRun, grant: dict) -> None:
    store = _APPROVAL_POLICY_STORES.get(grant.get("store_name", ""))
    if store is None:
        raise RunConflictError("会话放行策略存储不可用")
    ok = await store.write(db, run, grant["session_id"], grant["version"], grant["policy"])
    if not ok:
        raise RunConflictError("会话放行策略已变化，请刷新后重试")
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.APPROVAL_POLICY_CHANGED,
            state=run.state,
            details={
                "mode": grant["policy"]["mode"],
                "tools": [
                    f"{item['connection_id']}:{item['remote_name']}"
                    if item.get("connection_id") is not None
                    else f"tool:{item.get('tool_id')}"
                    for item in grant["policy"]["tools"]
                ],
                "policy_version": grant["version"] + 1,
            },
        )
    )
    audit(db, "session.approval_policy_changed", actor_id=run.owner_id, target_id=None, subject=grant["session_id"])


def serialize_policy_tools(policy: dict | None) -> list[dict[str, Any]]:
    """将会话/自动化持久化审批策略中的工具条目规范化为统一字典列表。"""
    return [
        {
            "tool_id": item.get("connection_tool_id") or item.get("tool_id"),
            "connection_id": item.get("connection_id"),
            "remote_name": item.get("remote_name"),
            "name": str(item.get("name") or item.get("remote_name") or ""),
        }
        for item in (policy or {}).get("tools", [])
        if isinstance(item, dict)
    ]


def session_policy_output(holder: Any, *, run_settings: RunRuntimeSettings | None = None) -> dict:
    active = run_settings or RunRuntimeSettings()
    policy = holder.approval_policy or {}
    return {
        "mode": policy.get("mode", SessionApprovalMode.ASK),
        "version": holder.approval_policy_version,
        "tools": serialize_policy_tools(policy),
        "allow_all_available": active.session_allow_all and not active.force_tool_approval,
        "force_approval": active.force_tool_approval,
    }


def build_revoked_policy(current_policy: dict | None, tool_id: int | None = None) -> dict:
    remaining = (
        [item for item in (current_policy or {}).get("tools", []) if (item.get("connection_tool_id") or item.get("tool_id")) != tool_id]
        if tool_id
        else []
    )
    return {
        "mode": (current_policy or {}).get("mode", SessionApprovalMode.ALLOW_TOOLS) if remaining else SessionApprovalMode.ASK,
        "tools": remaining,
    }


def approval_preview(arguments: dict, *, tool_name: str | None = None) -> dict:
    if tool_name and tool_name in _APPROVAL_PREVIEW_PROVIDERS:
        try:
            custom = _APPROVAL_PREVIEW_PROVIDERS[tool_name](arguments)
            if isinstance(custom, dict) and custom:
                return custom
        except Exception:
            pass
    preview = {}
    for key, value in arguments.items():
        if key in {"count", "limit", "quantity", "offset", "page"} and type(value) is int and 0 <= value <= 1_000_000:
            preview[key] = value
        elif key in {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"} and isinstance(value, (str, int)):
            text = str(value)
            if re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", text):
                preview[key] = text
        elif key in {"ids", "order_ids", "record_ids"} and isinstance(value, list):
            preview[f"{key}_count"] = len(value)
        elif key == "url" and isinstance(value, str):
            try:
                parts = urlsplit(value)
                if parts.scheme in {"http", "https"} and parts.hostname:
                    preview["target_host"] = parts.hostname[:128]
            except ValueError:
                pass
    return preview


async def bind_actions(
    db: AsyncSession,
    run_id: str,
    checkpoint_id: str,
    actions: list[dict],
    *,
    secret_key: str = "change-me",
) -> list[dict]:
    script_rows = (
        await db.execute(
            select(UserTool, UserToolVersion)
            .join(RunTool, RunTool.tool_id == UserTool.id)
            .join(UserToolVersion, (UserToolVersion.tool_id == UserTool.id) & (UserToolVersion.version == RunTool.tool_version))
            .where(RunTool.run_id == run_id)
        )
    ).all()
    script_tools = {model_tool_name(tool): (tool, version) for tool, version in script_rows}
    external_bindings: dict[str, dict] = {}
    for binder in tuple(_APPROVAL_ACTION_BINDERS.values()):
        external_bindings.update(await binder(db, run_id))
    bound = []
    for index, action in enumerate(actions):
        item = dict(action)
        script_match = script_tools.get(action["name"])
        external_match = external_bindings.get(action["name"])
        if script_match:
            tool, version = script_match
            item["tool_id"] = tool.id
            item["tool_version"] = version.version
            item["content_hash"] = version.content_hash
            item["call_kind"] = RunCallKind.TOOL.value
            item["display_name"] = tool_display_name(tool)
        elif external_match:
            item.update(external_match)
        identity = json.dumps(
            [
                run_id,
                checkpoint_id,
                index,
                {key: value for key, value in item.items() if key not in {"preview", "action_id", "call_kind", "display_name"}},
            ],
            sort_keys=True,
        )
        item["action_id"] = hmac.new(secret_key.encode(), identity.encode(), hashlib.sha256).hexdigest()
        bound.append(item)
    return bound


async def _denial_context(db: AsyncSession, run_id: str):
    interrupts = (
        await db.scalars(
            select(RunInterrupt).where(
                RunInterrupt.run_id == run_id,
                RunInterrupt.kind == InterruptKind.TOOL_APPROVAL,
                RunInterrupt.state == InterruptState.RESOLVED,
            ),
        )
    ).all()
    denied = [
        action
        for item in interrupts
        for action, decision in zip((item.payload or {}).get("actions") or [], (item.resolution or {}).get("decisions") or [], strict=True)
        if decision == "reject"
    ]
    denial_rules: dict[str, tuple[ToolEffect, tuple[Any, ...]]] = {}
    if denied:
        for provider in tuple(_DENIAL_RULE_PROVIDERS.values()):
            denial_rules.update(await provider(db, run_id))
    return interrupts, denied, denial_rules


def _is_denied(name: str, denied: list[dict], rules: dict[str, tuple[ToolEffect, tuple[Any, ...]]]) -> bool:
    if any(action["name"] == name for action in denied):
        return True
    candidate = rules.get(name)
    if not denied or candidate is None:
        return False
    effect, identity = candidate
    if effect == ToolEffect.WRITE:
        return True
    if len(identity) == 2:
        conn_id, remote_name = identity
        return any(
            action.get("connection_id") == conn_id and action.get("remote_name") == remote_name
            for action in denied
        )
    return False


async def denied_tool_names(db: AsyncSession, run_id: str, names) -> set[str]:
    _, denied, rules = await _denial_context(db, run_id)
    return {name for name in names if _is_denied(name, denied, rules)}


async def denied_in_run(
    db: AsyncSession,
    run_id: str,
    name: str,
    call_id: str,
    arguments: dict,
    *,
    secret_key: str = "change-me",
) -> bool:
    _, denied, rules = await _denial_context(db, run_id)
    if _is_denied(name, denied, rules):
        return True
    digest = hmac.new(
        secret_key.encode(),
        json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode(),
        hashlib.sha256,
    ).hexdigest()
    return any(
        action.get("call_id") == call_id or (action.get("name") == name and action.get("arguments_hash") == digest)
        for action in denied
    )


def _approval_matches(actual: list[dict], saved: list[dict]) -> bool:
    return len(actual) == len(saved) and all(
        item.get("name") == item_saved.get("name")
        and item.get("arguments_hash") == item_saved.get("arguments_hash")
        and ("resource_id" not in item_saved or item.get("resource_id") == item_saved["resource_id"])
        and ("action_id" not in item_saved or item.get("action_id") == item_saved["action_id"])
        for item, item_saved in zip(actual, saved, strict=True)
    )


class ToolApprovalInterruptHandler:
    kind = InterruptKind.TOOL_APPROVAL

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
        *,
        secret_key: str,
    ) -> dict:
        actions = await bind_actions(db, run_id, checkpoint_id, raw_payload.get("actions") or [], secret_key=secret_key)
        if not actions or len(actions) > 20:
            raise ValueError("无效的审批动作列表")
        return {"actions": actions}

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "actions": payload.get("actions") or [],
        }

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        run_settings: RunRuntimeSettings,
    ) -> dict:
        actions = list((data.get("payload") or {}).get("actions") or [])
        for scope in (SessionApprovalScope.TOOL, SessionApprovalScope.ALL):
            try:
                await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
            except ValueError:
                continue
            data["allowed_scopes"].append(scope)
        resource_ids = [action.get("resource_id") for action in actions if action.get("resource_id") is not None]
        names_by_id = await resolve_owned_artifact_names(db, owner_id, resource_ids) if resource_ids else {}
        enriched_actions: list[dict] = []
        for action in actions:
            item = dict(action)
            resource_id = item.get("resource_id")
            if resource_id is not None and resource_id in names_by_id:
                item["resource_name"] = names_by_id[resource_id]
            enriched_actions.append(item)
        data["payload"] = {"actions": enriched_actions}
        return data

    async def validate_and_resolve(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        decision: str,
        *,
        decisions: list[dict] | None,
        answer: dict | None,
        scope: SessionApprovalScope,
        run_settings: RunRuntimeSettings,
    ) -> tuple[InterruptState, dict, dict, bool]:
        if decision == InterruptDecision.ANSWER or answer is not None:
            raise ValueError("工具审批不支持提交提问回答")
        if scope != SessionApprovalScope.ONCE and decision != InterruptDecision.APPROVE:
            raise ValueError("会话放行只能附带在明确批准本次全部动作的决定中")
        actions = list((interrupt.payload or {}).get("actions") or [])
        if decision == InterruptDecision.RESOLVE:
            if (
                not isinstance(decisions, list)
                or len(decisions) != len(actions)
                or any(
                    not isinstance(item, dict)
                    or set(item) != {"action_id", "decision"}
                    or item["action_id"] != action.get("action_id")
                    or not item["action_id"]
                    or item["decision"] not in {"approve", "reject", "stop"}
                    for item, action in zip(decisions, actions, strict=True)
                )
            ):
                raise ValueError("逐项决定必须完整且按动作 ID 与顺序绑定")
            resolved = [item["decision"] for item in decisions]
        else:
            if decisions is not None:
                raise ValueError("只有 resolve 可以携带逐项决定")
            resolved = ["approve" if decision == InterruptDecision.APPROVE else "reject"] * len(actions)
        stop = decision in {InterruptDecision.REJECT, InterruptDecision.STOP} or "stop" in resolved
        next_state = InterruptState.CANCELLED if stop else InterruptState.RESOLVED
        grant = await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
        resolution = {
            "decision": decision,
            "decisions": resolved,
            "scope": str(scope),
        }
        return next_state, resolution, grant, stop

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        await save_session_grant(db, run, grant)

    async def verify_checkpoint(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        checkpoint_id: str,
        kind: InterruptKind,
        raw_payload: dict,
        *,
        interrupt_allowed_names: AbstractSet[str],
        secret_key: str,
    ) -> bool:
        if kind != InterruptKind.TOOL_APPROVAL:
            return False
        actions = await bind_actions(db, run.id, checkpoint_id, raw_payload.get("actions") or [], secret_key=secret_key)
        saved_actions = list((interrupt.payload or {}).get("actions") or [])
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and _approval_matches(actions, saved_actions)
            and all(action["name"] in interrupt_allowed_names for action in actions)
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        actions = list((interrupt.payload or {}).get("actions") or [])
        decisions = list((interrupt.resolution or {}).get("decisions") or [])
        for index, (action, decision) in enumerate(zip(actions, decisions, strict=True)):
            if decision == "reject":
                raw_kind = action.get("call_kind")
                parsed_kind = RunCallKind(raw_kind) if raw_kind in set(RunCallKind) else None
                raw_display = action.get("display_name")
                display_name = raw_display if isinstance(raw_display, str) and raw_display else None
                await append_tool_event(
                    db,
                    run.id,
                    lease_token,
                    RunEventType.TOOL_FAILED,
                    str(uuid5(NAMESPACE_URL, f"{run.id}:{action.get('call_id', action.get('action_id', index))}")),
                    action["name"],
                    failure_code=RunCallFailure.USER_REJECTED,
                    call_kind=parsed_kind,
                    display_name=display_name,
                )


async def has_unverified_write_invocations(db: AsyncSession, run_ids: Sequence[str]) -> bool:
    """检查给定运行集合中是否存在已完成/未知/执行中的写操作调用（兼容 099 后 MCP 与用户脚本工具）。"""
    if not run_ids:
        return False

    unknown = await db.scalar(
        select(AgentRunEvent.id)
        .where(
            AgentRunEvent.run_id.in_(run_ids),
            AgentRunEvent.event_type == RunEventType.TOOL_FAILED,
            AgentRunEvent.failure_code == RunCallFailure.RESULT_UNKNOWN,
        )
        .limit(1)
    )
    if unknown is not None:
        return True
    active_states = (ToolInvocationState.COMPLETED, ToolInvocationState.UNKNOWN, ToolInvocationState.RUNNING)
    script_write = await db.scalar(
        select(ToolInvocation.id)
        .join(
            UserToolVersion,
            (UserToolVersion.tool_id == ToolInvocation.tool_id) & (UserToolVersion.version == ToolInvocation.tool_version),
        )
        .where(
            ToolInvocation.run_id.in_(run_ids),
            ToolInvocation.state.in_(active_states),
            UserToolVersion.effect == ToolEffect.WRITE,
        )
        .limit(1)
    )
    if script_write is not None:
        return True
    mcp_unknown = await db.scalar(
        select(ToolInvocation.id)
        .where(
            ToolInvocation.run_id.in_(run_ids),
            ToolInvocation.tool_id.is_(None),
            ToolInvocation.state == ToolInvocationState.UNKNOWN,
        )
        .limit(1)
    )
    return mcp_unknown is not None


def register_tool_approval_interrupt_handler() -> None:
    register_interrupt_handler(ToolApprovalInterruptHandler())


register_tool_approval_interrupt_handler()
