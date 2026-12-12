from collections.abc import Awaitable, Callable, Set as AbstractSet
from contextlib import suppress
import re
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunCallKind, RunEventType
from app.core.enums.tool import SessionApprovalMode, SessionApprovalScope
from app.core.settings import RunRuntimeSettings
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.services.artifacts.store import resolve_owned_artifact_names
from app.services.auth.identity import audit
from app.services.runs.events import append_tool_event
from app.services.runs.interrupts import register_interrupt_handler
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences

_GrantFn = Callable[[AsyncSession, AgentRun, RunRuntimeSettings], Awaitable[dict[str, dict]]]
_Settings = RunRuntimeSettings | None
_SESSION_GRANT_PROVIDERS: dict[str, _GrantFn] = {}
_APPROVAL_POLICY_STORES: dict[str, "ApprovalPolicyStore"] = {}
_APPROVAL_PREVIEW_PROVIDERS: dict[str, Callable[[dict], dict]] = {}

class ApprovalPolicyStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None: ...
    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool: ...

def register_approval_preview_provider(tool_name: str, provider: Callable[[dict], dict]) -> None: _APPROVAL_PREVIEW_PROVIDERS[tool_name] = provider
def register_approval_policy_store(name: str, store: ApprovalPolicyStore) -> None: _APPROVAL_POLICY_STORES[name] = store
def unregister_approval_policy_store(name: str) -> None: _APPROVAL_POLICY_STORES.pop(name, None)
def register_session_grant_provider(name: str, provider: _GrantFn) -> None: _SESSION_GRANT_PROVIDERS[name] = provider

def _grant_key(i: dict) -> tuple[Any, ...]:
    cid, rname = i.get("connection_id"), i.get("remote_name")
    return ("mcp", cid, rname) if (cid is not None or rname is not None) else ("script", i.get("tool_id"), i.get("tool_version"))
async def _candidates(db: AsyncSession, run: AgentRun, active: RunRuntimeSettings) -> dict[str, dict]:
    if run.require_mcp_approval or active.force_tool_approval:
        return {}
    out: dict[str, dict] = {}
    for fn in tuple(_SESSION_GRANT_PROVIDERS.values()):
        out.update(await fn(db, run, active))
    return out
async def _load_policy(db: AsyncSession, run: AgentRun) -> tuple[str, str, dict | None, int] | None:
    for name, store in tuple(_APPROVAL_POLICY_STORES.items()):
        if (found := await store.read(db, run)) is not None:
            return name, found[0], found[1], found[2]
    return None

def is_automation_auto_approved(run: AgentRun | None, *, run_settings: _Settings = None) -> bool:
    active = run_settings or RunRuntimeSettings()
    return bool(run and run.automation_id is not None and not run.require_mcp_approval and not active.force_tool_approval
                and run.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value)

async def allowed_session_tools(db: AsyncSession, run: AgentRun, *, run_settings: _Settings = None) -> dict[str, dict]:
    active = run_settings or RunRuntimeSettings()
    candidates = await _candidates(db, run, active)
    if is_automation_auto_approved(run, run_settings=active):
        return candidates
    policy = ((await _load_policy(db, run)) or (None, None, None, 0))[2] or {}
    mode = policy.get("mode")
    if mode not in (SessionApprovalMode.ALLOW_TOOLS, SessionApprovalMode.ALLOW_ALL) or (mode == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all):
        return {}
    saved = list(policy.get("tools") or ())
    return {name: token for name, token in candidates.items() if token in saved}

async def is_session_tool_allowed(db: AsyncSession, run: AgentRun, tool_name: str, *, token: dict | None = None, run_settings: _Settings = None) -> bool:
    allowed = await allowed_session_tools(db, run, run_settings=run_settings)
    return (allowed.get(tool_name) == token) if token is not None else (tool_name in allowed)

async def prepare_session_grant(db: AsyncSession, run: AgentRun, actions: list[dict], scope: SessionApprovalScope, *, run_settings: _Settings = None) -> dict:
    if scope == SessionApprovalScope.ONCE:
        return {}
    active = run_settings or RunRuntimeSettings()
    if (record := await _load_policy(db, run)) is None:
        raise ValueError("当前运行没有可授权的活动会话")
    store_name, scope_id, raw_existing, version = record
    if scope == SessionApprovalScope.ALL and not active.session_allow_all:
        raise ValueError("部署不允许本对话全部允许")
    candidates, names = await _candidates(db, run, active), {a["name"] for a in actions if isinstance(a.get("name"), str)}
    if not actions or not names or any(a.get("name") not in candidates for a in actions):
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    if scope == SessionApprovalScope.TOOL and len(names) != 1:
        raise ValueError("本对话允许此工具仅接受同一工具的审批动作")
    selected = list(candidates.values()) if scope == SessionApprovalScope.ALL else [candidates[next(iter(names))]]
    existing = {} if (raw_existing or {}).get("mode") == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all else (raw_existing or {})
    merged = {_grant_key(item): item for item in (*existing.get("tools", ()), *selected)}
    is_all = scope == SessionApprovalScope.ALL or existing.get("mode") == SessionApprovalMode.ALLOW_ALL
    policy = {"mode": SessionApprovalMode.ALLOW_ALL if is_all else SessionApprovalMode.ALLOW_TOOLS, "tools": list(merged.values())}
    return {"store_name": store_name, "session_id": scope_id, "version": version, "policy": policy}

async def save_session_grant(db: AsyncSession, run: AgentRun, grant: dict) -> None:
    if (store := _APPROVAL_POLICY_STORES.get(grant.get("store_name", ""))) is None:
        raise RunConflictError("会话放行策略存储不可用")
    if not await store.write(db, run, grant["session_id"], grant["version"], grant["policy"]):
        raise RunConflictError("会话放行策略已变化，请刷新后重试")
    seq, tools = await allocate_event_sequences(db, run.id, 1), grant["policy"]["tools"]
    tools_desc = [f"{i['connection_id']}:{i['remote_name']}" if i.get("connection_id") is not None else f"tool:{i.get('tool_id')}" for i in tools]
    details = {"mode": grant["policy"]["mode"], "tools": tools_desc, "policy_version": grant["version"] + 1}
    db.add(AgentRunEvent(run_id=run.id, sequence=seq, protocol_version=1, event_type=RunEventType.APPROVAL_POLICY_CHANGED, state=run.state, details=details))
    audit(db, "session.approval_policy_changed", actor_id=run.owner_id, target_id=None, subject=grant["session_id"])

async def revoke_session_tool_grant(db: AsyncSession, run: AgentRun, tool_name: str, *, run_settings: _Settings = None) -> bool:
    if (record := await _load_policy(db, run)) is None or (store := _APPROVAL_POLICY_STORES.get(record[0])) is None:
        return False
    token = (await _candidates(db, run, run_settings or RunRuntimeSettings())).get(tool_name)
    saved = list((record[2] or {}).get("tools") or ())
    left = [i for i in saved if _grant_key(i) != _grant_key(token)] if token is not None else saved
    if len(left) == len(saved):
        return False
    return await store.write(db, run, record[1], record[3], {"mode": SessionApprovalMode.ALLOW_TOOLS if left else SessionApprovalMode.ASK, "tools": left})

def serialize_policy_tools(policy: dict | None) -> list[dict[str, Any]]:
    return [{"tool_id": i.get("connection_tool_id") or i.get("tool_id"), "connection_id": i.get("connection_id"),
             "remote_name": i.get("remote_name"), "name": str(i.get("name") or i.get("remote_name") or "")}
            for i in (policy or {}).get("tools", ()) if isinstance(i, dict)]
def session_policy_output(holder: Any, *, run_settings: _Settings = None) -> dict:
    active, policy = run_settings or RunRuntimeSettings(), holder.approval_policy or {}
    return {"mode": policy.get("mode", SessionApprovalMode.ASK), "version": holder.approval_policy_version, "tools": serialize_policy_tools(policy),
            "allow_all_available": active.session_allow_all and not active.force_tool_approval, "force_approval": active.force_tool_approval}
def build_revoked_policy(current_policy: dict | None, tool_id: int | None = None) -> dict:
    remaining = [i for i in (current_policy or {}).get("tools", ()) if (i.get("connection_tool_id") or i.get("tool_id")) != tool_id] if tool_id else []
    return {"mode": (current_policy or {}).get("mode", SessionApprovalMode.ALLOW_TOOLS) if remaining else SessionApprovalMode.ASK, "tools": remaining}
def approval_preview(arguments: dict, *, tool_name: str | None = None) -> dict:
    if tool_name and tool_name in _APPROVAL_PREVIEW_PROVIDERS:
        with suppress(Exception):
            if isinstance(custom := _APPROVAL_PREVIEW_PROVIDERS[tool_name](arguments), dict) and custom:
                return custom
    preview, id_keys = {}, {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"}
    for k, v in arguments.items():
        if k in {"count", "limit", "quantity", "offset", "page"} and type(v) is int and 0 <= v <= 1_000_000:
            preview[k] = v
        elif k in id_keys and isinstance(v, (str, int)) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", str(v)):
            preview[k] = str(v)
        elif k in {"ids", "order_ids", "record_ids"} and isinstance(v, list):
            preview[f"{k}_count"] = len(v)
        elif k == "url" and isinstance(v, str):
            with suppress(ValueError):
                if (parts := urlsplit(v)).scheme in {"http", "https"} and parts.hostname:
                    preview["target_host"] = parts.hostname[:128]
    return preview

def _normalize_actions(raw_actions: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_actions, list) or not raw_actions or len(raw_actions) > 20:
        raise ValueError("无效的审批动作列表")
    out: list[dict[str, Any]] = []
    for raw in raw_actions:
        if not isinstance(raw, dict) or not (isinstance(raw.get("name"), str) and raw["name"]) or not (isinstance(raw.get("call_id"), str) and raw["call_id"]):
            raise ValueError("审批动作缺少有效的工具名称或调用 ID")
        extra = {k: raw[k] for k in ("preview", "display_name", "call_kind", "resource_id", "connection_id", "remote_name") if raw.get(k) is not None}
        out.append({"name": raw["name"], "call_id": raw["call_id"], **extra})
    return out

class ToolApprovalInterruptHandler:
    kind = InterruptKind.TOOL_APPROVAL
    async def prepare_payload(self, _db: AsyncSession, _run_id: str, _checkpoint_id: str, raw_payload: dict) -> dict:
        return {"actions": _normalize_actions(raw_payload.get("actions"))}
    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {"version": 1, "kind": self.kind.value, "interrupt_id": interrupt_id, "expires_at": expires_at, "actions": payload.get("actions") or []}
    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict:
        actions = list((data.get("payload") or {}).get("actions") or [])
        for scope in (SessionApprovalScope.TOOL, SessionApprovalScope.ALL):
            with suppress(ValueError):
                await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
                data["allowed_scopes"].append(scope)
        rids = [a["resource_id"] for a in actions if a.get("resource_id") is not None]
        names = await resolve_owned_artifact_names(db, owner_id, rids) if rids else {}
        data["payload"] = {"actions": [{**a, "resource_name": names[a["resource_id"]]} if a.get("resource_id") in names else dict(a) for a in actions]}
        return data
    async def validate_and_resolve(
        self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, decision: str, *,
        decisions: list[dict] | None, answer: dict | None, scope: SessionApprovalScope, run_settings: RunRuntimeSettings,
    ) -> tuple[InterruptState, dict, dict, bool]:
        if decision == InterruptDecision.ANSWER or answer is not None:
            raise ValueError("工具审批不支持提交提问回答")
        if scope != SessionApprovalScope.ONCE and decision != InterruptDecision.APPROVE:
            raise ValueError("会话放行只能附带在明确批准本次全部动作的决定中")
        actions, valid_dec = list((interrupt.payload or {}).get("actions") or []), {"approve", "reject", "stop"}
        if decision == InterruptDecision.RESOLVE:
            if not (isinstance(decisions, list) and len(decisions) == len(actions) and all(
                isinstance(i, dict) and set(i) == {"call_id", "decision"} and i["call_id"] == a.get("call_id") and i["decision"] in valid_dec
                for i, a in zip(decisions, actions, strict=True)
            )):
                raise ValueError("逐项决定必须完整且按调用 ID 与顺序绑定")
            resolved = [i["decision"] for i in decisions]
        elif decisions is not None:
            raise ValueError("只有 resolve 可以携带逐项决定")
        else:
            resolved = ["approve" if decision == InterruptDecision.APPROVE else "reject"] * len(actions)
        stop = decision in {InterruptDecision.REJECT, InterruptDecision.STOP} or "stop" in resolved
        grant = await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
        return (InterruptState.CANCELLED if stop else InterruptState.RESOLVED), {"decision": decision, "decisions": resolved, "scope": str(scope)}, grant, stop
    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None: await save_session_grant(db, run, grant)
    async def verify_checkpoint(
        self, _db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, checkpoint_id: str,
        kind: InterruptKind, raw_payload: dict, *, interrupt_allowed_names: AbstractSet[str],
    ) -> bool:
        if (kind != self.kind or interrupt.state != InterruptState.RESOLVED or interrupt.owner_id != run.owner_id
                or interrupt.run_id != run.id or interrupt.checkpoint_id != checkpoint_id or checkpoint_id != run.checkpoint_id):
            return False
        with suppress(ValueError):
            actual, saved = _normalize_actions(raw_payload.get("actions")), list((interrupt.payload or {}).get("actions") or [])
            return len(actual) == len(saved) and all(
                a["call_id"] == s.get("call_id") and a["name"] == s.get("name") and a["name"] in interrupt_allowed_names
                for a, s in zip(actual, saved, strict=True))
        return False
    async def before_resume(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, *, lease_token: str) -> None:
        actions, decisions = (interrupt.payload or {}).get("actions") or (), (interrupt.resolution or {}).get("decisions") or ()
        for idx, (action, dec) in enumerate(zip(actions, decisions, strict=True)):
            if dec == "reject":
                rk, rd = action.get("call_kind"), action.get("display_name")
                cid = str(uuid5(NAMESPACE_URL, f"{run.id}:{action.get('call_id', idx)}"))
                ck = RunCallKind(rk) if rk in set(RunCallKind) else None
                await append_tool_event(db, run.id, lease_token, RunEventType.TOOL_FAILED, cid, action["name"],
                                        failure_code=RunCallFailure.USER_REJECTED, call_kind=ck, display_name=rd if isinstance(rd, str) and rd else None)
def register_tool_approval_interrupt_handler() -> None: register_interrupt_handler(ToolApprovalInterruptHandler())
register_tool_approval_interrupt_handler()
