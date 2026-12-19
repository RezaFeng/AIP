from collections.abc import Awaitable, Callable, Mapping, Set as AbstractSet
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any, Protocol
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType
from app.core.enums.tool import SessionApprovalMode, SessionApprovalScope
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.services.artifacts.store import resolve_owned_artifact_names
from app.services.auth.identity import audit
from app.services.runs.interrupts import register_interrupt_handler
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences
from app.services.tools.authorization import resolve_run_policy_facts

LARGE_ARGS_REF_THRESHOLD_BYTES = 16_384
SESSION_GRANT_SCHEMA_VERSION = 2
DEFAULT_ACTION_APPROVAL_TTL_SECONDS = 24 * 3600
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _canonical_json_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _canonical_json_value(value[k]) for k in sorted(value.keys(), key=lambda x: str(x))}
    if isinstance(value, (list, tuple)):
        return [_canonical_json_value(item) for item in value]
    return value


def canonicalize_tool_arguments(args: Mapping[str, Any] | None) -> tuple[dict[str, Any], str, int]:
    """将工具入参规范化为确定性字典，并返回 `(normalized_args, sha256_hex, utf8_byte_size)`。"""
    normalized = _canonical_json_value(args if isinstance(args, Mapping) else {})
    assert isinstance(normalized, dict)
    encoded = json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return normalized, hashlib.sha256(encoded).hexdigest(), len(encoded)


def build_action_binding_payload(
    spec: Any | None,
    *,
    principal: ExecutionPrincipal,
    args: Mapping[str, Any] | None,
    tool_name: str | None = None,
    expires_at: str | datetime | None = None,
    ttl_seconds: int | None = DEFAULT_ACTION_APPROVAL_TTL_SECONDS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """为单次人工审批动作生成完整的不可篡改绑定载荷（大参数仅保存受控引用与 SHA-256 摘要，并默认填充明确 expires_at）。"""
    _, args_digest, args_bytes = canonicalize_tool_arguments(args)
    canonical_name = str(spec.name if spec is not None else (tool_name or "")).strip()
    call_kind = str(spec.call_kind.value if spec is not None else "tool")
    binding = spec.binding if spec is not None else None
    decision = spec.decision if spec is not None else None
    resource_type = binding.resource_type if binding is not None else None
    resource_id = binding.resource_id if binding is not None else None
    binding_version = (
        binding.binding_version
        if (binding is not None and binding.binding_version)
        else f"{resource_type or 'builtin'}:{canonical_name}:v1"
    )
    credential_ref = (
        binding.credential_ref
        if (binding is not None and binding.credential_ref is not None)
        else f"principal:{principal.effective_principal_id}"
    )
    policy_version = decision.policy_version if decision is not None else "v1"
    scope = principal.resource_scope
    action_scope = (
        f"{scope.scope_kind}:{scope.space_id or scope.project_id or scope.automation_id or scope.parent_run_id or principal.run_owner_id}"
    )
    if isinstance(expires_at, datetime):
        resolved_expires_at = expires_at.isoformat()
    elif isinstance(expires_at, str) and expires_at.strip():
        resolved_expires_at = expires_at.strip()
    else:
        effective_ttl = DEFAULT_ACTION_APPROVAL_TTL_SECONDS if ttl_seconds is None else int(ttl_seconds)
        if effective_ttl <= 0:
            raise ValueError("审批动作绑定有效期 ttl_seconds 必须为正整数")
        base_now = now if now is not None else shanghai_now()
        resolved_expires_at = (base_now + timedelta(seconds=effective_ttl)).isoformat()
    payload: dict[str, Any] = {
        "version": 1,
        "tool_name": canonical_name,
        "tool_identity": f"{call_kind}:{canonical_name}",
        "binding_version": binding_version,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "tenant_id": principal.tenant_id,
        "principal_fingerprint": principal.fingerprint(),
        "credential_ref": credential_ref,
        "action_scope": action_scope,
        "policy_version": policy_version,
        "args_digest": args_digest,
        "args_bytes": args_bytes,
        "args_ref": f"sha256:{args_digest}",
        "expires_at": resolved_expires_at,
    }
    return payload


@dataclass(frozen=True, slots=True)
class ApprovedActionEvidence:
    """单次人工批准绑定的不可变执行证据。"""

    interrupt_id: str
    call_id: str
    tool_name: str
    binding_version: str
    resource_type: str | None
    resource_id: str | None
    tenant_id: int
    principal_fingerprint: str
    credential_ref: str | None
    action_scope: str
    policy_version: str
    args_digest: str
    expires_at: str | None = None

    @classmethod
    def from_binding_dict(cls, interrupt_id: str, call_id: str, raw: Any) -> "ApprovedActionEvidence | None":
        if not isinstance(raw, Mapping):
            return None
        tool_name = raw.get("tool_name")
        binding_version = raw.get("binding_version")
        tenant_id = raw.get("tenant_id")
        principal_fp = raw.get("principal_fingerprint")
        action_scope = raw.get("action_scope")
        args_digest = raw.get("args_digest")
        if (
            not isinstance(tool_name, str)
            or not tool_name.strip()
            or not isinstance(binding_version, str)
            or not binding_version.strip()
            or isinstance(tenant_id, bool)
            or not isinstance(tenant_id, int)
            or not isinstance(principal_fp, str)
            or not principal_fp.strip()
            or not isinstance(action_scope, str)
            or not action_scope.strip()
            or not isinstance(args_digest, str)
            or len(args_digest.strip()) != 64
        ):
            return None
        return cls(
            interrupt_id=str(interrupt_id),
            call_id=str(call_id),
            tool_name=tool_name.strip(),
            binding_version=binding_version.strip(),
            resource_type=str(raw["resource_type"]) if raw.get("resource_type") is not None else None,
            resource_id=str(raw["resource_id"]) if raw.get("resource_id") is not None else None,
            tenant_id=int(tenant_id),
            principal_fingerprint=principal_fp.strip(),
            credential_ref=str(raw["credential_ref"]) if raw.get("credential_ref") is not None else None,
            action_scope=action_scope.strip(),
            policy_version=str(raw.get("policy_version") or "v1"),
            args_digest=args_digest.strip(),
            expires_at=str(raw["expires_at"]) if raw.get("expires_at") is not None else None,
        )


def verify_action_approval_evidence(
    evidence: ApprovedActionEvidence,
    *,
    spec: Any | None,
    principal: ExecutionPrincipal,
    args_digest: str,
    now: datetime | None = None,
) -> bool:
    """将人工批准证据与当前实时工具绑定、执行主体和规范化参数摘要做精确核对。"""
    if evidence.tenant_id != principal.tenant_id:
        return False
    if evidence.principal_fingerprint != principal.fingerprint():
        return False
    if evidence.args_digest != args_digest:
        return False
    scope = principal.resource_scope
    expected_scope = (
        f"{scope.scope_kind}:{scope.space_id or scope.project_id or scope.automation_id or scope.parent_run_id or principal.run_owner_id}"
    )
    if evidence.action_scope != expected_scope:
        return False
    if spec is not None:
        if evidence.tool_name != spec.name:
            return False
        live_binding = spec.binding
        expected_bver = live_binding.binding_version or f"{live_binding.resource_type or 'builtin'}:{spec.name}:v1"
        if evidence.binding_version != expected_bver:
            return False
        if evidence.resource_type != live_binding.resource_type or evidence.resource_id != live_binding.resource_id:
            return False
        expected_cred = live_binding.credential_ref if live_binding.credential_ref is not None else f"principal:{principal.effective_principal_id}"
        if evidence.credential_ref != expected_cred:
            return False
    if evidence.expires_at is None or not evidence.expires_at.strip():
        return False
    try:
        raw_exp = evidence.expires_at.strip()
        exp_str = raw_exp[:-1] + "+00:00" if raw_exp.endswith(("Z", "z")) else raw_exp
        exp_dt = datetime.fromisoformat(exp_str)
        cur = now if now is not None else shanghai_now()
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=_SHANGHAI_TZ)
        if cur.tzinfo is None:
            cur = cur.replace(tzinfo=_SHANGHAI_TZ)
        if exp_dt <= cur:
            return False
    except ValueError:
        return False
    return True

_GrantFn = Callable[[AsyncSession, AgentRun, RunRuntimeSettings], Awaitable[dict[str, dict]]]
_Settings = RunRuntimeSettings | None
_SESSION_GRANT_PROVIDERS: dict[str, _GrantFn] = {}
_APPROVAL_POLICY_STORES: dict[str, "ApprovalPolicyStore"] = {}
_APPROVAL_PREVIEW_PROVIDERS: dict[str, Callable[[dict], dict]] = {}
_APPROVAL_REGISTRIES_FROZEN: bool = False


def _ensure_approval_registries_mutable() -> None:
    if _APPROVAL_REGISTRIES_FROZEN:
        raise RuntimeError("审批注册表已冻结，禁止在运行时修改")


def freeze_approval_registries() -> None:
    """冻结审批域全局注册表（启动装配完成后调用）。"""
    global _APPROVAL_REGISTRIES_FROZEN
    _APPROVAL_REGISTRIES_FROZEN = True


def unfreeze_approval_registries() -> None:
    """解冻审批域全局注册表（仅供受控测试夹具重置使用）。"""
    global _APPROVAL_REGISTRIES_FROZEN
    _APPROVAL_REGISTRIES_FROZEN = False


def is_approval_registries_frozen() -> bool:
    return _APPROVAL_REGISTRIES_FROZEN


class ApprovalPolicyStore(Protocol):
    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None: ...
    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool: ...


def register_approval_preview_provider(tool_name: str, provider: Callable[[dict], dict]) -> None:
    _ensure_approval_registries_mutable()
    _APPROVAL_PREVIEW_PROVIDERS[tool_name] = provider


def register_approval_policy_store(name: str, store: ApprovalPolicyStore) -> None:
    _ensure_approval_registries_mutable()
    _APPROVAL_POLICY_STORES[name] = store


def unregister_approval_policy_store(name: str) -> None:
    _ensure_approval_registries_mutable()
    _APPROVAL_POLICY_STORES.pop(name, None)


def register_session_grant_provider(name: str, provider: _GrantFn) -> None:
    _ensure_approval_registries_mutable()
    _SESSION_GRANT_PROVIDERS[name] = provider


def _grant_key(i: dict) -> tuple[Any, ...]:
    return (
        i.get("resource_type") or "mcp",
        i.get("resource_id") if i.get("resource_id") is not None else i.get("connection_id"),
        i.get("tool_name") or i.get("remote_name"),
    )


def _is_valid_v2_session_grant(item: Any) -> bool:
    """校验持久化会话放行记录是否具备完整的显式工具版本、主体、资源与边界绑定（拒绝缺字段旧证据）。"""
    if not isinstance(item, Mapping):
        return False
    if item.get("grant_schema_version") != SESSION_GRANT_SCHEMA_VERSION:
        return False
    boundary = item.get("boundary")
    return bool(
        isinstance(item.get("tool_name"), str)
        and item["tool_name"].strip()
        and isinstance(item.get("binding_version"), str)
        and item["binding_version"].strip()
        and isinstance(item.get("principal_fingerprint"), str)
        and item["principal_fingerprint"].strip()
        and isinstance(item.get("resource_type"), str)
        and item["resource_type"].strip()
        and item.get("resource_id") is not None
        and not isinstance(item.get("tenant_id"), bool)
        and isinstance(item.get("tenant_id"), int)
        and isinstance(boundary, Mapping)
        and isinstance(boundary.get("scope_kind"), str)
    )


def _session_grant_matches_candidate(saved_item: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    """严格按规范化工具名、绑定版本、主体指纹、租户、凭据引用、资源与边界匹配，禁止按展示名/别名单独放行。"""
    if not _is_valid_v2_session_grant(saved_item) or not _is_valid_v2_session_grant(candidate):
        return False
    keys = (
        "grant_schema_version",
        "tool_name",
        "binding_version",
        "resource_type",
        "resource_id",
        "tenant_id",
        "principal_fingerprint",
        "credential_ref",
        "boundary",
    )
    return all(saved_item.get(k) == candidate.get(k) for k in keys)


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
    return bool(
        run
        and run.automation_id is not None
        and not run.require_mcp_approval
        and not active.force_tool_approval
        and run.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value
    )


async def allowed_session_tools(db: AsyncSession, run: AgentRun, *, run_settings: _Settings = None) -> dict[str, dict]:
    active = run_settings or RunRuntimeSettings()
    candidates = await _candidates(db, run, active)
    if is_automation_auto_approved(run, run_settings=active):
        return candidates
    policy = ((await _load_policy(db, run)) or (None, None, None, 0))[2] or {}
    mode = policy.get("mode")
    if mode not in (SessionApprovalMode.ALLOW_TOOLS, SessionApprovalMode.ALLOW_ALL) or (
        mode == SessionApprovalMode.ALLOW_ALL and (run.space_id is not None or not active.session_allow_all)
    ):
        return {}
    saved = [item for item in (policy.get("tools") or ()) if _is_valid_v2_session_grant(item)]
    return {
        name: token
        for name, token in candidates.items()
        if any(_session_grant_matches_candidate(item, token) for item in saved)
    }


async def is_session_tool_allowed(db: AsyncSession, run: AgentRun, tool_name: str, *, token: dict | None = None, run_settings: _Settings = None) -> bool:
    allowed = await allowed_session_tools(db, run, run_settings=run_settings)
    if tool_name not in allowed:
        return False
    return _session_grant_matches_candidate(allowed[tool_name], token) if token is not None else True


async def prepare_session_grant(db: AsyncSession, run: AgentRun, actions: list[dict], scope: SessionApprovalScope, *, run_settings: _Settings = None) -> dict:
    if scope == SessionApprovalScope.ONCE:
        return {}
    active = run_settings or RunRuntimeSettings()
    if (record := await _load_policy(db, run)) is None:
        raise ValueError("当前运行没有可授权的活动会话")
    store_name, scope_id, raw_existing, version = record
    if scope == SessionApprovalScope.ALL and (run.space_id is not None or not active.session_allow_all):
        raise ValueError("协作空间任务不允许全部允许" if run.space_id is not None else "部署不允许本对话全部允许")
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
    tools_desc = [f"{i['connection_id']}:{i['remote_name']}" for i in tools if i.get("connection_id") is not None]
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
    return [
        {
            "tool_id": i.get("connection_tool_id"),
            "tool_version": i.get("connection_version"),
            "connection_id": i.get("connection_id"),
            "remote_name": i.get("remote_name"),
            "name": str(i.get("name") or i.get("remote_name") or ""),
        }
        for i in (policy or {}).get("tools", ())
        if isinstance(i, dict)
    ]


def session_policy_output(holder: Any, *, run_settings: _Settings = None) -> dict:
    active, policy = run_settings or RunRuntimeSettings(), holder.approval_policy or {}
    return {
        "mode": policy.get("mode", SessionApprovalMode.ASK),
        "version": holder.approval_policy_version,
        "tools": serialize_policy_tools(policy),
        "allow_all_available": active.session_allow_all and not active.force_tool_approval,
        "force_approval": active.force_tool_approval,
    }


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
        extra = {
            k: raw[k]
            for k in ("preview", "display_name", "call_kind", "resource_id", "connection_id", "remote_name", "binding", "action_id")
            if raw.get(k) is not None
        }
        out.append({"name": raw["name"], "call_id": raw["call_id"], **extra})
    return out


class ToolApprovalInterruptHandler:
    kind = InterruptKind.TOOL_APPROVAL

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        return {"actions": _normalize_actions(raw_payload.get("actions"))}

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {"version": 1, "kind": self.kind.value, "interrupt_id": interrupt_id, "expires_at": expires_at, "actions": payload.get("actions") or []}

    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict:
        actions = list((data.get("payload") or {}).get("actions") or [])
        candidate_scopes = (SessionApprovalScope.TOOL,) if run.space_id is not None else (SessionApprovalScope.TOOL, SessionApprovalScope.ALL)
        for scope in candidate_scopes:
            with suppress(ValueError):
                await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
                data["allowed_scopes"].append(scope)
        rids = [a["resource_id"] for a in actions if a.get("resource_id") is not None]
        names = await resolve_owned_artifact_names(db, owner_id, rids) if rids else {}
        data["payload"] = {"actions": [{**a, "resource_name": names[a["resource_id"]]} if a.get("resource_id") in names else dict(a) for a in actions]}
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
        actions, valid_dec = list((interrupt.payload or {}).get("actions") or []), {"approve", "reject", "stop"}
        if decision == InterruptDecision.RESOLVE:
            if not (
                isinstance(decisions, list)
                and len(decisions) == len(actions)
                and all(
                    isinstance(i, dict) and set(i) == {"call_id", "decision"} and i["call_id"] == a.get("call_id") and i["decision"] in valid_dec
                    for i, a in zip(decisions, actions, strict=True)
                )
            ):
                raise ValueError("逐项决定必须完整且按调用 ID 与顺序绑定")
            resolved = [i["decision"] for i in decisions]
        elif decisions is not None:
            raise ValueError("只有 resolve 可以携带逐项决定")
        else:
            resolved = ["approve" if decision == InterruptDecision.APPROVE else "reject"] * len(actions)
        stop = decision in {InterruptDecision.REJECT, InterruptDecision.STOP} or "stop" in resolved
        grant = await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
        return (InterruptState.CANCELLED if stop else InterruptState.RESOLVED), {"decision": decision, "decisions": resolved, "scope": str(scope)}, grant, stop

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
    ) -> bool:
        if (
            kind != self.kind
            or interrupt.state != InterruptState.RESOLVED
            or interrupt.owner_id != run.owner_id
            or interrupt.run_id != run.id
            or interrupt.checkpoint_id != checkpoint_id
            or checkpoint_id != run.checkpoint_id
        ):
            return False
        if db is not None:
            facts = await resolve_run_policy_facts(db, run)
            if not facts.principal_active:
                return False
            principal = facts.principal
        else:
            principal = build_execution_principal_from_run(run)
        with suppress(ValueError):
            actual, saved = _normalize_actions(raw_payload.get("actions")), list((interrupt.payload or {}).get("actions") or [])
            if len(actual) != len(saved):
                return False
            for a, s in zip(actual, saved, strict=True):
                if a["call_id"] != s.get("call_id") or a["name"] != s.get("name") or a["name"] not in interrupt_allowed_names:
                    return False
                saved_ev = ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], s.get("binding"))
                actual_ev = ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], a.get("binding"))
                if saved_ev is None or actual_ev is None:
                    return False
                if saved_ev != actual_ev:
                    return False
                if saved_ev.tool_name != a["name"]:
                    return False
                if not verify_action_approval_evidence(
                    saved_ev,
                    spec=None,
                    principal=principal,
                    args_digest=actual_ev.args_digest,
                ):
                    return False
            return True
        return False

    async def before_resume(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, *, lease_token: str) -> None:
        del db, run, interrupt, lease_token


def register_tool_approval_interrupt_handler() -> None:
    register_interrupt_handler(ToolApprovalInterruptHandler())
