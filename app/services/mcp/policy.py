from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext, suppress
from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpApprovalConstraint, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import (
    RecoveryPolicy, ToolActionDomain, ToolApprovalMode as _TAM, ToolAuthOutcome as _TAO, ToolAuthReason as _TAR,
    ToolBlockReason as _TBR, ToolCallability as _TC, ToolEffect, ToolKind, narrow_access_tier)
from app.core.execution import TERMINAL_STATES, RunConflictError, RunNotFoundError, get_system_run_cancel_port
from app.core.security import ExecutionPrincipal, PrincipalResourceScope
from app.core.settings import McpSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection as _AMC, McpConnection as _MC, McpConnectionTool as _MCT, McpUserCredential as _MUC, RunMcpTool as _RMT
from app.models.run import AgentRun
from app.services.auth.delegation import ToolDefinition, ToolPolicyFacts, compose_tool_authorization
from app.services.auth.grants import GrantPrincipalContext, evaluate_mcp_grant_access, list_resource_grants
from app.services.auth.hooks import (
    AssetPublicationMeta, register_asset_publication_adapter, register_grant_revoked_listener, register_grant_target_validator)

@dataclass(frozen=True, slots=True)
class StoredMcpPolicy:
    access_tier: str
    binding_mode: str
    scope_access_tier: str | None
    source: str
    grant_access_tier: str | None = None
    outcome: _TAO = _TAO.ALLOW
    reason: _TAR = _TAR.ALLOWED
    constraints: tuple[str, ...] = ()
    policy_version: str = "v1"
    @property
    def is_denied(self) -> bool:
        return self.outcome == _TAO.DENY
    @property
    def requires_approval(self) -> bool:
        return self.outcome == _TAO.REQUIRE_APPROVAL
def parse_stored_mcp_policy(raw: Mapping[str, Any] | None) -> StoredMcpPolicy:
    d = raw if isinstance(raw, Mapping) else {}
    src, ro, rr, rc = str(d.get("source") or "connection"), d.get("outcome"), d.get("reason"), d.get("constraints")
    out = (
        _TAO(ro) if isinstance(ro, str) and ro in set(_TAO)
        else _TAO.DENY if src == "invalid_policy" else (_TAO.REQUIRE_APPROVAL if bool(d.get("requires_approval")) else _TAO.ALLOW))
    rsn = (
        _TAR(rr) if isinstance(rr, str) and rr in set(_TAR) else _TAR.INVALID_POLICY if src == "invalid_policy"
        else _TAR.READ_ONLY_PERMISSION if out == _TAO.DENY else (_TAR.APPROVAL_REQUIRED if out == _TAO.REQUIRE_APPROVAL else _TAR.ALLOWED))
    return StoredMcpPolicy(
        access_tier=str(d.get("access_tier") or _TAM.CONTROLLED_WRITE.value), binding_mode=str(d.get("binding_mode") or _TAM.INHERIT.value),
        scope_access_tier=(str(d["scope_access_tier"]) if d.get("scope_access_tier") is not None else None), source=src,
        grant_access_tier=(str(d["grant_access_tier"]) if d.get("grant_access_tier") is not None else None), outcome=out, reason=rsn,
        constraints=(tuple(str(c) for c in rc) if isinstance(rc, Sequence) and not isinstance(rc, str) else ()),
        policy_version=str(d.get("policy_version") or f"v{d.get('connection_policy_version') or 1}"))
@dataclass(frozen=True, slots=True)
class ConnectionInvalidity:
    reason: _TBR
    message: str
    action: str

def inspect_connection_validity(connection: _MC | None, *, owner_id: int | None = None) -> ConnectionInvalidity | None:
    if connection is None or connection.is_deleted != 0 or connection.status != 1 or (owner_id is not None and connection.owner_id != owner_id):
        return ConnectionInvalidity(_TBR.CONNECTION_UNAVAILABLE, "MCP 连接不可用", "请检查 MCP 连接状态")
    if not connection.enabled:
        return ConnectionInvalidity(_TBR.CONNECTION_DISABLED, "MCP 连接已停用", "请所有者启用连接")
    if (connection.config or {}).get("transport") != McpTransport.STREAMABLE_HTTP:
        return ConnectionInvalidity(_TBR.CONNECTION_UNAVAILABLE, "MCP 传输方式已下线，仅支持 Streamable HTTP", "请改为 Streamable HTTP 连接")
    return None
def connection_user_binding_mode(connection: _MC) -> str:
    return str((connection.config or {}).get("user_binding_mode") or McpUserBindingMode.NONE.value)
def connection_propagates_user_identity(connection: _MC) -> bool:
    return bool((connection.config or {}).get("propagate_user_identity", False))
def is_per_user_identity_connection(connection: _MC) -> bool:
    return connection_propagates_user_identity(connection) or connection_user_binding_mode(connection) != McpUserBindingMode.NONE.value
_is_pu = is_per_user_identity_connection
def is_personal_mcp_connection(connection: _MC) -> bool:
    return (not bool(connection.share_credentials)) or _is_pu(connection)
def resolve_mcp_actors(*, owner_id: int, credential_actor_id: int | None = None, triggered_by_user_id: int | None = None) -> tuple[int, int]:
    return (int(credential_actor_id or owner_id), int(triggered_by_user_id or owner_id))
def effective_mcp_actor_for_connection(run: AgentRun, connection: _MC) -> int:
    d_id, c_id = resolve_mcp_actors(owner_id=run.owner_id, credential_actor_id=run.credential_actor_id, triggered_by_user_id=run.triggered_by_user_id)
    return c_id if _is_pu(connection) else d_id
def binding_allows_tool(binding: _AMC, remote_name: str) -> bool:
    return binding.selection_mode == McpSelectionMode.ALL or remote_name in (binding.allowed_tool_names or ())
def is_mcp_connection_published(connection: _MC | None) -> bool:
    return connection is not None and connection.published_version is not None and isinstance(connection.published_snapshot, Mapping)
async def user_credential_record(db: AsyncSession, connection_id: int, actor_id: int) -> _MUC | None:
    return await db.scalar(select(_MUC).where(_MUC.connection_id == connection_id, _MUC.user_id == actor_id, _MUC.is_deleted == 0, _MUC.status == 1))
async def load_enabled_catalog_tools(db: AsyncSession, conn_ids: Sequence[int]) -> dict[int, list[_MCT]]:
    if not (uids := list(dict.fromkeys(conn_ids))):
        return {}
    out: dict[int, list[_MCT]] = {}
    q = select(_MCT).where(_MCT.connection_id.in_(uids), _MCT.is_deleted == 0, _MCT.enabled.is_(True)).order_by(_MCT.connection_id, _MCT.remote_name)
    for t in (await db.scalars(q)).all():
        out.setdefault(t.connection_id, []).append(t)
    return out
def project_mcp_connection_for_consumer(connection: _MC, *, is_owner: bool) -> _MC:
    if is_owner:
        return connection
    if connection.published_version is None or not isinstance(snap := connection.published_snapshot, Mapping):
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在或尚未发布")
    return _MC(
        id=connection.id, tenant_id=connection.tenant_id, owner_id=connection.owner_id, name=str(snap.get("name") or connection.name),
        version=int(connection.published_version), config=dict(snap["config"]) if isinstance(snap.get("config"), Mapping) else {},
        encrypted_credentials=connection.published_encrypted_credentials, enabled=bool(connection.enabled) and bool(snap.get("enabled", True)),
        share_credentials=bool(snap.get("share_credentials", False)), approval_mode=str(snap.get("approval_mode") or connection.approval_mode),
        published_version=connection.published_version, published_snapshot=connection.published_snapshot,
        published_encrypted_credentials=connection.published_encrypted_credentials, status=connection.status, is_deleted=connection.is_deleted,
        create_time=connection.create_time, update_time=connection.update_time)
def resolve_connection_for_actor(raw_connection: _MC, pick_actor: Callable[[_MC], int]) -> tuple[_MC | None, int, bool, ConnectionInvalidity | None]:
    if raw_connection.owner_id == (c_act := pick_actor(raw_connection)):
        return raw_connection, c_act, True, None
    if not is_mcp_connection_published(raw_connection):
        return None, c_act, False, None
    proj = project_mcp_connection_for_consumer(raw_connection, is_owner=False)
    if (pinv := inspect_connection_validity(proj)) is not None:
        return proj, c_act, False, pinv
    c_act = pick_actor(proj)
    return (raw_connection, c_act, True, None) if proj.owner_id == c_act else (proj, c_act, False, None)
async def filter_layered_mcp_grants(db: AsyncSession, ctx: GrantPrincipalContext, connection: _MC, effective_grants: Sequence[Any]) -> list[Any]:
    if not effective_grants:
        return []
    if connection.tenant_id is not None:
        return [g for g in effective_grants if getattr(g, "tenant_id", None) == ctx.tenant_id]
    if not (plat := [g for g in effective_grants if getattr(g, "tenant_id", -1) is None]):
        return []
    now, all_g = shanghai_now(naive=True), await list_resource_grants(db, resource_type=ResourceType.MCP_CONNECTION, resource_id=connection.id)
    if not any(g.tenant_id == ctx.tenant_id and (g.expires_at is None or g.expires_at > now) for g in all_g):
        return plat
    ten = [g for g in effective_grants if getattr(g, "tenant_id", None) == ctx.tenant_id]
    return [*plat, *ten] if ten else []

def evaluate_connection_tool_grants(
    connection: _MC, *, tool_name: str, actor_id: int, grants: Sequence[Any], has_user_secret: bool = False
) -> dict[str, Any]:
    if connection.owner_id == actor_id:
        return {"allowed": True, "allow_credentials": True, "grant_access_tier": _TAM.INHERIT.value}
    pu, sc, hc = _is_pu(connection), bool(connection.share_credentials), bool(connection.encrypted_credentials)
    def _ev(gs: Sequence[Any]) -> dict[str, Any]:
        return evaluate_mcp_grant_access(
            gs, tool_name=tool_name, connection_share_credentials=sc, has_user_secret=(has_user_secret or pu), connection_has_credentials=hc)
    if connection.tenant_id is None:
        pg, tg = [g for g in grants if getattr(g, "tenant_id", -1) is None], [g for g in grants if getattr(g, "tenant_id", -1) is not None]
        if pg and tg:
            pd, td = _ev(pg), _ev(tg)
            ok = bool(pd.get("allowed") and td.get("allowed"))
            ac = True if (pu and ok) else bool(pd.get("allow_credentials") and td.get("allow_credentials"))
            gt = narrow_access_tier(str(pd.get("grant_access_tier") or _TAM.INHERIT.value), str(td.get("grant_access_tier") or _TAM.INHERIT.value))
            return {"allowed": ok, "allow_credentials": ac, "grant_access_tier": gt}
    dec = _ev(grants)
    return {**dec, "allow_credentials": True} if (pu and dec.get("allowed")) else dec
def filter_authorized_connection_tools_by_grants(
    catalog_tools: list[_MCT], *, connection: _MC, actor_id: int, grants: Sequence[Any], has_user_secret: bool = False, binding: _AMC | None = None
) -> list[tuple[_MCT, dict[str, Any]]]:
    out: list[tuple[_MCT, dict[str, Any]]] = []
    for t in catalog_tools:
        if t.enabled and t.is_deleted == 0 and (binding is None or binding_allows_tool(binding, t.remote_name)):
            dec = evaluate_connection_tool_grants(connection, tool_name=t.remote_name, actor_id=actor_id, grants=grants, has_user_secret=has_user_secret)
            if dec.get("allowed"):
                out.append((t, dec))
    return out
def mcp_approval_policy(
    connection: _MC, *, effect: str, actor_id: int, binding_approval_mode: str = _TAM.INHERIT, grant_access_tier: str | None = None,
    scope_access_tier: str | None = None, require_all: bool = False, settings: McpSettings | None = None,
    principal: ExecutionPrincipal | None = None, facts: ToolPolicyFacts | None = None,
) -> dict:
    active, cmode = settings or McpSettings(), str(connection.approval_mode or "")
    rgrant = str(grant_access_tier) if grant_access_tier is not None else None
    rbind, rscope = str(binding_approval_mode or _TAM.INHERIT.value), (str(scope_access_tier) if scope_access_tier is not None else None)
    eff, pver = (ToolEffect.READ if effect == ToolEffect.READ else ToolEffect.WRITE), f"mcp:{connection.id}:v{connection.version}"
    extra = [McpApprovalConstraint.UNTRUSTED_TOOL.value] if (actor_id != connection.owner_id and eff == ToolEffect.WRITE and not _is_pu(connection)) else []
    eff_p = principal or (facts.principal if facts is not None else ExecutionPrincipal(
        tenant_id=int(getattr(connection, "tenant_id", None) or 1), initiator_user_id=actor_id, effective_principal_id=actor_id,
        run_owner_id=actor_id, delegated_agent_id=None, delegation_chain=(), trigger_source="user",
        resource_scope=PrincipalResourceScope(scope_kind="personal"), require_mcp_approval=bool(require_all)))
    eff_f = (
        replace(facts, principal=eff_p, scope_access_tier=(rscope if rscope is not None else facts.scope_access_tier),
                force_approval=bool(facts.force_approval or active.force_approval), policy_version=pver)
        if facts is not None else ToolPolicyFacts(principal=eff_p, scope_access_tier=rscope, force_approval=bool(active.force_approval), policy_version=pver))
    defn = ToolDefinition(
        name=f"mcp_{connection.id}_tool", effect=eff, recovery=(RecoveryPolicy.SAFE if eff == ToolEffect.READ else RecoveryPolicy.MANUAL),
        tool_kind=ToolKind.MCP, action_domain=ToolActionDomain.EXTERNAL_CONNECTOR)
    dec = compose_tool_authorization(
        defn, principal=eff_p, facts=eff_f, resource_ceiling_tier=("__invalid__" if (not cmode or cmode == _TAM.INHERIT.value) else cmode),
        grant_access_tier=rgrant, binding_access_tier=rbind, extra_constraints=extra, require_all=require_all, policy_version=pver)
    return {
        "schema_version": 5, "outcome": dec.outcome.value, "reason": dec.reason.value, "policy_version": dec.policy_version,
        "access_tier": dec.effective_tier or _TAM.READ_ONLY.value, "grant_access_tier": rgrant, "binding_mode": rbind,
        "scope_access_tier": rscope, "source": dec.source, "connection_policy_version": connection.version,
        "requires_approval": dec.requires_approval, "constraints": list(dec.constraints)}
def _callability(status: _TC, reason: _TBR | None, msg: str, action: str | None, policy: dict | None = None) -> dict:
    return {"status": status, "reason": reason, "message": msg, "action": action, "policy": policy}
def mcp_tool_callability(
    connection: _MC, tool: _MCT, actor_id: int, *, grant_decision: dict[str, Any] | None = None,
    binding_approval_mode: str = _TAM.INHERIT, scope_access_tier: str | None = None, require_all: bool = False, settings: McpSettings | None = None,
) -> dict:
    if (inv := inspect_connection_validity(connection)) is not None:
        return _callability(_TC.BLOCKED, inv.reason, inv.message, inv.action)
    if tool.is_deleted != 0 or not tool.enabled:
        return _callability(_TC.BLOCKED, _TBR.DISABLED, "工具已下线或停用", "请重新同步连接工具")
    own_ok = _is_pu(connection) or connection.owner_id == actor_id or not connection.encrypted_credentials or bool(connection.share_credentials)
    can_b = bool(grant_decision.get("allow_credentials", False)) if grant_decision is not None else own_ok
    if not can_b:
        return _callability(_TC.BLOCKED, _TBR.CREDENTIALS_NOT_SHARED, "未授权借用连接凭据", "请所有者在连接共享中授予凭据借用权限")
    pol = mcp_approval_policy(
        connection, effect=tool.effect, actor_id=actor_id, binding_approval_mode=binding_approval_mode,
        grant_access_tier=(grant_decision.get("grant_access_tier") if grant_decision is not None else None),
        scope_access_tier=scope_access_tier, require_all=require_all, settings=settings)
    if pol.get("outcome") == _TAO.DENY.value:
        msg = "权限策略配置无效，已按 fail-closed 拒绝调用" if pol.get("reason") == _TAR.INVALID_POLICY.value else "当前权限档位为只读，禁止执行写操作"
        return _callability(_TC.BLOCKED, _TBR.ACCESS_DENIED, msg, "请检查并修复连接器、智能体或协作空间权限档位", pol)
    if pol["requires_approval"]:
        return _callability(_TC.APPROVAL_REQUIRED, None, "审批后可调用", "在对话中确认本次操作", pol)
    return _callability(_TC.DIRECT, None, "可直接调用", None, pol)

async def cancel_affected_mcp_runs(
    db: AsyncSession, connection: _MC, *, user_id: int | None = None, others_only: bool = False,
    remote_names: Sequence[str] | None = None, only_newly_requiring_approval: bool = False,
    effect_overrides: dict[str, str] | None = None, settings: McpSettings | None = None,
) -> None:
    if remote_names is not None and not remote_names:
        return
    q = select(AgentRun, _RMT).join(_RMT, _RMT.run_id == AgentRun.id).where(_RMT.connection_id == connection.id, AgentRun.state.not_in(TERMINAL_STATES))
    aexpr = func.coalesce(AgentRun.triggered_by_user_id if _is_pu(connection) else AgentRun.credential_actor_id, AgentRun.owner_id)
    q = q.where(aexpr == user_id) if user_id is not None else (q.where(aexpr != connection.owner_id) if others_only else q)
    q = q.where(_RMT.remote_name.in_(list(remote_names))) if remote_names is not None else q
    cancelled: set[str] = set()
    for run, fixed in (await db.execute(q)).all():
        if run.id in cancelled:
            continue
        if only_newly_requiring_approval:
            st = parse_stored_mcp_policy(fixed.approval_policy)
            pol = mcp_approval_policy(
                connection, effect=(effect_overrides or {}).get(fixed.remote_name, fixed.effect),
                actor_id=effective_mcp_actor_for_connection(run, connection), binding_approval_mode=st.binding_mode,
                grant_access_tier=st.grant_access_tier, scope_access_tier=st.scope_access_tier, require_all=run.require_mcp_approval, settings=settings)
            if not (((not st.is_denied) and pol.get("outcome") == _TAO.DENY.value) or ((not fixed.requires_approval) and bool(pol["requires_approval"]))):
                continue
        with suppress(RunNotFoundError, RunConflictError):
            await get_system_run_cancel_port().request_cancel_by_system(db, run.id)
        cancelled.add(run.id)

def _snap_sha256(snap: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(snap, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
def _build_snap(c: _MC) -> dict[str, Any]:
    return {
        "name": c.name, "config": dict(c.config or {}), "enabled": bool(c.enabled),
        "share_credentials": bool(c.share_credentials), "approval_mode": c.approval_mode}
async def _load_conn(db: AsyncSession, resource_id: int, *, active_only: bool = True) -> _MC | None:
    return await db.scalar(select(_MC).where(_MC.id == int(resource_id), _MC.is_deleted == 0, *([_MC.status == 1] if active_only else [])))
async def _validate_mcp_grant_target(db: AsyncSession, tenant_id: int | None, resource_id: str, policy_payload: dict[str, Any] | None = None) -> bool:
    if not str(resource_id).isdecimal() or (conn := await _load_conn(db, int(resource_id))) is None:
        return False
    if conn.tenant_id is not None if tenant_id is None else conn.tenant_id not in (tenant_id, None):
        return False
    if isinstance(allowed := (policy_payload.get("allowed_tool_names") if isinstance(policy_payload, dict) else None), list) and allowed:
        names = {t.remote_name for t in (await load_enabled_catalog_tools(db, [conn.id])).get(conn.id, ())}
        return all(str(n) in names for n in allowed)
    return True
async def _on_mcp_grant_revoked(
    db: AsyncSession, tenant_id: int | None, resource_type: str, resource_id: str, grantee_type: str, grantee_id: str
) -> None:
    if resource_type != ResourceType.MCP_CONNECTION.value or not str(resource_id).isdecimal():
        return
    tc = _MC.tenant_id.is_(None) if tenant_id is None else ((_MC.tenant_id == tenant_id) | _MC.tenant_id.is_(None))
    if (conn := await db.scalar(select(_MC).where(_MC.id == int(resource_id), _MC.is_deleted == 0, tc))) is not None:
        uid = int(grantee_id) if (grantee_type == GranteeType.USER.value and str(grantee_id).isdecimal()) else None
        await cancel_affected_mcp_runs(db, conn, user_id=uid, others_only=(uid is None))
class McpPublicationAdapter:
    async def _require(self, db: AsyncSession, resource_id: int) -> _MC:
        if (c := await _load_conn(db, resource_id)) is None:
            raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
        return c
    async def _flush_pub(self, db: AsyncSession, c: _MC, reason: str) -> None:
        with system_cross_tenant_scope(reason) if c.tenant_id is None else nullcontext():
            await db.flush()
    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None:
        if (c := await _load_conn(db, resource_id)) is None:
            return None
        pub = bool(c.enabled)
        return AssetPublicationMeta(
            resource_type=ResourceType.MCP_CONNECTION.value, resource_id=c.id, tenant_id=c.tenant_id, owner_id=c.owner_id, name=c.name,
            current_version=int(c.version), published_version=(int(c.published_version) if c.published_version is not None else None),
            has_unpublished_changes=(c.published_version is not None and int(c.version) != int(c.published_version)),
            enabled=pub, has_scripts=False, is_publishable=pub, non_publishable_reason=(None if pub else "MCP 连接已停用，请先启用后再发布"))
    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]:
        snap = _build_snap(c := await self._require(db, resource_id))
        return int(c.version), snap, _snap_sha256(snap)
    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None
    ) -> int:
        c = await self._require(db, resource_id)
        snap = dict(snapshot) if snapshot is not None else _build_snap(c)
        if snapshot_sha256 is not None and _snap_sha256(snap) != snapshot_sha256:
            raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="MCP 发布快照完整性校验失败")
        c.published_version, c.published_snapshot, c.published_encrypted_credentials = int(target_version), snap, c.encrypted_credentials
        await self._flush_pub(db, c, "commit_platform_mcp_publication")
        return int(target_version)
    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None:
        if (c := await _load_conn(db, resource_id, active_only=False)) is None:
            return
        c.published_version = c.published_snapshot = c.published_encrypted_credentials = None
        await self._flush_pub(db, c, "clear_platform_mcp_publication")
        await cancel_affected_mcp_runs(db, c, others_only=True)
    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        del target_tenant_id
        c = await _load_conn(db, resource_id)
        if c is None or not c.encrypted_credentials or c.share_credentials or _is_pu(c) or any(
            bool((g.get("policy_payload") or {}).get("allow_credentials", False)) for g in grants):
            return []
        return [{
            "code": "MCP_CREDENTIALS_NOT_SHARED", "resource_type": ResourceType.MCP_CONNECTION.value, "resource_id": c.id, "name": c.name,
            "message": "该静态凭据连接未开启 share_credentials，且授权未显式允许借用凭据，共享成员可能无法直接调用工具"}]
def register_mcp_governance_plugins() -> None:
    register_grant_target_validator(ResourceType.MCP_CONNECTION.value, _validate_mcp_grant_target)
    register_grant_revoked_listener("mcp_connection_revoked", _on_mcp_grant_revoked)
    register_asset_publication_adapter(ResourceType.MCP_CONNECTION.value, McpPublicationAdapter())
