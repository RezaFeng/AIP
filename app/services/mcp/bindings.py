from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
import hashlib
import re
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpSelectionMode as _SM, McpUserBindingMode
from app.core.enums.tool import ToolApprovalMode, ToolAuthOutcome, ToolEffect, narrow_access_tier
from app.core.settings import McpSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.mcp import AgentMcpConnection as _AMC, McpConnection as _MC, McpConnectionTool as _MCT, RunMcpTool as _RMT
from app.models.run import AgentRun
from app.services.auth.grants import GrantPrincipalContext, load_effective_grants, resolve_principal_context
from app.services.mcp.client import compute_mcp_schema_hash
import app.services.mcp.policy as P

_UNSET, _AUTO_TENANT = object(), object()
_SHARED_GRANTEES = frozenset({GranteeType.TENANT.value, GranteeType.PLATFORM_ALL.value, GranteeType.COLLAB_SPACE.value})


def _conflict(detail: str, status: int = 409, code: int = 10005) -> CustomException:
    return CustomException(status_code=status, custom_code=code, detail=detail)


@dataclass(frozen=True, slots=True)
class ResolvedRunMcpTool:
    row: _RMT
    connection: _MC
    input_schema: dict[str, Any]
    grant_access_tier: str | None = None
    effective_effect: ToolEffect | None = None


def _catalog_schema_hash(tool: _MCT) -> str:
    return tool.input_schema_hash or compute_mcp_schema_hash(tool.input_schema)


def _ser_binding(r: _AMC) -> dict[str, Any]:
    return dict(
        connection_id=r.connection_id, selection_mode=r.selection_mode, allowed_tool_names=list(r.allowed_tool_names or ()), approval_mode=r.approval_mode
    )


def mcp_model_tool_name(connection_id: int, remote_name: str) -> str:
    prefix, san = f"mcp_{connection_id}_", (re.sub(r"[^a-z0-9_]+", "_", remote_name.lower()).strip("_") or "tool")
    if san == remote_name and len(cand := f"{prefix}{san}") <= 64:
        return cand
    sfx = hashlib.sha256(remote_name.encode()).hexdigest()[:8]
    return f"{prefix}{san[: max(1, 64 - len(prefix) - len(sfx) - 1)]}_{sfx}"


async def agent_mcp_connections(db: AsyncSession, agent_id: int) -> list[_AMC]:
    return list((await db.scalars(select(_AMC).where(_AMC.agent_id == agent_id, _AMC.is_deleted == 0).order_by(_AMC.id))).all())


async def has_active_agent_mcp_bindings(db: AsyncSession, agent_id: int) -> bool:
    return (await db.scalar(select(_AMC.id).where(_AMC.agent_id == agent_id, _AMC.is_deleted == 0).limit(1))) is not None


async def agent_mcp_connection_output(db: AsyncSession, agent_id: int) -> list[dict]:
    return [_ser_binding(r) for r in await agent_mcp_connections(db, agent_id)]


async def agent_has_upstream_4a_mcp_connections(db: AsyncSession, agent_id: int) -> bool:
    q = select(_MC).join(_AMC, _AMC.connection_id == _MC.id).where(_AMC.agent_id == agent_id, _AMC.is_deleted == 0, _MC.is_deleted == 0, _MC.enabled.is_(True))
    return any(str((c.config or {}).get("user_binding_mode") or "") == McpUserBindingMode.UPSTREAM_4A_TOKEN.value for c in (await db.scalars(q)).all())


async def batch_agent_mcp_connection_outputs(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, list[dict]]:
    if not (uids := list(dict.fromkeys(agent_ids))):
        return {}
    res: dict[int, list[dict]] = {aid: [] for aid in uids}
    for r in (await db.scalars(select(_AMC).where(_AMC.agent_id.in_(uids), _AMC.is_deleted == 0).order_by(_AMC.agent_id, _AMC.id))).all():
        res.setdefault(int(r.agent_id), []).append(_ser_binding(r))
    return res


_PUB_FIELDS = ("name", "tenant_id", "enabled", "is_deleted", "status", "version")


async def inspect_mcp_connections_publish_state(db: AsyncSession, connection_ids: Sequence[int]) -> dict[int, dict[str, Any]]:
    if not (uids := list(dict.fromkeys(int(c) for c in connection_ids if isinstance(c, int) and c > 0))):
        return {}
    out: dict[int, dict[str, Any]] = {}
    for r in (await db.scalars(select(_MC).where(_MC.id.in_(uids)))).all():
        d: dict[str, Any] = dict(id=int(r.id), **{k: getattr(r, k) for k in _PUB_FIELDS})
        pv = int(r.published_version) if r.published_version is not None else None
        d.update(published_version=pv, has_published_snapshot=P.is_mcp_connection_published(r))
        d.update(share_credentials=bool(r.share_credentials), has_credentials=bool(r.encrypted_credentials), is_per_user=P.is_per_user_identity_connection(r))
        d["enabled"] = bool(r.enabled)
        out[int(r.id)] = d
    return out


async def replace_agent_mcp_connections(db: AsyncSession, agent_id: int, bindings: Sequence[dict], *, tenant_id: int | None | object = _AUTO_TENANT) -> None:
    extra = {"tenant_id": tenant_id} if tenant_id is not _AUTO_TENANT else {}
    with system_cross_tenant_scope("replace_platform_agent_mcp_connections") if tenant_id is None else nullcontext():
        await db.execute(delete(_AMC).where(_AMC.agent_id == agent_id))
        if bindings:
            db.add_all([_AMC(agent_id=agent_id, **row, is_deleted=0, status=1, **extra) for row in bindings])
        if tenant_id is None:
            await db.flush()


async def _load_layered_grants(
    db: AsyncSession, ctx: GrantPrincipalContext, by_id: dict[int, _MC], cids: Sequence[int], *, gtypes: frozenset[str] | None = None
) -> dict[int, list[Any]]:
    raw: dict[int, list[Any]] = {}
    for g in await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, list(cids)) if cids else ():
        if gtypes is None or g.grantee_type in gtypes:
            raw.setdefault(int(g.resource_id), []).append(g)
    return {
        cid: layered for cid, rlist in raw.items() if (c := by_id.get(cid)) is not None and (layered := await P.filter_layered_mcp_grants(db, ctx, c, rlist))
    }


async def _load_conns_and_grants(
    db: AsyncSession,
    cids: Sequence[int],
    actor_ids: Sequence[int],
    *,
    ctx_by_actor: dict[int, GrantPrincipalContext] | None = None,
    space_id: str | None = None,
    tenant_id: int | None = None,
) -> tuple[dict[int, _MC], dict[tuple[int, int], list[Any]], set[tuple[int, int]]]:
    if not (uids := list(dict.fromkeys(cids))):
        return {}, {}, set()
    conns = list((await db.scalars(select(_MC).where(_MC.id.in_(uids)))).all())
    by_id, uactors = {c.id: c for c in conns}, list(dict.fromkeys(int(a) for a in actor_ids))
    tid, gpair = (tenant_id if tenant_id is not None else require_current_tenant_id()), {}
    for aid in uactors:
        if non_owned := [c.id for c in conns if c.owner_id != aid]:
            ctx = (ctx_by_actor or {}).get(aid) or await resolve_principal_context(db, tenant_id=tid, user_id=aid, space_id=space_id)
            for cid, layered in (await _load_layered_grants(db, ctx, by_id, non_owned)).items():
                gpair[(cid, aid)] = layered
    return by_id, gpair, await P.load_active_user_cred_pairs(db, uids, uactors)


async def list_authorized_agent_mcp_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    caller_actor_id: int | None = None,
    limit_per_agent: int = 16,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
) -> dict[int, list[str]]:
    if not (uagents := list(dict.fromkeys(agent_ids))):
        return {}
    if not (bindings := list((await db.scalars(select(_AMC).where(_AMC.agent_id.in_(uagents), _AMC.is_deleted == 0).order_by(_AMC.agent_id, _AMC.id))).all())):
        return {}
    eff_caller, cids = (caller_actor_id if caller_actor_id is not None else actor_id), [b.connection_id for b in bindings]
    by_id, gpair, spair = await _load_conns_and_grants(
        db, cids, (actor_id, eff_caller), ctx_by_actor=({actor_id: principal_ctx} if principal_ctx is not None else None), space_id=space_id
    )
    cat_map, out = await P.load_enabled_catalog_tools(db, cids), {}
    for b in bindings:
        if (raw := by_id.get(b.connection_id)) is None or P.inspect_connection_validity(raw) is not None:
            continue
        conn, c_act, is_own, pinv = P.resolve_connection_for_actor(raw, lambda c: eff_caller if P.is_per_user_identity_connection(c) else actor_id)
        if conn is None or pinv is not None or (not is_own and not (cg := gpair.get((conn.id, c_act), []))):
            continue
        pairs = P.filter_authorized_connection_tools_by_grants(
            cat_map.get(conn.id, []), connection=conn, actor_id=c_act, grants=([] if is_own else cg), has_user_secret=((conn.id, c_act) in spair), binding=b
        )
        bucket = out.setdefault(b.agent_id, [])
        for t, d in pairs:
            if d.get("allow_credentials"):
                if len(bucket) >= limit_per_agent:
                    break
                if (s := f"{conn.name}/{t.remote_name}: {(t.description or '')[:80]}" if t.description else f"{conn.name}/{t.remote_name}") not in bucket:
                    bucket.append(s)
    return out


async def validate_agent_mcp_connections(
    db: AsyncSession, selections: list[dict], actor_id: int, *, principal_ctx: GrantPrincipalContext | None = None, space_id: str | None = None
) -> list[dict]:
    ordered_ids = [item["connection_id"] for item in selections]
    if len(set(ordered_ids)) != len(ordered_ids):
        raise _conflict("MCP 连接不能重复绑定", status=400)
    sel_ids = [i["connection_id"] for i in selections if (i.get("selection_mode") or _SM.ALL) == _SM.SELECTED]
    by_id, gpair, spair = await _load_conns_and_grants(
        db, ordered_ids, (actor_id,), ctx_by_actor=({actor_id: principal_ctx} if principal_ctx is not None else None), space_id=space_id
    )
    cat_map, validated = await P.load_enabled_catalog_tools(db, sel_ids), []
    for item in selections:
        cid, raw = item["connection_id"], by_id.get(item["connection_id"])
        if (inv := P.inspect_connection_validity(raw)) is not None:
            raise _conflict(f"MCP 连接 #{cid}：{inv.message}")
        assert raw is not None
        conn, _, is_own, pinv = P.resolve_connection_for_actor(raw, lambda _c: actor_id)
        if conn is None:
            raise _conflict(f"MCP 连接 #{cid} 尚未发布或未授权", status=404, code=10002)
        if pinv is not None:
            raise _conflict(f"MCP 连接 #{cid}：{pinv.message}")
        if not is_own and not (cg := gpair.get((cid, actor_id), [])):
            raise _conflict(f"MCP 连接 #{cid} 未授权", status=404, code=10002)
        has_sec, mode = (cid, actor_id) in spair, (item.get("selection_mode") or _SM.ALL)
        allowed = sorted(set(item.get("allowed_tool_names") or ())) if mode == _SM.SELECTED else []
        if mode == _SM.SELECTED:
            if not allowed:
                raise _conflict("指定白名单模式至少需要选择一个工具", status=400)
            pairs = P.filter_authorized_connection_tools_by_grants(
                cat_map.get(cid, []), connection=conn, actor_id=actor_id, grants=([] if is_own else cg), has_user_secret=has_sec
            )
            amap = {t.remote_name: d for t, d in pairs}
            if missing := [n for n in allowed if n not in amap]:
                raise _conflict(f"连接 #{cid} 工具不可用或未授权：{', '.join(missing)}")
            if any(not amap[n].get("allow_credentials") for n in allowed):
                raise _conflict(f"MCP 连接 #{cid} 未授权借用凭据")
        elif not is_own:
            pr = P.evaluate_connection_tool_grants(conn, tool_name="", actor_id=actor_id, grants=cg, has_user_secret=has_sec)
            no_cred = not pr.get("allow_credentials") and conn.encrypted_credentials and not conn.share_credentials
            if no_cred and not has_sec and not P.grants_allow_credentials(cg):
                raise _conflict(f"MCP 连接 #{cid} 未授权借用凭据")
        validated.append(
            dict(connection_id=cid, selection_mode=mode, allowed_tool_names=allowed, approval_mode=item.get("approval_mode") or ToolApprovalMode.INHERIT)
        )
    return validated


async def snapshot_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    settings: McpSettings | None = None,
    *,
    read_only_only: bool = False,
    principal_ctx: GrantPrincipalContext | None = None,
    caller_actor_id: int | None = None,
    access_tier: str | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
    override_bindings: Sequence[Mapping[str, Any]] | None = None,
) -> list[_RMT]:
    def _mk_b(r: Mapping[str, Any]) -> _AMC:
        sel, allowed = str(r.get("selection_mode") or _SM.ALL), list(r.get("allowed_tool_names") or ())
        return _AMC(
            agent_id=agent_id,
            connection_id=int(r["connection_id"]),
            selection_mode=sel,
            allowed_tool_names=allowed,
            approval_mode=str(r.get("approval_mode") or ToolApprovalMode.INHERIT),
        )

    bindings = (
        [_mk_b(r) for r in override_bindings if isinstance(r.get("connection_id"), int) and int(r["connection_id"]) > 0]
        if override_bindings is not None
        else await agent_mcp_connections(db, agent_id)
    )
    if not bindings:
        return []
    run = await db.get(AgentRun, run_id)
    req_all, space_id = bool(run and run.require_mcp_approval), (run.space_id if run is not None else None)
    tid = int(run.tenant_id) if run is not None else require_current_tenant_id()
    run_has_act = run is not None and (run.triggered_by_user_id is not None or run.credential_actor_id is not None)
    eff_caller = (
        caller_actor_id if caller_actor_id is not None else (int(run.triggered_by_user_id or run.owner_id) if (run is not None and run_has_act) else actor_id)
    )
    cids = [b.connection_id for b in bindings]
    by_id, gpair, spair = await _load_conns_and_grants(
        db, cids, (actor_id, eff_caller), ctx_by_actor=({actor_id: principal_ctx} if principal_ctx is not None else None), space_id=space_id, tenant_id=tid
    )
    sctx = GrantPrincipalContext(tenant_id=tid, user_id=0, space_id=space_id)
    shared_map = await _load_layered_grants(db, sctx, by_id, cids, gtypes=_SHARED_GRANTEES) if public_shared_only else {}
    cat_map, created = await P.load_enabled_catalog_tools(db, cids), []
    for b in bindings:
        if (inv := P.inspect_connection_validity(raw := by_id.get(b.connection_id))) is not None:
            if graceful_degrade:
                continue
            raise _conflict(f"MCP 连接 #{b.connection_id}：{inv.message}")
        assert raw is not None
        conn, c_act, is_own, pinv = P.resolve_connection_for_actor(raw, lambda c: eff_caller if P.is_per_user_identity_connection(c) else actor_id)
        if conn is None or pinv is not None:
            if graceful_degrade or public_shared_only or (P.is_per_user_identity_connection(raw) and eff_caller != actor_id):
                continue
            raise _conflict(f"MCP 连接 #{b.connection_id}：{pinv.message}" if pinv is not None else f"MCP 连接 #{raw.id} 尚未发布")
        pu, cg = P.is_per_user_identity_connection(conn), ([] if is_own else gpair.get((conn.id, c_act), []))
        has_sec, cat = (conn.id, c_act) in spair, cat_map.get(conn.id, [])
        if public_shared_only and not pu:
            if not (sh := shared_map.get(conn.id, [])) or P.is_personal_mcp_connection(conn):
                continue
            pairs = P.filter_authorized_connection_tools_by_grants(cat, connection=conn, actor_id=0, grants=sh, has_user_secret=False, binding=b)
        else:
            allow_skip = public_shared_only or graceful_degrade or (pu and eff_caller != actor_id)
            if not is_own and not cg:
                if allow_skip:
                    continue
                raise _conflict(f"MCP 连接 #{conn.id} 未授权，请所有者共享后重试")
            pairs = P.filter_authorized_connection_tools_by_grants(cat, connection=conn, actor_id=c_act, grants=cg, has_user_secret=has_sec, binding=b)
            if not public_shared_only:
                need_probe = not is_own and not pairs and bool(cat) and b.selection_mode == _SM.ALL
                pr = (
                    P.evaluate_connection_tool_grants(conn, tool_name=cat[0].remote_name, actor_id=c_act, grants=cg, has_user_secret=has_sec)
                    if need_probe
                    else None
                )
                probe_bad = bool(pr and pr.get("allowed") and not pr.get("allow_credentials"))
                if (not is_own and pairs and all(not d.get("allow_credentials") for _, d in pairs)) or probe_bad:
                    if allow_skip:
                        continue
                    raise _conflict(f"MCP 连接 #{conn.id} 未授权借用凭据")
                if not allow_skip and b.selection_mode == _SM.SELECTED:
                    sel = {t.remote_name for t, d in pairs if d.get("allow_credentials")}
                    if missing := [n for n in (b.allowed_tool_names or ()) if n not in sel]:
                        raise _conflict(f"连接 {conn.name} 的工具已失效或未同步：{', '.join(missing)}")
        for t, d in pairs:
            if not d.get("allow_credentials") or (read_only_only and t.effect != ToolEffect.READ):
                continue
            am, gt = b.approval_mode, d.get("grant_access_tier")
            pkw: dict[str, Any] = dict(effect=t.effect, actor_id=c_act, binding_approval_mode=am, grant_access_tier=gt)
            pol = P.mcp_approval_policy(conn, **pkw, scope_access_tier=access_tier, require_all=req_all, settings=settings)
            snap = _RMT(
                run_id=run_id, connection_id=conn.id, connection_tool_id=t.id, remote_name=t.remote_name, display_name=f"{conn.name} · {t.remote_name}"[:128]
            )
            snap.description, snap.input_schema_hash = (t.description or t.remote_name), _catalog_schema_hash(t)
            snap.output_schema, snap.annotations = t.output_schema, dict(t.annotations or {})
            snap.effect, snap.requires_approval, snap.approval_policy, snap.is_deleted, snap.status = t.effect, bool(pol["requires_approval"]), pol, 0, 1
            db.add(snap)
            created.append(snap)
    return created


async def inspect_space_assistant_mcp_health(
    db: AsyncSession, agent_id: int, delegator_id: int | None, *, delegator_active: bool, space_id: str | None = None, tenant_id: int | None = None
) -> str | None:
    if not (bindings := await agent_mcp_connections(db, agent_id)):
        return None
    if delegator_active and delegator_id is not None:
        try:
            await validate_agent_mcp_connections(db, [_ser_binding(r) for r in bindings], delegator_id, space_id=space_id)
            return None
        except CustomException as exc:
            return str(exc.detail)
    cids = [r.connection_id for r in bindings]
    conns = {c.id: c for c in (await db.scalars(select(_MC).where(_MC.id.in_(cids)))).all()}
    anon = GrantPrincipalContext(tenant_id=(tenant_id if tenant_id is not None else require_current_tenant_id()), user_id=0, space_id=space_id)
    shared_ids = {int(g.resource_id) for g in await load_effective_grants(db, anon, ResourceType.MCP_CONNECTION, cids) if g.grantee_type in _SHARED_GRANTEES}
    degraded = "原凭据授权管理员已离开空间或已停用，受限 MCP 连接器已自动暂停，请现任群主或管理员重新保存授权"
    for row in bindings:
        if (conn := conns.get(row.connection_id)) is None or P.inspect_connection_validity(conn) is not None:
            return "群助手绑定的部分 MCP 连接已停用或失效，请管理员在群助手设置中更新"
        if not P.is_mcp_connection_published(conn):
            return degraded
        proj = P.project_mcp_connection_for_consumer(conn, is_owner=False)
        ok_static = (not P.is_personal_mcp_connection(proj)) and (proj.share_credentials or not proj.encrypted_credentials)
        if not (conn.id in shared_ids and (P.is_per_user_identity_connection(proj) or ok_static)):
            return degraded
    return None


_RMT_COPY = ("connection_id", "connection_tool_id", "remote_name", "display_name", "description", "input_schema_hash", "effect", "requires_approval")


async def copy_run_mcp_tools(db: AsyncSession, source_run_id: str, target_run_id: str) -> int:
    rows = list((await db.scalars(select(_RMT).where(_RMT.run_id == source_run_id, _RMT.is_deleted == 0))).all())
    for r in rows:
        out_s = dict(r.output_schema) if isinstance(r.output_schema, dict) else r.output_schema
        pol = dict(r.approval_policy) if isinstance(r.approval_policy, dict) else r.approval_policy
        cp = _RMT(run_id=target_run_id, **{k: getattr(r, k) for k in _RMT_COPY}, output_schema=out_s, annotations=dict(r.annotations or {}))
        cp.approval_policy, cp.is_deleted, cp.status = pol, 0, 1
        db.add(cp)
    return len(rows)


def _run_conn_actor(arun: AgentRun | None, conn: _MC, fallback: int) -> int:
    has_act = arun is not None and (arun.credential_actor_id is not None or arun.triggered_by_user_id is not None)
    return P.effective_mcp_actor_for_connection(arun, conn) if (has_act and arun is not None) else fallback


async def _validate_run_mcp_tool(
    db: AsyncSession,
    row: _RMT,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    connection: _MC | None | object = _UNSET,
    grants: Sequence[Any] | object = _UNSET,
    has_user_secret: bool | object = _UNSET,
    catalog_tool: _MCT | None | object = _UNSET,
    live_scope_tier: str | None | object = _UNSET,
    allow_policy_tightening: bool = False,
    check_catalog: bool = True,
) -> ResolvedRunMcpTool:
    raw = await db.get(_MC, row.connection_id) if connection is _UNSET else (connection if isinstance(connection, _MC) else None)
    if (inv := P.inspect_connection_validity(raw)) is not None:
        raise _conflict(inv.message)
    assert isinstance(raw, _MC)
    arun = run if run is not None else await db.get(AgentRun, row.run_id)
    conn, c_act, is_own, pinv = P.resolve_connection_for_actor(raw, lambda c: _run_conn_actor(arun, c, actor_id))
    if conn is None or pinv is not None:
        raise _conflict(pinv.message if pinv is not None else "MCP 连接已取消发布")
    if is_own:
        rg: Sequence[Any] = ()
    elif grants is _UNSET:
        tid = int(getattr(arun, "tenant_id", None) or require_current_tenant_id())
        ctx = await resolve_principal_context(db, tenant_id=tid, user_id=c_act, space_id=(arun.space_id if arun is not None else None))
        rg = await P.filter_layered_mcp_grants(db, ctx, raw, await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, [conn.id]))
    else:
        rg = grants if isinstance(grants, Sequence) else ()
    if has_user_secret is _UNSET:
        has_sec = (conn.id, c_act) in await P.load_active_user_cred_pairs(db, [conn.id], [c_act])
    else:
        has_sec = bool(has_user_secret)
    dec = P.evaluate_connection_tool_grants(conn, tool_name=row.remote_name, actor_id=c_act, grants=rg, has_user_secret=has_sec)
    if not dec.get("allowed") or not dec.get("allow_credentials"):
        raise _conflict("MCP 工具授权已失效" if not dec.get("allowed") else "MCP 凭据未授权共享")
    if check_catalog:
        if catalog_tool is _UNSET and row.connection_tool_id is not None:
            cat = await db.get(_MCT, row.connection_tool_id)
        elif catalog_tool is _UNSET:
            cat = await db.scalar(select(_MCT).where(_MCT.connection_id == row.connection_id, _MCT.remote_name == row.remote_name))
        else:
            cat = catalog_tool
        if not isinstance(cat, _MCT) or cat.connection_id != row.connection_id or cat.is_deleted != 0 or not cat.enabled:
            raise _conflict("MCP 工具已停用或下线，请重新同步连接")
        if row.input_schema_hash != _catalog_schema_hash(cat):
            raise _conflict("MCP 工具参数结构已变更，请重新提交运行")
        eff_eff = ToolEffect.WRITE if cat.effect == ToolEffect.WRITE else row.effect
        in_schema = dict(cat.input_schema) if isinstance(cat.input_schema, dict) else {}
    else:
        eff_eff, in_schema = row.effect, {}
    st = P.parse_stored_mcp_policy(row.approval_policy)
    lt = str(live_scope_tier) if (live_scope_tier is not _UNSET and live_scope_tier is not None) else None
    escope = narrow_access_tier(st.scope_access_tier, lt) if (st.scope_access_tier is not None or lt is not None) else None
    ra = bool(arun and arun.require_mcp_approval)
    pkw: dict[str, Any] = dict(effect=eff_eff, actor_id=c_act, binding_approval_mode=st.binding_mode, grant_access_tier=dec.get("grant_access_tier"))
    pol = P.mcp_approval_policy(conn, **pkw, scope_access_tier=escope, require_all=ra, settings=settings)
    tightened = (
        pol.get("source") == "invalid_policy"
        or (not st.is_denied and pol.get("outcome") == ToolAuthOutcome.DENY.value)
        or (row.requires_approval is False and pol["requires_approval"])
    )
    if not allow_policy_tightening and tightened:
        raise _conflict("MCP 审批策略已收紧，请重新提交运行")
    return ResolvedRunMcpTool(
        row=row, connection=conn, input_schema=in_schema, grant_access_tier=dec.get("grant_access_tier"), effective_effect=ToolEffect(eff_eff)
    )


async def load_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    live_scope_tier: str | None = None,
    skip_invalid: bool = False,
    allow_policy_tightening: bool = False,
    check_catalog: bool = True,
) -> list[ResolvedRunMcpTool]:
    if not (rows := list((await db.scalars(select(_RMT).where(_RMT.run_id == run_id).order_by(_RMT.id))).all())):
        return []
    arun, cids = (run if run is not None else await db.get(AgentRun, run_id)), [r.connection_id for r in rows]
    has_act = arun is not None and (arun.credential_actor_id is not None or arun.triggered_by_user_id is not None)
    actors: tuple[int, ...] = (
        (*P.resolve_mcp_actors(owner_id=arun.owner_id, credential_actor_id=arun.credential_actor_id, triggered_by_user_id=arun.triggered_by_user_id), actor_id)
        if has_act and arun
        else (actor_id,)
    )
    by_id, gpair, spair = await _load_conns_and_grants(
        db, cids, actors, space_id=(arun.space_id if arun is not None else None), tenant_id=(int(arun.tenant_id) if arun is not None else None)
    )
    crows = (await db.scalars(select(_MCT).where(_MCT.connection_id.in_(list(dict.fromkeys(cids)))))).all() if check_catalog else ()
    cat_by_id, cat_by_pair, resolved = {t.id: t for t in crows}, {(t.connection_id, t.remote_name): t for t in crows}, []
    for row in rows:
        conn = by_id.get(row.connection_id)
        c_act = _run_conn_actor(arun, conn, actor_id) if conn is not None else actor_id
        ctool = None
        if check_catalog:
            ctool = cat_by_id.get(row.connection_tool_id) if row.connection_tool_id is not None else cat_by_pair.get((row.connection_id, row.remote_name))
        try:
            gr, hs = gpair.get((row.connection_id, c_act), ()), ((row.connection_id, c_act) in spair)
            kw: dict[str, Any] = dict(run=arun, settings=settings, connection=conn, grants=gr, has_user_secret=hs, catalog_tool=ctool)
            kw.update(live_scope_tier=live_scope_tier, allow_policy_tightening=allow_policy_tightening, check_catalog=check_catalog)
            resolved.append(await _validate_run_mcp_tool(db, row, actor_id, **kw))
        except CustomException:
            if not skip_invalid:
                raise
    return resolved


async def load_run_mcp_tool(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    connection_id: int,
    remote_name: str,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    live_scope_tier: str | None = None,
    allow_policy_tightening: bool = False,
) -> ResolvedRunMcpTool:
    if (row := await db.scalar(select(_RMT).where(_RMT.run_id == run_id, _RMT.connection_id == connection_id, _RMT.remote_name == remote_name))) is None:
        raise _conflict("MCP 工具授权已失效")
    return await _validate_run_mcp_tool(
        db, row, actor_id, run=run, settings=settings, live_scope_tier=live_scope_tier, allow_policy_tightening=allow_policy_tightening
    )


async def has_non_public_shared_run_mcp_connection(db: AsyncSession, run_id: str) -> bool:
    q = select(_MC).join(_RMT, _RMT.connection_id == _MC.id).where(_RMT.run_id == run_id, _RMT.is_deleted == 0)
    return any(P.is_personal_mcp_connection(c) for c in (await db.scalars(q)).all())
