# -*- coding: utf-8 -*-
"""供应商连接、逻辑模型目录、多槽位默认模型、引用迁移与治理发布适配器领域服务（v2）。"""

from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import nullcontext, suppress
import hashlib
import json
from typing import Any, Literal, NoReturn, TypeVar
from pydantic import SecretStr
import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession as _DB
from app.core.credentials import decrypt_provider_credentials, encrypt_provider_credentials
from app.core.custom_exception import CustomException
import app.core.enums.governance as G
import app.core.enums.model as M
from app.core.registry import PluginSlot
from app.core.security import RequestActorContext
from app.core.tenant import system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog as _MC, ModelDefaultSlotBinding as _MDSB, ProviderConnection as _PC
import app.schemas.provider as S
import app.services.auth.grants as grants
from app.services.auth.hooks import AssetPublicationMeta, register_asset_publication_adapter, register_grant_target_validator
from app.services.auth.identity import audit
from app.services.auth.tenants import list_tenants
import app.services.providers.availability as A
from app.services.providers.client_pool import get_provider_client_pool
import app.services.providers.dialects as D
from app.services.providers.gateway import build_model_target
from app.services.providers.probe import probe_model, probe_provider

_Actor = RequestActorContext | None
_E = TypeVar("_E", _PC, _MC)
_MK_ALL, _PK, _MDS, _MK = [M.ModelKind.CHAT, M.ModelKind.EMBEDDING, M.ModelKind.RERANK], M.ProviderKind, M.ModelDefaultSlot, M.ModelKind
_K1 = (
    _PK.OPENAI_CHAT,
    "OpenAI Chat Completions (/chat/completions)",
    "标准 OpenAI Chat Completions 协议（兼容 OpenAI、DeepSeek、vLLM、SGLang、MindIE、TEI 等网关）",
    "http://127.0.0.1:8000/v1",
)
_K2 = (
    _PK.OPENAI_RESPONSES,
    "OpenAI Responses API (/responses)",
    "OpenAI 官方 Responses 协议，原生支持推理条目、结构化输出与工具调用流",
    "https://api.openai.com/v1",
)
_KIND_ROWS = (_K1, _K2)
PROVIDER_KINDS: tuple[S.ProviderKindOut, ...] = tuple(
    S.ProviderKindOut(kind=k, display_name=n, supported_model_kinds=_MK_ALL, description=d, suggested_base_url=u) for k, n, d, u in _KIND_ROWS
)
_SLOT_KINDS = {_MDS.CHAT: _MK.CHAT, _MDS.SUMMARY: _MK.CHAT, _MDS.EMBEDDING: _MK.EMBEDDING, _MDS.RERANK: _MK.RERANK}
_USAGE_FIELDS: tuple[Literal["default", "summary", "fallback"], ...] = ("default", "summary", "fallback")
_PASSTHROUGH = frozenset("user_id username session_id thread_id run_id trace_id tenant_id tenant_slug employee_no org_code".split())
_SECRETS = ("api_key", "access_key", "secret_key", "client_id", "client_secret")
_P_REQ = {"name", "kind", "auth_type", "connect_timeout_seconds", "first_token_timeout_seconds", "stream_idle_timeout_seconds", "status"}
_P_COPY = {"kind", "connect_timeout_seconds", "first_token_timeout_seconds", "stream_idle_timeout_seconds", "max_concurrency", "remark", "status"}
_M_REQ = {"external_id", "display_name", "model_kind", "status"}
_M_COPY = {"model_kind", "context_window", "max_output_tokens", "embedding_dimensions", "status"}
_REF_TABLES = (("loom_project", ("default_model_id",)), ("loom_collab_space", ("default_model_id", "router_model_id")), ("loom_automation", ("model_id",)))
_SNAP_KEYS = ("external_id", "display_name", "context_window", "standard_model", "max_output_tokens", "embedding_dimensions")
ProviderInvalidationBroadcaster = Callable[..., Awaitable[None]]
_PROVIDER_INVALIDATION_BROADCASTER: PluginSlot[ProviderInvalidationBroadcaster] = PluginSlot("providers.catalog.invalidation_broadcaster")


def _err(status: int, code: str, detail: str, data: Any = None) -> NoReturn:
    raise CustomException(status_code=status, error_code=code, detail=detail, data=data)


def _check(cond: bool, status: int, code: str, detail: str, data: Any = None) -> None:
    if cond:
        _err(status, code, detail, data)


def _scope(cross: bool, reason: str):
    return system_cross_tenant_scope(reason) if cross else nullcontext()


def _tcond(col: Any, tid: int | None) -> list[Any]:
    return [col == int(tid)] if tid is not None else []


def _perms(actor: _Actor, tid: int | None) -> tuple[bool, bool]:
    if not actor:
        return False, False
    same = tid is not None and int(tid) == int(actor.tenant_id)
    adm = actor.is_platform_admin
    hp = actor.has_permission
    return adm or (same and hp(G.PermissionCode.PROVIDER_MANAGE)), adm or ((tid is None or same) and hp(G.PermissionCode.MODEL_GRANT))


def _prov_refs(pid: int, mids: list[int], total_agents: int, refs: Mapping[int, S.ModelReferencesOut]) -> S.ProviderReferencesOut:
    return S.ProviderReferencesOut(provider_id=pid, model_ids=mids, total_agents=total_agents, models=[refs[i] for i in mids if i in refs])


def list_provider_kinds() -> list[S.ProviderKindOut]:
    return list(PROVIDER_KINDS)


def register_provider_invalidation_broadcaster(broadcaster: ProviderInvalidationBroadcaster | None) -> None:
    _PROVIDER_INVALIDATION_BROADCASTER.set(broadcaster)


async def _opt(db: _DB, cls: type[_E], rid: int) -> _E | None:
    return row if (row := await db.get(cls, int(rid))) is not None and row.is_deleted == 0 else None


async def _get(db: _DB, cls: type[_E], rid: int) -> _E:
    return row if (row := await _opt(db, cls, rid)) is not None else _err(404, "NOT_FOUND", "供应商连接不存在" if cls is _PC else "模型不存在")


async def _load_mut(db: _DB, cls: type[_E], rid: int, actor: _Actor, label: str, ver: int | None = None) -> _E:
    e = await _get(db, cls, rid)
    _check(e.tenant_id is None and actor is not None and not actor.is_platform_admin, 403, "FORBIDDEN", f"仅平台超级管理员可管理平台级{label}")
    _check(ver is not None and e.version != ver, 412, "ETAG_MISMATCH", f"{label}版本已变化，请刷新后重试")
    return e


async def _load_vis(db: _DB, mid: int, actor: _Actor) -> _MC:
    m = await _get(db, _MC, mid)
    hidden = m.tenant_id is None and actor is not None and not actor.is_platform_admin
    denied = hidden and (m.published_version is None or not await grants.has_platform_grant_for_tenant(db, actor.tenant_id, G.ResourceType.MODEL, int(m.id)))
    _check(denied, 404, "NOT_FOUND", "模型不存在")
    return m


async def _db_write(db: _DB, *, commit: bool) -> None:
    try:
        await (db.commit() if commit else db.flush())
    except IntegrityError:
        await db.rollback()
        _err(409, "CONFLICT", "连接名称或模型 ID 已存在")


async def _p_models(db: _DB, pid: int) -> list[_MC]:
    return list((await db.scalars(sa.select(_MC).where(_MC.provider_id == pid, _MC.is_deleted == 0).order_by(_MC.id))).all())


def _ser_prov(p: _PC, actor: _Actor = None) -> S.ProviderOut:
    sc = G.AssetOwnerScope.PLATFORM if p.tenant_id is None else G.AssetOwnerScope.TENANT
    return S.ProviderOut.model_validate(p).model_copy(update={"owner_scope": sc, "can_edit": _perms(actor, p.tenant_id)[0]})


def _patch_fields(entity: Any, body: Any, req: set[str], opt: tuple[str, ...], strip_keys: Collection[str] = ()) -> None:
    for name in (n for n in (*req, *opt) if n in body.model_fields_set):
        _check((val := getattr(body, name)) is None and name in req, 422, "VALIDATION_ERROR", "必填字段不能为空")
        setattr(entity, name, val.strip() if name in strip_keys and isinstance(val, str) else val)


async def _commit_audit(db: _DB, e: _PC | _MC, action: str, actor_id: int, reason: str, *, flush: bool = False, refresh: bool = True, stmt: Any = None) -> None:
    with _scope(e.tenant_id is None, reason):
        if flush:
            await _db_write(db, commit=False)
        if stmt is not None:
            await db.execute(stmt)
        audit(db, action, actor_id=actor_id, target_id=e.id, tenant_id=e.tenant_id)
        await _db_write(db, commit=True)
        if refresh:
            await db.refresh(e)


async def _scan_refs(
    db: _DB, models: Sequence[_MC], owner: _PC | _MC, actor: _Actor = None
) -> tuple[dict[int, S.ModelReferencesOut], dict[int, AgentConfig], dict[int, dict[int, set[str]]]]:
    if not (mids := [int(m.id) for m in models]):
        return {}, {}, {}
    cross = owner.tenant_id is None and (actor is None or actor.is_platform_admin)
    ftid = int(owner.tenant_id) if owner.tenant_id is not None else (int(actor.tenant_id) if actor and not actor.is_platform_admin else None)
    tset, agents, usages = set(mids), dict[int, AgentConfig](), {mid: dict[int, set[str]]() for mid in mids}
    with _scope(cross, "model_reference_scan"):
        aq = sa.select(AgentConfig).where(AgentConfig.is_deleted == 0, *_tcond(AgentConfig.tenant_id, ftid)).order_by(AgentConfig.id)
        for ag in (await db.scalars(aq)).all():
            sn = ag.published_snapshot if isinstance(ag.published_snapshot, Mapping) else {}
            for d, s, fb in (
                (ag.default_model_id, ag.summary_model_id, ag.fallback_model_ids),
                (sn.get("default_model_id"), sn.get("summary_model_id"), sn.get("fallback_model_ids")),
            ):
                for r, f in ((d, "default"), (s, "summary"), *((x, "fallback") for x in (fb if isinstance(fb, list) else ()))):
                    if type(r) is int and r in tset:
                        usages[r].setdefault(int(ag.id), set()).add(f)
                        agents[int(ag.id)] = ag
        tids = {int(ag.tenant_id) for ag in agents.values() if ag.tenant_id is not None}
        tnames = {t.id: t.name for t in (await list_tenants(db, page=1, page_size=500)).items if t.id in tids} if tids else {}
        slots_m: dict[int, set[str]] = defaultdict(set)
        for mid, sv in (await db.execute(sa.select(_MDSB.model_id, _MDSB.slot).where(_MDSB.model_id.in_(mids), *_tcond(_MDSB.tenant_id, ftid)))).all():
            slots_m[int(mid)].add(str(sv))
        tcnts: dict[str, dict[int, int]] = {}
        for tn, cols in _REF_TABLES:
            if (tbl := Base.metadata.tables.get(tn)) is not None:
                seen: dict[int, set[str]] = defaultdict(set)
                q = sa.select(tbl.c.id, *(tbl.c[c] for c in cols)).where(
                    tbl.c.is_deleted == 0, sa.or_(*(tbl.c[c].in_(mids) for c in cols)), *_tcond(tbl.c.tenant_id, ftid)
                )
                for row in (await db.execute(q)).all():
                    for val in row[1:]:
                        if type(val) is int and val in tset:
                            seen[val].add(str(row[0]))
                tcnts[tn] = {mid: len(ids) for mid, ids in seen.items()}

        def _ag_ref(aid: int, fs: set[str]) -> S.ModelAgentReferenceOut:
            ag = agents[aid]
            tid = int(ag.tenant_id) if ag.tenant_id is not None else None
            tn = tnames.get(tid) if tid is not None else None
            return S.ModelAgentReferenceOut(
                agent_id=aid, name=ag.name, owner_id=int(ag.owner_id), tenant_id=tid, tenant_name=tn, usage_fields=[f for f in _USAGE_FIELDS if f in fs]
            )

        def _m_ref(mid: int) -> S.ModelReferencesOut:
            pc, sc, ac = (tcnts.get(t, {}).get(mid, 0) for t in ("loom_project", "loom_collab_space", "loom_automation"))
            ds, ags = [s for s in _MDS if s.value in slots_m[mid]], [_ag_ref(a, fs) for a, fs in sorted(usages[mid].items())]
            return S.ModelReferencesOut(
                model_id=mid, total_agents=len(usages[mid]), default_slots=ds, project_count=pc, space_count=sc, automation_count=ac, agents=ags
            )

        refs = {mid: _m_ref(mid) for mid in mids}
        return refs, agents, usages


async def _plat_granted_tids(db: _DB, mid: int, tids: Collection[int]) -> set[int]:
    if not (uniq := {int(t) for t in tids}):
        return set()
    now, out = shanghai_now(naive=True), set[int]()
    for g in await grants.list_resource_grants(db, resource_type=G.ResourceType.MODEL, resource_id=mid):
        if g.tenant_id is None and (g.expires_at is None or g.expires_at > now):
            if g.grantee_type == G.GranteeType.PLATFORM_ALL.value and g.grantee_id == "*":
                return uniq
            if g.grantee_type == G.GranteeType.TENANT.value and g.grantee_id.isdecimal() and int(g.grantee_id) in uniq:
                out.add(int(g.grantee_id))
    return out


def _rewrite_refs(d: dict[str, Any], src_id: int, rep_id: int | None) -> bool:
    ch = False
    for f in ("default_model_id", "summary_model_id"):
        if d.get(f) == src_id:
            d[f], ch = rep_id, True
    if isinstance(raw := d.get("fallback_model_ids"), list) and src_id in raw:
        cands = ((rep_id if rep_id != d.get("default_model_id") else None) if x == src_id else x for x in raw if type(x) is int)
        d["fallback_model_ids"], ch = list(dict.fromkeys(x for x in cands if x is not None)), True
    return ch


async def _migrate_tx(
    db: _DB,
    sources: Sequence[_MC],
    *,
    excluded: set[int],
    migs: Mapping[int, S.ModelMigrationIn],
    agents: Mapping[int, AgentConfig],
    usages: Mapping[int, Mapping[int, set[str]]],
    actor: _Actor,
    actor_id: int,
) -> dict[str, int]:
    if not (src_list := list(sources)):
        return dict.fromkeys(("migrated_agents", "cleared_slots", "updated_projects", "updated_spaces", "updated_automations"), 0)
    src_map = {int(m.id): m for m in src_list}
    with _scope(any(m.tenant_id is None for m in src_list), "atomic_model_migration"):
        g_tgts, a_tgts, pairs, tgts = {}, {}, dict[tuple[int, int], list[Any]](), dict[int, _MC]()
        for src in src_list:
            sid, mig, ref_a = int(src.id), migs.get(int(src.id)) or S.ModelMigrationIn(mode="follow_conversation"), usages.get(int(src.id), {})
            g_tgts[sid] = gtid = mig.target_model_id if mig.mode == "replace" else None
            need_tgt = mig.mode == "replace" and gtid is None and (any(a not in mig.agent_overrides for a in ref_a) or (not ref_a and not mig.agent_overrides))
            _check(need_tgt, 422, "VALIDATION_ERROR", "replace 迁移模式必须指定 target_model_id 或 agent_overrides")
            for aid in ref_a:
                a_tgts[(sid, aid)] = rep = mig.agent_overrides.get(aid, gtid)
                if rep is not None:
                    st = pairs.setdefault((sid, int(rep)), [set(), False])
                    st[1] |= bool(mig.inherit_tenant_grants)
                    if (at := agents[aid].tenant_id) is not None:
                        st[0].add(int(at))
            if gtid is not None:
                st = pairs.setdefault((sid, int(gtid)), [set(), False])
                st[1] |= bool(mig.inherit_tenant_grants)
                for tn, cols in _REF_TABLES:
                    if (tbl := Base.metadata.tables.get(tn)) is not None:
                        q = (
                            sa.select(tbl.c.tenant_id)
                            .distinct()
                            .where(tbl.c.is_deleted == 0, sa.or_(*(tbl.c[c] == sid for c in cols)), *_tcond(tbl.c.tenant_id, src.tenant_id))
                        )
                        st[0].update(int(x) for x in (await db.scalars(q)).all() if x is not None)
        for (sid, tid), (aff, inh) in pairs.items():
            if tid not in tgts:
                _check(tid in excluded, 409, "INVALID_MIGRATION_TARGET", "迁移目标模型不能是当前待停用或待删除的模型")
                tgt, prov = await _get(db, _MC, tid), None
                prov = await _opt(db, _PC, tgt.provider_id)
                _check(tgt.status != 1 or prov is None or prov.status != 1, 409, "INVALID_MIGRATION_TARGET", f"迁移目标模型 #{tid} 或其所属通道未启用")
                _check(bool(notice := A.model_availability_notice(tgt)), 409, "INVALID_MIGRATION_TARGET", f"迁移目标模型 #{tid} 存在访问故障：{notice}")
                tgts[tid] = tgt
            sm, tm = src_map[sid], tgts[tid]
            _check(M.ModelKind(tm.model_kind) != M.ModelKind(sm.model_kind), 409, "MODEL_KIND_MISMATCH", f"迁移目标模型 #{tid} 的模态类别必须与原模型一致")
            if sm.tenant_id is not None and tm.tenant_id is not None:
                _check(int(tm.tenant_id) != int(sm.tenant_id), 409, "INVALID_MIGRATION_TARGET", "迁移目标模型不属于当前租户")
            elif sm.tenant_id is None and tm.tenant_id is not None:
                fgn = sorted(t for t in aff if t != int(tm.tenant_id))
                d = {"target_model_id": tid, "missing_tenant_ids": fgn}
                _check(bool(fgn), 409, "INVALID_MIGRATION_TARGET", "跨租户引用的平台模型不能替换为单一租户私有模型", d)
            elif (req := ({int(sm.tenant_id)} if sm.tenant_id is not None else aff)) and (missing := sorted(req - await _plat_granted_tids(db, tid, req))):
                msg = "当前租户尚未获得目标平台模型的使用授权" if sm.tenant_id is not None else "目标平台模型尚未授权给所有受影响租户"
                d = {"target_model_id": tid, "missing_tenant_ids": missing}
                _check(not (sm.tenant_id is None and inh and (actor is None or actor.is_platform_admin)), 409, "TARGET_MODEL_MISSING_TENANT_GRANT", msg, d)
                g1: dict[str, Any] = dict(tenant_id=None, resource_type=G.ResourceType.MODEL, resource_id=tid, grantee_type=G.GranteeType.TENANT)
                g2: dict[str, Any] = dict(access_level=G.GrantAccessLevel.USE, granted_by_user_id=actor_id, skip_validators=True)
                for mt in missing:
                    await grants.upsert_resource_grant(db, grantee_id=str(mt), **g1, **g2)
        mut_a, now, cleared, upd_t = set[int](), shanghai_now(naive=True), 0, defaultdict(set)
        for (sid, aid), rep in a_tgts.items():
            ag = agents[aid]
            cur = {"default_model_id": ag.default_model_id, "summary_model_id": ag.summary_model_id, "fallback_model_ids": ag.fallback_model_ids}
            if ch := _rewrite_refs(cur, sid, rep):
                ag.default_model_id, ag.summary_model_id, ag.fallback_model_ids = cur["default_model_id"], cur["summary_model_id"], cur["fallback_model_ids"]
            if isinstance(ag.published_snapshot, Mapping) and _rewrite_refs(snap := dict(ag.published_snapshot), sid, rep):
                ag.published_snapshot, ch = snap, True
            if ch and aid not in mut_a:
                mut_a.add(aid)
                ag.version += 1
        for src in src_list:
            sid, rep = int(src.id), g_tgts.get(int(src.id))
            rc = await db.execute(sa.delete(_MDSB).where(_MDSB.model_id == sid, *_tcond(_MDSB.tenant_id, src.tenant_id)))
            cleared += int(getattr(rc, "rowcount", 0) or 0)
            for tn, cols in _REF_TABLES:
                if (tbl := Base.metadata.tables.get(tn)) is not None:
                    for col in cols:
                        q = sa.select(tbl.c.id).where(tbl.c.is_deleted == 0, tbl.c[col] == sid, *_tcond(tbl.c.tenant_id, src.tenant_id))
                        if ids := [str(r) for r in (await db.scalars(q)).all()]:
                            await db.execute(sa.update(tbl).where(tbl.c.id.in_(ids)).values({col: rep, "version": tbl.c.version + 1, "update_time": now}))
                            upd_t[tn].update(ids)
        await db.flush()
        pr, sp, au = len(upd_t["loom_project"]), len(upd_t["loom_collab_space"]), len(upd_t["loom_automation"])
        return {"migrated_agents": len(mut_a), "cleared_slots": cleared, "updated_projects": pr, "updated_spaces": sp, "updated_automations": au}


def _apply_creds(p: _PC, body: S.ProviderCreateIn | S.ProviderUpdateIn) -> bool:
    if not ((fields := body.model_fields_set) & {*_SECRETS, "custom_headers"}):
        return False
    cur = decrypt_provider_credentials(p.encrypted_credentials)
    upd: dict[str, Any] = {
        k: (v.get_secret_value().strip() if isinstance(v := getattr(body, k), SecretStr) else None) if k in fields else cur[k] for k in _SECRETS
    }
    upd["secret_headers"] = (
        {str(n): v.get_secret_value() for n, v in (body.custom_headers or {}).items()} if "custom_headers" in fields else dict(cur["secret_headers"])
    )
    if "custom_headers" in fields:
        D.validate_headers(upd["secret_headers"])
    if upd == cur:
        return False
    p.encrypted_credentials = encrypt_provider_credentials(upd)
    p.has_api_key, p.has_custom_headers = bool(upd["api_key"] or upd["access_key"] or upd["client_secret"]), bool(upd["secret_headers"])
    return True


def _validate_auth_cfg(cfg: dict[str, Any]) -> dict[str, Any]:
    out = dict(cfg or {})
    for key, msg, check_val in (
        ("static_headers", "static_headers 须为字符串键值对象", lambda v: isinstance(v, str)),
        ("passthrough_headers", "passthrough_headers 仅支持映射到受控上下文字段", lambda v: v in _PASSTHROUGH),
    ):
        if (mp := out.get(key)) is not None:
            _check(not isinstance(mp, dict) or any(not isinstance(k, str) or not check_val(v) for k, v in mp.items()), 422, "VALIDATION_ERROR", msg)
            D.validate_headers(mp if key == "static_headers" else {k: "sample" for k in mp})
    return out


async def _invalidate_provider(pid: int, *, abort: bool, reason: str, revoked_ver: int | None = None) -> None:
    await get_provider_client_pool().invalidate_async(pid, abort_active=abort, reason=reason, revoked_version=revoked_ver)
    if (bc := _PROVIDER_INVALIDATION_BROADCASTER.get()) is not None:
        with suppress(Exception):
            await bc(provider_id=pid, abort_active=abort, reason=reason, revoked_version=revoked_ver)


async def create_provider(db: _DB, actor_id: int, body: S.ProviderCreateIn, *, actor: _Actor = None) -> S.ProviderOut:
    is_plat, name = body.scope == G.AssetOwnerScope.PLATFORM, body.name.strip()
    _check(is_plat and (actor is None or not actor.is_platform_admin), 403, "FORBIDDEN", "仅平台超级管理员可创建平台级推理通道")
    _pat, tid = M.ProviderAuthType, (None if is_plat else (actor.tenant_id if actor else None))
    cands = ((body.access_key or body.secret_key, _pat.HMAC_AK_SK), (body.client_id or body.client_secret, _pat.OAUTH2_CLIENT_CREDENTIALS))
    cands += ((body.api_key, _pat.BEARER), (body.custom_headers, _pat.STATIC_HEADERS))
    at, url, acfg = body.auth_type or next((t for ok, t in cands if ok), _pat.NONE), D.validate_base_url(body.base_url), _validate_auth_cfg(body.auth_config)
    base: dict[str, Any] = dict(tenant_id=tid, name=name, name_key=name.lower(), base_url=url, auth_type=at, auth_config=acfg)
    p = _PC(**base, version=1, is_deleted=0, creator_id=actor_id, **body.model_dump(include=_P_COPY))
    _apply_creds(p, body)
    db.add(p)
    await _commit_audit(db, p, "provider.created", actor_id, "create_platform_provider", flush=True)
    return _ser_prov(p, actor)


async def list_providers(
    db: _DB, *, page: int = 1, page_size: int = 20, kind: M.ProviderKind | None = None, status: int | None = None, actor: _Actor = None
) -> S.ProviderPageOut:
    c = [_PC.is_deleted == 0, *([_PC.kind == kind] if kind is not None else []), *([_PC.status == status] if status is not None else [])]
    total = int(await db.scalar(sa.select(sa.func.count()).select_from(_PC).where(*c)) or 0)
    rows = (await db.scalars(sa.select(_PC).where(*c).order_by(_PC.id).offset((page - 1) * page_size).limit(page_size))).all()
    return S.ProviderPageOut(items=[_ser_prov(r, actor) for r in rows], total=total, page=page, page_size=page_size)


async def get_provider_detail(db: _DB, provider_id: int, *, actor: _Actor = None) -> S.ProviderOut:
    return _ser_prov(await _get(db, _PC, provider_id), actor)


async def get_provider_references(db: _DB, provider_id: int, *, actor: _Actor = None) -> S.ProviderReferencesOut:
    p, models = await _get(db, _PC, provider_id), await _p_models(db, provider_id)
    refs, agents, _ = await _scan_refs(db, models, p, actor)
    return _prov_refs(p.id, [int(m.id) for m in models], len(agents), refs)


async def update_provider(db: _DB, provider_id: int, actor_id: int, body: S.ProviderUpdateIn, *, expected_version: int, actor: _Actor = None) -> S.ProviderOut:
    p = await _load_mut(db, _PC, provider_id, actor, "推理通道", expected_version)
    fields, prev_id = body.model_fields_set, (p.base_url, p.kind)
    _patch_fields(p, body, _P_REQ, ("max_concurrency", "remark"), ("name",))
    p.name_key = p.name.lower() if "name" in fields else p.name_key
    if "base_url" in fields:
        p.base_url = D.validate_base_url(body.base_url) if body.base_url is not None else _err(422, "VALIDATION_ERROR", "接口地址不能为空")
    if "auth_config" in fields:
        p.auth_config = _validate_auth_cfg(body.auth_config) if body.auth_config is not None else _err(422, "VALIDATION_ERROR", "认证配置不能为 null")
    creds_ch, ep_ch, models = _apply_creds(p, body), prev_id != (p.base_url, p.kind), await _p_models(db, p.id)
    mids = [int(m.id) for m in models]
    if "status" in fields and body.status == 0 and models:
        refs, agents, _ = await _scan_refs(db, models, p)
        data = _prov_refs(p.id, mids, len(agents), refs).model_dump(mode="json")
        _check(bool(agents), 409, "PROVIDER_IN_USE", "通道下模型仍被 Agent 引用，请使用停用迁移接口或先更换", data)
    p.version += 1
    stmt = None
    if mids and ep_ch:
        stmt = (
            sa.update(_MC).where(_MC.id.in_(mids)).values(probe_status=M.ModelProbeStatus.IDLE.value, availability_failure=None, availability_checked_at=None)
        )
    elif mids and creds_ch:
        stmt = (
            sa.update(_MC)
            .where(_MC.id.in_(mids), _MC.availability_failure.in_(("model_authentication", "model_access_denied")))
            .values(availability_failure=None, availability_checked_at=None)
        )
    await _commit_audit(db, p, "provider.updated", actor_id, "update_platform_provider", flush=True, stmt=stmt)
    abort = bool(creds_ch or p.status == 0)
    rver = int(p.version) if p.status == 0 else max(0, int(p.version) - 1)
    await _invalidate_provider(p.id, abort=abort, reason="credentials_revoked" if abort else "config_changed", revoked_ver=rver)
    return _ser_prov(p, actor)


async def deactivate_provider(
    db: _DB, provider_id: int, actor_id: int, body: S.ProviderDeactivateIn | None = None, *, expected_version: int, actor: _Actor = None
) -> S.ProviderDeactivateOut:
    p, models = await _load_mut(db, _PC, provider_id, actor, "推理通道", expected_version), await _p_models(db, provider_id)
    mids, (refs, agents, usages) = [int(m.id) for m in models], await _scan_refs(db, models, p)
    migs = {mid: pol for m in models if (pol := (body.per_model.get(mid := int(m.id)) or body.migration) if body else None) is not None}
    data = _prov_refs(p.id, mids, len(agents), refs).model_dump(mode="json")
    _check(any(mid not in migs and refs[mid].total_agents > 0 for mid in mids), 409, "PROVIDER_IN_USE", "通道下存在被 Agent 引用的模型且未提供迁移策略", data)
    cnts = await _migrate_tx(db, models, excluded=set(mids), migs=migs, agents=agents, usages=usages, actor=actor, actor_id=actor_id)
    p.status, p.version = 0, p.version + 1
    await _commit_audit(db, p, "provider.deactivated", actor_id, "deactivate_platform_provider", refresh=False)
    await _invalidate_provider(p.id, abort=True, reason="provider_deactivated", revoked_ver=int(p.version))
    return S.ProviderDeactivateOut(provider_id=p.id, status=0, **cnts)


async def delete_provider(db: _DB, provider_id: int, actor_id: int, *, expected_version: int, actor: _Actor = None) -> None:
    p = await _load_mut(db, _PC, provider_id, actor, "推理通道", expected_version)
    has_m = await db.scalar(sa.select(_MC.id).where(_MC.provider_id == p.id, _MC.is_deleted == 0).limit(1)) is not None
    _check(has_m, 409, "PROVIDER_IN_USE", "该连接仍关联模型，不能删除")
    p.is_deleted, p.status, p.version, p.name_key = p.id, 0, p.version + 1, f"deleted_{p.id}_{p.name_key}"[:128]
    await _commit_audit(db, p, "provider.deleted", actor_id, "delete_platform_provider", refresh=False)
    await _invalidate_provider(p.id, abort=True, reason="provider_deleted", revoked_ver=int(p.version))


async def _probe_sync(db: _DB, pid: int, actor: _Actor, *, models_only: bool) -> tuple[S.ConnectionTestOut, set[str]]:
    p = await _load_mut(db, _PC, pid, actor, "推理通道")
    snap = _PC(**{c.key: (dict(getattr(p, c.key) or {}) if c.key == "auth_config" else getattr(p, c.key)) for c in _PC.__table__.columns})
    await db.rollback()
    res, existing, dirty = await probe_provider(snap), set[str](), False
    if keys := (res.models if models_only else list(res.model_context_windows)):
        for row in (await db.scalars(sa.select(_MC).where(_MC.provider_id == pid, _MC.external_id.in_(keys), _MC.is_deleted == 0))).all():
            existing.add(row.external_id)
            if (cw := res.model_context_windows.get(row.external_id)) is not None and cw > 0 and row.probed_context_window != cw:
                row.probed_context_window, dirty = cw, True
    if models_only and dirty:
        await db.commit()
    return res, existing


async def test_provider_connection(db: _DB, provider_id: int, actor_id: int, *, actor: _Actor = None) -> S.ConnectionTestOut:
    res, _ = await _probe_sync(db, provider_id, actor, models_only=False)
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider_id)
    await db.commit()
    return res


async def discover_provider_models(db: _DB, provider_id: int, *, actor: _Actor = None) -> S.ModelDiscoveryOut:
    pr, existing = await _probe_sync(db, provider_id, actor, models_only=True)

    def _dm(mid: str) -> S.DiscoveredModelOut:
        dn, cw = pr.model_names.get(mid, mid)[:128], pr.model_context_windows.get(mid)
        return S.DiscoveredModelOut(
            external_id=mid, display_name=dn, inferred_kind=D.infer_model_kind(mid), detected_context_window=cw, already_added=mid in existing
        )

    kw: dict[str, Any] = dict(
        available=pr.available, latency_ms=pr.latency_ms, upstream_status_code=pr.upstream_status_code, model_count=pr.model_count, failure=pr.failure
    )
    return S.ModelDiscoveryOut(**kw, models=[_dm(mid) for mid in pr.models])


def search_standard_models(*, q: str | None = None, provider_id: str | None = None, limit: int = 50) -> list[S.StandardModelOut]:
    return [S.StandardModelOut.model_validate(s, from_attributes=True) for s in D.list_standard_models(q=q, provider_id=provider_id, limit=limit)]


def _norm_std(raw: str | None) -> str | None:
    try:
        return D.normalize_standard_model_id(raw)
    except ValueError as exc:
        _err(422, "VALIDATION_ERROR", str(exc))


async def _ser_models(
    db: _DB, models: Sequence[_MC], *, elig_map: dict[int, tuple[bool, Any, str | None]] | None = None, actor: _Actor = None
) -> list[S.ModelOut]:
    if not (mlist := list(models)):
        return []
    ids, pids = [int(m.id) for m in mlist], sorted({int(m.provider_id) for m in mlist if m.provider_id})
    provs = {int(p.id): p for p in (await db.scalars(sa.select(_PC).where(_PC.id.in_(pids), _PC.is_deleted == 0))).all()} if pids else {}
    slots_m, share_m = await A.load_default_slots_by_model(db, ids), await grants.compute_share_scopes(db, resource_type=G.ResourceType.MODEL, resource_ids=ids)
    tid, _ = await A.resolve_grant_principal_context(db, actor=actor)
    pending: dict[int, str] = {}
    if (tbl := Base.metadata.tables.get("loom_approval_ticket")) is not None:
        c = tbl.c
        w = (c.resource_type == G.ResourceType.MODEL.value, c.resource_id.in_(ids), c.state == G.ApprovalTicketState.PENDING.value)
        w += (c.is_deleted == 0, *_tcond(c.tenant_id, tid))
        for rid, tkid in (await db.execute(sa.select(c.resource_id, c.id).where(*w).order_by(c.create_time.desc(), c.id.desc()))).all():
            pending.setdefault(int(rid), str(tkid))

    def _one(m: _MC) -> S.ModelOut:
        prov, mid, _aps, _mps, _cap = provs.get(int(m.provider_id)), int(m.id), G.AssetPublishStatus, M.ModelProbeStatus, M.ModelCapability
        pk, elig, ptid = (prov.kind if prov else _PK.OPENAI_CHAT), (elig_map.get(mid) if elig_map else None), pending.get(mid)
        nat, eff = [_cap(c) for c in A.native_capabilities(m, provider_kind=pk)], [_cap(c) for c in A.effective_capabilities(m, provider_kind=pk)]
        ov, pver, (ce, cg) = (
            {_cap(k): bool(v) for k, v in (m.capability_overrides or {}).items()},
            (int(m.published_version) if m.published_version is not None else None),
            _perms(actor, m.tenant_id),
        )
        unpub = bool(pver is not None and int(m.version) > pver)
        pcw = getattr(m, "probed_context_window", None)
        cw_kw: dict[str, Any] = dict(
            explicit_context_window=m.context_window, probed_context_window=pcw, standard_model=m.standard_model, external_id=m.external_id
        )
        cw, sre = (
            D.resolve_effective_context_window(**cw_kw),
            D.supports_reasoning_effort(D.resolve_dialect(m.dialect_config), provider_kind=pk, external_id=m.external_id, has_reasoning=_cap.REASONING in eff),
        )
        pstat = _aps.PENDING_APPROVAL if ptid else _aps.DRAFT if pver is None else _aps.PUBLISHED_WITH_DRAFT if unpub else _aps.PUBLISHED
        os_ = G.AssetOwnerScope.PLATFORM if m.tenant_id is None else G.AssetOwnerScope.TENANT
        verif, dc, ps = (m.probe_status == _mps.VERIFIED.value), dict(m.dialect_config or {}), _mps(m.probe_status or _mps.IDLE.value)
        sel, rsn, ntc = (elig[0], elig[1], elig[2]) if elig else (None, None, A.model_availability_notice(m))
        upd: dict[str, Any] = dict(
            provider_name=prov.name if prov else None, native_capabilities=nat, capability_overrides=ov, effective_capabilities=eff, capabilities_verified=verif
        )
        upd.update(dialect_config=dc, probe_status=ps, default_slots=slots_m.get(mid, []), effective_context_window=cw, supports_reasoning_effort=sre)
        upd.update(selectable=sel, reason=rsn, notice=ntc, publish_status=pstat, has_unpublished_changes=unpub)
        upd.update(
            pending_ticket_id=ptid, share_scope=share_m.get(mid, ("private", "private"))[1], owner_scope=os_, can_edit=ce, can_publish=ce or cg, can_grant=cg
        )
        return S.ModelOut.model_validate(m).model_copy(update=upd)

    return [_one(m) for m in mlist]


def _new_model(tid: int | None, pid: int, uid: int, item: Any, *, dialect: Mapping[str, Any] | None = None) -> _MC:
    ext = item.external_id.strip()
    ov = {M.ModelCapability(k).value: bool(v) for k, v in (item.capability_overrides or {}).items()}
    dn, st, dc = (item.display_name or ext[:128]).strip(), _norm_std(item.standard_model), dict(dialect or {})
    kw: dict[str, Any] = dict(
        tenant_id=tid, provider_id=pid, external_id=ext, display_name=dn, capability_overrides=ov, probe_status=M.ModelProbeStatus.IDLE.value
    )
    return _MC(**kw, standard_model=st, dialect_config=dc, version=1, is_deleted=0, creator_id=uid, **item.model_dump(include=_M_COPY))


async def create_model(db: _DB, actor_id: int, body: S.ModelCreateIn, *, actor: _Actor = None) -> S.ModelOut:
    prov, is_plat = await _get(db, _PC, body.provider_id), body.scope == G.AssetOwnerScope.PLATFORM
    _check(is_plat and (actor is None or not actor.is_platform_admin), 403, "FORBIDDEN", "仅平台超级管理员可创建平台级模型")
    _check(is_plat and prov.tenant_id is not None, 422, "VALIDATION_ERROR", "平台级模型必须归属于平台级推理通道")
    _check(
        not is_plat and prov.tenant_id is None and actor is not None and not actor.is_platform_admin, 403, "FORBIDDEN", "租户管理员不能在平台级通道下创建模型"
    )
    db.add(m := _new_model(None if is_plat else (actor.tenant_id if actor else prov.tenant_id), prov.id, actor_id, body, dialect=body.dialect_config))
    await _commit_audit(db, m, "model.created", actor_id, "create_platform_model", flush=True)
    return (await _ser_models(db, [m], actor=actor))[0]


async def import_models(db: _DB, actor_id: int, body: S.ModelImportIn, *, actor: _Actor = None) -> S.ModelImportOut:
    prov = await _get(db, _PC, body.provider_id)
    is_plat, ext_ids = prov.tenant_id is None, [it.external_id for it in body.models]
    _check(is_plat and actor is not None and not actor.is_platform_admin, 403, "FORBIDDEN", "仅平台超级管理员可向平台级通道批量导入模型")
    _check(len(ext_ids) != len(set(ext_ids)), 422, "DUPLICATE_EXTERNAL_ID", "请求中包含重复模型 ID")
    existing = set(await db.scalars(sa.select(_MC.external_id).where(_MC.provider_id == body.provider_id, _MC.external_id.in_(ext_ids), _MC.is_deleted == 0)))
    created = [_new_model(None if is_plat else prov.tenant_id, prov.id, actor_id, it) for it in body.models if it.external_id not in existing]
    if created:
        db.add_all(created)
        with _scope(is_plat, "import_platform_models"):
            await _db_write(db, commit=False)
            for m in created:
                audit(db, "model.imported", actor_id=actor_id, target_id=m.id, tenant_id=m.tenant_id)
            cids = [int(m.id) for m in created]
            await _db_write(db, commit=True)
            created = list((await db.scalars(sa.select(_MC).where(_MC.id.in_(cids)).order_by(_MC.id))).all())
    skipped = [it.external_id for it in body.models if it.external_id in existing]
    return S.ModelImportOut(created=await _ser_models(db, created, actor=actor), skipped_existing=skipped)


async def list_models(
    db: _DB,
    *,
    is_admin: bool | None = None,
    usable: bool = False,
    provider_id: int | None = None,
    model_kind: M.ModelKind | None = None,
    capability: M.ModelCapability | None = None,
    status: int | None = None,
    q: str | None = None,
    page: int = 1,
    page_size: int = 20,
    default_max_output_tokens: int | None = None,
    required_max_output_tokens: int | None = None,
    requires_tools: bool = False,
    actor: _Actor = None,
    actor_id: int | None = None,
    principal_ctx: grants.GrantPrincipalContext | None = None,
) -> S.ModelPageOut:
    eff_u = usable or not (
        bool(actor.is_platform_admin or actor.has_permission(G.PermissionCode.PROVIDER_MANAGE) or actor.has_permission(G.PermissionCode.MODEL_GRANT))
        if actor
        else bool(is_admin)
    )
    tid, ctx = await A.resolve_grant_principal_context(db, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx)
    is_plat = bool((actor and actor.is_platform_admin) or (principal_ctx and principal_ctx.is_platform_admin) or (not actor and not principal_ctx and is_admin))
    conds: list[Any] = [
        _MC.is_deleted == 0,
        *([_MC.provider_id == provider_id] if provider_id is not None else []),
        *([_MC.model_kind == (model_kind if model_kind is not None else M.ModelKind.CHAT)] if (model_kind is not None or eff_u) else []),
        *([_MC.status == 1, _MC.published_version.is_not(None)] if eff_u else ([_MC.status == status] if status is not None else [])),
        *([sa.or_(_MC.display_name.ilike(f"%{q.strip()}%"), _MC.external_id.ilike(f"%{q.strip()}%"))] if q and q.strip() else []),
    ]
    if not eff_u and not is_plat and tid is not None:
        plat_ok = sa.and_(_MC.tenant_id.is_(None), _MC.published_version.is_not(None), _MC.id.in_(A.platform_granted_model_ids_subquery(tid)))
        conds.append(sa.or_(_MC.tenant_id == int(tid), plat_ok))
    base_q = sa.select(_MC, _PC)
    stmt = (
        base_q.join(_PC, _PC.id == _MC.provider_id).where(*conds, _PC.is_deleted == 0, _PC.status == 1)
        if eff_u
        else base_q.outerjoin(_PC, _PC.id == _MC.provider_id).where(*conds)
    )
    pairs = list((await db.execute(stmt.order_by(_MC.id))).all())
    auth_ids = await A.filter_authorized_model_ids(db, ctx, [m for m, _p in pairs]) if eff_u and ctx is not None and pairs else None
    chat_def = await A.resolve_default_slot_model_id(db, M.ModelDefaultSlot.CHAT) if eff_u else None
    cap_tok = required_max_output_tokens if required_max_output_tokens is not None else default_max_output_tokens
    matched, elig_map = [], {}
    for m, prov in pairs:
        eff_caps = A.effective_capabilities(m, provider_kind=(prov.kind if prov else M.ProviderKind.OPENAI_CHAT))
        if (auth_ids is not None and int(m.id) not in auth_ids) or (capability is not None and capability.value not in eff_caps):
            continue
        if eff_u:
            if m.model_kind == M.ModelKind.CHAT and not (M.ModelCapability.TEXT.value in eff_caps or m.availability_failure is not None):
                continue
            issue = A.check_model_eligibility(m, prov, max_output_tokens=cap_tok, requires_tools=requires_tools)
            elig_map[int(m.id)] = (True, None, None) if issue is None else (False, issue[0], issue[1])
        matched.append(m)
    if eff_u:
        matched.sort(key=lambda m: (0 if m.id == chat_def else 1, 0 if elig_map[int(m.id)][0] else 1, m.id))
    items = await _ser_models(db, matched[(page - 1) * page_size : page * page_size], elig_map=elig_map if eff_u else None, actor=actor)
    return S.ModelPageOut(items=items, total=len(matched), page=page, page_size=page_size)


async def get_model_detail(db: _DB, model_id: int, *, actor: _Actor = None) -> S.ModelOut:
    return (await _ser_models(db, [await _load_vis(db, model_id, actor)], actor=actor))[0]


async def get_model_references(db: _DB, model_id: int, *, actor: _Actor = None) -> S.ModelReferencesOut:
    m = await _load_vis(db, model_id, actor)
    return (await _scan_refs(db, [m], m, actor))[0][int(m.id)]


async def update_model(db: _DB, model_id: int, actor_id: int, body: S.ModelUpdateIn, *, expected_version: int, actor: _Actor = None) -> S.ModelOut:
    m = await _load_mut(db, _MC, model_id, actor, "模型", expected_version)
    fields, prev_id, ov_in = body.model_fields_set, (m.provider_id, m.external_id, m.model_kind), body.capability_overrides
    risky = ("status" in fields and body.status == 0) or bool(fields & {"model_kind", "context_window"})
    if risky or ("capability_overrides" in fields and ov_in is not None and ov_in.get(M.ModelCapability.TEXT) is False):
        refs, agents, _ = await _scan_refs(db, [m], m)
        _check(bool(agents), 409, "MODEL_IN_USE", "模型仍被 Agent 引用，请使用停用迁移接口或先更换", refs[int(m.id)].model_dump(mode="json"))
    if "provider_id" in fields:
        np = await _get(db, _PC, body.provider_id if body.provider_id is not None else _err(422, "VALIDATION_ERROR", "所属通道不能为空"))
        _check(m.tenant_id is None and np.tenant_id is not None, 422, "VALIDATION_ERROR", "平台级模型不能绑定到租户级推理通道")
        _check(
            m.tenant_id is not None and np.tenant_id is None and actor is not None and not actor.is_platform_admin,
            403,
            "FORBIDDEN",
            "租户管理员不能将模型迁移到平台级通道",
        )
        m.provider_id = np.id
    _patch_fields(m, body, _M_REQ, ("context_window", "max_output_tokens", "embedding_dimensions"), ("external_id", "display_name"))
    m.standard_model = _norm_std(body.standard_model) if "standard_model" in fields else m.standard_model
    m.dialect_config = dict(body.dialect_config or {}) if "dialect_config" in fields else m.dialect_config
    if "capability_overrides" in fields:
        if ov_in is None:
            _err(422, "VALIDATION_ERROR", "能力覆写不能为 null")
        merged = {M.ModelCapability(k).value: bool(v) for k, v in (m.capability_overrides or {}).items() if v is not None} if ov_in else {}
        for k, v in ov_in.items():
            merged.pop(M.ModelCapability(k).value, None) if v is None else merged.__setitem__(M.ModelCapability(k).value, bool(v))
        m.capability_overrides = merged
    if (m.provider_id, m.external_id, m.model_kind) != prev_id:
        m.probe_status, m.availability_failure, m.availability_checked_at = M.ModelProbeStatus.IDLE.value, None, None
    m.version += 1
    stmt = sa.delete(_MDSB).where(_MDSB.model_id == m.id, *_tcond(_MDSB.tenant_id, m.tenant_id)) if m.status == 0 else None
    await _commit_audit(db, m, "model.updated", actor_id, "update_platform_model", stmt=stmt)
    return (await _ser_models(db, [m], actor=actor))[0]


async def _deact_or_del(db: _DB, mid: int, actor_id: int, mig: S.ModelMigrationIn | None, ver: int, actor: _Actor, del_row: bool) -> S.ModelDeactivateOut:
    m = await _load_mut(db, _MC, mid, actor, "模型", ver)
    refs, agents, usages = await _scan_refs(db, [m], m)
    _check(
        refs[int(m.id)].total_agents > 0 and mig is None,
        409,
        "MODEL_IN_USE",
        "模型仍被 Agent 引用，请传入迁移策略或先更换",
        refs[int(m.id)].model_dump(mode="json"),
    )
    cnts = await _migrate_tx(db, [m], excluded={int(m.id)}, migs={int(m.id): mig} if mig else {}, agents=agents, usages=usages, actor=actor, actor_id=actor_id)
    m.status, m.version = 0, m.version + 1
    if del_row:
        m.is_deleted, m.published_version, m.published_snapshot, m.external_id = m.id, None, None, f"deleted_{m.id}_{m.external_id}"[:255]
        with _scope(m.tenant_id is None, "delete_platform_model"):
            await grants.revoke_all_grants_for_resource(db, resource_type=G.ResourceType.MODEL, resource_id=int(m.id))
    act = "deleted" if del_row else "deactivated"
    await _commit_audit(db, m, f"model.{act}", actor_id, f"{'delete' if del_row else 'deactivate'}_platform_model", refresh=False)
    return S.ModelDeactivateOut(model_id=m.id, status=0, **cnts)


async def deactivate_model(
    db: _DB, model_id: int, actor_id: int, body: S.ModelMigrationIn | None = None, *, expected_version: int, actor: _Actor = None
) -> S.ModelDeactivateOut:
    return await _deact_or_del(db, model_id, actor_id, body, expected_version, actor, False)


async def delete_model(
    db: _DB, model_id: int, actor_id: int, *, expected_version: int, migration: S.ModelMigrationIn | None = None, actor: _Actor = None
) -> S.ModelDeactivateOut:
    return await _deact_or_del(db, model_id, actor_id, migration, expected_version, actor, True)


async def get_model_defaults(db: _DB, *, tenant_id: int | None = None) -> S.ModelDefaultsOut:
    mp = await A.load_effective_default_slot_map(db, tenant_id=tenant_id)
    return S.ModelDefaultsOut(**{s.value: mp.get(s.value) for s in M.ModelDefaultSlot})


async def update_model_defaults(
    db: _DB, actor_id: int, body: S.ModelDefaultsUpdateIn, *, tenant_id: int | None = None, is_platform_admin: bool = False, actor: _Actor = None
) -> S.ModelDefaultsOut:
    eff_admin = is_platform_admin or bool(actor and actor.is_platform_admin)
    tid = int(tenant_id) if tenant_id is not None else (int(actor.tenant_id) if actor else A.current_tenant_id_or_zero())
    _check(tenant_id is not None and tid == 0 and not eff_admin, 403, "FORBIDDEN", "仅平台超级管理员可修改平台全局默认槽位")
    now = shanghai_now(naive=True)
    for slot in (s for s in M.ModelDefaultSlot if s.value in body.model_fields_set):
        if (mid := getattr(body, slot.value)) is None:
            await db.execute(sa.delete(_MDSB).where(_MDSB.tenant_id == tid, _MDSB.slot == slot.value))
            audit(db, "model.default_cleared", actor_id=actor_id, subject=slot.value)
            continue
        m = await _get(db, _MC, mid)
        ungranted = (
            m.tenant_id is None and not eff_admin and tid > 0 and not await grants.has_platform_grant_for_tenant(db, tid, G.ResourceType.MODEL, int(m.id))
        )
        _check(ungranted, 403, "FORBIDDEN", "当前租户尚未获得该平台模型的使用授权")
        prov = await _opt(db, _PC, m.provider_id)
        _check(m.status != 1 or prov is None or prov.status != 1, 409, "MODEL_UNAVAILABLE", "停用或所属通道不可用的模型不能设为默认")
        _check(_MK(m.model_kind) != _SLOT_KINDS[slot], 409, "MODEL_KIND_MISMATCH", f"默认槽位 {slot.value} 仅允许绑定 {_SLOT_KINDS[slot].value} 类型模型")
        _check(bool(notice := A.model_availability_notice(m)), 409, "MODEL_UNAVAILABLE", notice or "")
        await db.merge(_MDSB(tenant_id=tid, slot=slot.value, model_id=m.id, updated_by=actor_id, updated_at=now))
        audit(db, "model.default_changed", actor_id=actor_id, target_id=m.id, subject=slot.value)
    await _db_write(db, commit=True)
    return await get_model_defaults(db, tenant_id=tid)


async def run_model_probe(db: _DB, model_id: int, actor_id: int, *, actor: _Actor = None) -> S.ModelTestOut:
    m = await _load_mut(db, _MC, model_id, actor, "逻辑模型")
    p = await _get(db, _PC, m.provider_id)
    _check(m.status != 1 or p.status != 1, 409, "MODEL_UNAVAILABLE", "停用或所属通道不可用的模型不能探测")
    target, snap, is_plat = build_model_target(m, p), (m.id, m.version), m.tenant_id is None
    fp = (m.provider_id, m.external_id, m.model_kind, p.base_url, p.kind)
    await db.rollback()
    res = await probe_model(target=target)
    with _scope(is_plat, "probe_platform_model"):
        pm, pp = await _opt(db, _MC, model_id), await _opt(db, _PC, fp[0])
        changed = pm is None or pp is None or pm.status != 1 or pp.status != 1 or (pm.provider_id, pm.external_id, pm.model_kind, pp.base_url, pp.kind) != fp
        _check(changed, 409, "MODEL_CONCURRENTLY_CHANGED", "探测期间模型配置已变更，请重试")
        assert pm is not None
        await A.record_model_availability(
            db, pm, failure=None if res.available else res.failure, available=res.available, upstream_status_code=res.upstream_status_code, snapshot=snap
        )
        await db.refresh(pm)
        pm.probe_status = M.ModelProbeStatus.VERIFIED.value if res.available else M.ModelProbeStatus.FAILED.value
        pm.embedding_dimensions = pm.embedding_dimensions or res.embedding_dimensions
        pm.availability_checked_at = pm.availability_checked_at or shanghai_now(naive=True)
        audit(db, "model.probed", actor_id=actor_id, target_id=pm.id, tenant_id=pm.tenant_id)
        await db.commit()
    return res


async def _validate_model_grant_target(db: _DB, tenant_id: int | None, resource_id: str) -> bool:
    if not str(resource_id).isdecimal() or (m := await _opt(db, _MC, int(resource_id))) is None or m.status != 1:
        return False
    return (
        (tenant_id is not None and int(m.tenant_id) == int(tenant_id))
        if m.tenant_id is not None
        else (True if tenant_id is None else await grants.has_platform_grant_for_tenant(db, int(tenant_id), G.ResourceType.MODEL, int(m.id)))
    )


def _hash_snap(s: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(s, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


class ModelPublicationAdapter:
    async def inspect_asset(self, db: _DB, resource_id: int) -> AssetPublicationMeta | None:
        if (m := await _opt(db, _MC, resource_id)) is None:
            return None
        p, pver = await _opt(db, _PC, m.provider_id), (int(m.published_version) if m.published_version is not None else None)
        reason = None
        if m.status != 1:
            reason = "模型已停用，无法发布"
        elif p is None or p.status != 1:
            reason = "所属推理通道不存在或已停用，无法发布"
        elif m.availability_failure is not None:
            reason = A.model_availability_notice(m) or "模型存在访问故障，无法发布"
        tid, active, unpub = (
            (int(m.tenant_id) if m.tenant_id is not None else None),
            bool(m.status == 1 and p and p.status == 1),
            bool(pver is not None and int(m.version) > pver),
        )
        return AssetPublicationMeta(
            G.ResourceType.MODEL.value, int(m.id), tid, int(m.creator_id), m.display_name, int(m.version), pver, unpub, active, False, reason is None, reason
        )

    async def capture_publish_snapshot(self, db: _DB, resource_id: int) -> tuple[int, dict[str, Any], str]:
        m = await _get(db, _MC, resource_id)
        pk = p.kind if (p := await _opt(db, _PC, m.provider_id)) else _PK.OPENAI_CHAT
        nat, eff = A.native_capabilities(m, provider_kind=pk), A.effective_capabilities(m, provider_kind=pk)
        snap: dict[str, Any] = dict(
            model_id=int(m.id), provider_id=int(m.provider_id), provider_kind=str(pk), model_kind=str(m.model_kind), native_capabilities=nat
        )
        extra = {k: getattr(m, k) for k in _SNAP_KEYS}
        snap.update(capability_overrides=dict(m.capability_overrides or {}), effective_capabilities=eff, dialect_config=dict(m.dialect_config or {}), **extra)
        return int(m.version), snap, _hash_snap(snap)

    async def commit_publication(self, db: _DB, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None) -> int:
        m = await _get(db, _MC, resource_id)
        if snapshot is None:
            ver, m.published_snapshot, _ = await self.capture_publish_snapshot(db, resource_id)
            eff_ver = int(target_version or ver)
        else:
            _check(snapshot_sha256 is not None and _hash_snap(snapshot) != snapshot_sha256, 409, "SNAPSHOT_MISMATCH", "发布快照摘要校验不一致，已中止提交")
            eff_ver, m.published_snapshot = int(target_version), dict(snapshot)
        m.published_version = eff_ver
        with _scope(m.tenant_id is None, "commit_platform_model_publication"):
            await db.flush()
        return eff_ver

    async def clear_publication(self, db: _DB, resource_id: int) -> None:
        if (m := await _opt(db, _MC, resource_id)) is not None:
            m.published_version = m.published_snapshot = None
            with _scope(m.tenant_id is None, "clear_platform_model_publication"):
                await db.flush()

    async def inspect_publish_dependencies(
        self, db: _DB, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        del target_tenant_id, grants
        if (m := await _opt(db, _MC, resource_id)) is None:
            return []
        b, out = {"severity": "warning", "resource_type": G.ResourceType.MODEL.value, "resource_id": int(m.id)}, list[dict[str, Any]]()
        if m.probe_status != M.ModelProbeStatus.VERIFIED.value:
            out.append({**b, "code": "MODEL_NOT_PROBED", "message": "该模型尚未通过连通性探测，建议先执行探测确认连通后再对外发布"})
        if m.availability_failure is not None:
            out.append({**b, "code": "MODEL_AVAILABILITY_FAILURE", "message": A.model_availability_notice(m) or "模型存在访问故障"})
        return out


def register_provider_governance_plugins() -> None:
    register_grant_target_validator(G.ResourceType.MODEL.value, _validate_model_grant_target)
    register_asset_publication_adapter(G.ResourceType.MODEL.value, ModelPublicationAdapter())
