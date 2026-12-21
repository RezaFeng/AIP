# -*- coding: utf-8 -*-
"""统一资产发布、双层分发（平台层/租户层）、治理视图与快照适配器基类（零上层业务域依赖）。"""

from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
import hashlib
import json
from typing import Any, Literal, TypeVar

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import (
    ApprovalTicketKind, ApprovalTicketState, AssetOwnerScope, AssetPublishStatus, GranteeType, PermissionCode, ResourceType,
)
from app.core.security import RequestActorContext
from app.core.tenant import system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.governance import ApprovalTicket, ResourceGrant
from app.models.tenant import Tenant
from app.schemas.governance import (
    ApprovalChainStepOut, PublicationDependencyWarningOut, PublicationGrantItemIn, PublicationPreviewIn,
    PublicationPreviewOut, PublicationSubmitIn, PublicationSubmitOut, UnpublishIn, UnpublishOut,
)
from app.services.auth.approvals import create_approval_ticket, enrich_approval_tickets, preview_approval_chain
from app.services.auth.grants import (
    enrich_grants_display, has_platform_grant_for_tenant, is_tenant_governance_admin,
    list_layer_resource_grants, revoke_resource_grant, sync_layer_grants, validate_grantee_in_tenant,
)
from app.services.auth.hooks import AssetPublicationAdapter, AssetPublicationMeta, get_asset_publication_adapter, notify_approval_webhook
from app.services.auth.identity import audit

_T = TypeVar("_T")
_META_MAP = {
    ResourceType.MODEL: (ApprovalTicketKind.MODEL_PUBLISH, PermissionCode.MODEL_GRANT),
    ResourceType.MCP_CONNECTION: (ApprovalTicketKind.MCP_PUBLISH, PermissionCode.MCP_GRANT),
    ResourceType.SKILL: (ApprovalTicketKind.SKILL_PUBLISH, PermissionCode.SKILL_GRANT),
    ResourceType.AGENT: (ApprovalTicketKind.AGENT_PUBLISH, PermissionCode.AGENT_GRANT),
}

def _check(cond: Any, status: int, code: str, detail: str) -> None:
    if not cond:
        raise CustomException(status_code=status, error_code=code, detail=detail)
def _must(val: _T | None, status: int, code: str, detail: str) -> _T:
    if val is None:
        raise CustomException(status_code=status, error_code=code, detail=detail)
    return val
def _plat_ctx(is_platform: bool, label: str) -> Any:
    return system_cross_tenant_scope(label) if is_platform else nullcontext()
async def _audit_flush(
    db: AsyncSession, action: str, actor_id: int, tid: int | None, rt: ResourceType, rid: int, details: dict[str, Any], label: str,
) -> None:
    audit(db, action, actor_id=actor_id, tenant_id=tid, resource_type=rt.value, resource_id=str(rid), details=details)
    with _plat_ctx(tid is None, label):
        await db.flush()

def compute_asset_governance_view(
    *, tenant_id: int | None, current_version: int, published_version: int | None, is_owner: bool, grant_permission: PermissionCode,
    actor: RequestActorContext | None = None, pending_ticket_id: str | None = None, can_edit_override: bool | None = None, publishable: bool = True,
) -> dict[str, Any]:
    """统一计算任意治理资产的归属域、发布状态、未发布草稿标记及操作权限视图。"""
    pub_ver, S = (int(published_version) if published_version is not None else None), AssetPublishStatus
    same_tid = actor is not None and (tenant_id is None or int(tenant_id) == int(actor.tenant_id))
    def_edit = bool(actor.is_platform_admin) if (tenant_id is None and actor is not None) else bool(is_owner)
    can_edit = can_edit_override if can_edit_override is not None else def_edit
    can_grant = bool(actor is not None and (actor.is_platform_admin or (same_tid and actor.has_permission(grant_permission))))
    can_pub = bool(publishable) and (can_edit or can_grant)
    has_unpub = bool(pub_ver is not None and int(current_version) != pub_ver) if (is_owner or can_edit) else False
    pending = pending_ticket_id if (is_owner or can_pub) else None
    status = S.PENDING_APPROVAL if pending is not None else (S.DRAFT if pub_ver is None else (S.PUBLISHED_WITH_DRAFT if has_unpub else S.PUBLISHED))
    return {"owner_scope": (AssetOwnerScope.PLATFORM if tenant_id is None else AssetOwnerScope.TENANT).value, "publish_status": status.value,
            "published_version": pub_ver, "has_unpublished_changes": has_unpub, "pending_ticket_id": pending,
            "can_edit": can_edit, "can_publish": can_pub, "can_grant": can_grant}

class BaseSnapshotPublicationAdapter:
    """跨业务域可复用的快照发布生命周期适配器基类。"""
    resource_type: ResourceType
    not_found_detail: str = "目标资产不存在"
    snapshot_mismatch_detail: str = "发布快照完整性校验失败"
    @staticmethod
    def hash_snapshot(snapshot: Mapping[str, Any]) -> str:
        return hashlib.sha256(json.dumps(dict(snapshot), sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    async def load_asset(self, db: AsyncSession, resource_id: int) -> Any | None: ...
    async def build_snapshot(self, db: AsyncSession, asset: Any) -> tuple[int, dict[str, Any]]:
        raise NotImplementedError
    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None: ...
    async def after_clear_publication(self, db: AsyncSession, asset: Any) -> None: ...
    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        return []
    async def apply_publication(self, db: AsyncSession, asset: Any, *, published_version: int, snapshot: dict[str, Any]) -> None:
        asset.published_version = published_version
        if hasattr(asset, "published_snapshot"):
            asset.published_snapshot = snapshot
    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]:
        asset = _must(await self.load_asset(db, resource_id), 404, "RESOURCE_NOT_FOUND", self.not_found_detail)
        ver, snap = await self.build_snapshot(db, asset)
        return int(ver), snap, self.hash_snapshot(snap)
    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None,
    ) -> int:
        asset = _must(await self.load_asset(db, resource_id), 404, "RESOURCE_NOT_FOUND", self.not_found_detail)
        if snapshot is None:
            ver, eff_snap = await self.build_snapshot(db, asset)
            eff_ver = int(target_version or ver)
        else:
            _check(snapshot_sha256 is None or self.hash_snapshot(snapshot) == snapshot_sha256, 409, "SNAPSHOT_MISMATCH", self.snapshot_mismatch_detail)
            eff_snap, eff_ver = dict(snapshot), int(target_version)
        await self.apply_publication(db, asset, published_version=eff_ver, snapshot=eff_snap)
        with _plat_ctx(getattr(asset, "tenant_id", None) is None, f"commit_platform_{self.resource_type.value}_pub"):
            await db.flush()
        return eff_ver
    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None:
        if (asset := await self.load_asset(db, resource_id)) is None:
            return
        asset.published_version = None
        if hasattr(asset, "published_snapshot"):
            asset.published_snapshot = None
        with _plat_ctx(getattr(asset, "tenant_id", None) is None, f"clear_platform_{self.resource_type.value}_pub"):
            await db.flush()
        await self.after_clear_publication(db, asset)

@dataclass(slots=True)
class _Plan:
    adapter: AssetPublicationAdapter
    meta: AssetPublicationMeta
    ticket_kind: ApprovalTicketKind
    target_tid: int | None
    is_secondary: bool
    mode: Literal["direct", "approval_required"]
    reason: str
    grants: list[dict[str, Any]]
    eff_grants: list[dict[str, Any]]
    targets: list[tuple[str, str]]

def _ser_grant(it: PublicationGrantItemIn, *, tid: int | None) -> dict[str, Any]:
    gt, gid = it.grantee_type.value, it.grantee_id.strip()
    gid = "*" if gt == GranteeType.PLATFORM_ALL.value and not gid else (str(tid) if gt == GranteeType.TENANT.value and not gid and tid is not None else gid)
    exp = it.expires_at.isoformat() if it.expires_at else None
    return {"grantee_type": gt, "grantee_id": gid, "access_level": it.access_level.value, "policy_payload": dict(it.policy_payload or {}), "expires_at": exp}
async def _pending_tickets(db: AsyncSession, tid: int, rtype: ResourceType, rid: int) -> list[ApprovalTicket]:
    T, k = ApprovalTicket, _META_MAP[rtype][0].value
    stmt = select(T).where(T.tenant_id == tid, T.resource_type == rtype.value, T.resource_id == rid, T.ticket_kind == k)
    return list((await db.scalars(stmt.where(T.state == ApprovalTicketState.PENDING.value, T.is_deleted == 0))).all())

async def _resolve_access(
    db: AsyncSession, *, actor: RequestActorContext, rtype: ResourceType, rid: int, layer: Literal["platform", "tenant"], unpub: bool = False,
) -> tuple[AssetPublicationAdapter, AssetPublicationMeta, int | None, bool]:
    adp = _must(get_asset_publication_adapter(rtype.value), 400, "PUBLICATION_ADAPTER_MISSING", f"资产类型 {rtype.value} 尚未注册统一发布适配器")
    meta = _must(await adp.inspect_asset(db, rid), 404, "RESOURCE_NOT_FOUND", "目标资产不存在")
    _check(unpub or meta.is_publishable, 400, "ASSET_NOT_PUBLISHABLE", meta.non_publishable_reason or "当前资产状态不可发布")
    perm = _META_MAP[rtype][1]
    if layer == "platform":
        _check(actor.is_platform_admin, 403, "FORBIDDEN", "仅平台管理员可执行平台级操作")
        _check(meta.tenant_id is None, 400, "INVALID_PUBLISH_LAYER", "租户自建资产仅支持租户级操作")
        return adp, meta, None, False
    if meta.tenant_id is None:
        _check(actor.is_platform_admin or actor.has_permission(perm), 403, "PERMISSION_DENIED", f"仅具备 {perm.value} 权限的租户管理员可操作平台资产租户内分发")
        has_pg = unpub or await has_platform_grant_for_tenant(db, actor.tenant_id, rtype, rid)
        _check(has_pg, 403, "PLATFORM_GRANT_REQUIRED", "当前租户尚未获得该平台资产的使用授权，无法执行租户内二次分发")
        return adp, meta, actor.tenant_id, True
    _check(meta.tenant_id == actor.tenant_id, 404, "RESOURCE_NOT_FOUND", "目标资产不存在或不属于当前租户")
    can_op = actor.is_platform_admin or actor.has_permission(perm) or (meta.owner_id is not None and meta.owner_id == actor.user_id)
    _check(can_op, 403, "PERMISSION_DENIED", "仅资产所有者或具备授权权限的管理员可操作该资产")
    return adp, meta, actor.tenant_id, False

async def _prepare_plan(db: AsyncSession, *, actor: RequestActorContext, body: PublicationPreviewIn) -> _Plan:
    rt, rid, GT = body.resource_type, body.resource_id, GranteeType
    adp, meta, tid, sec = await _resolve_access(db, actor=actor, rtype=rt, rid=rid, layer=body.publish_layer)
    dedup: dict[tuple[str, str], dict[str, Any]] = {}
    for it in body.grants:
        if body.publish_layer == "platform":
            _check(it.grantee_type in (GT.PLATFORM_ALL, GT.TENANT), 400, "INVALID_GRANTEE_TYPE", "平台级发布仅允许授权给 platform_all 或指定 tenant")
        else:
            _check(it.grantee_type != GT.PLATFORM_ALL, 403, "FORBIDDEN", "租户级发布禁止授予 platform_all 平台级公共授权")
        spec = _ser_grant(it, tid=tid)
        await validate_grantee_in_tenant(db, tenant_id=tid, grantee_type=spec["grantee_type"], grantee_id=spec["grantee_id"])
        dedup[(spec["grantee_type"], spec["grantee_id"])] = spec
    ser = list(dedup.values())
    ex = await list_layer_resource_grants(db, tenant_id=tid, resource_type=rt, resource_id=rid, active_only=True) if body.keep_existing_grants else []
    _check(not (body.keep_existing_grants and not ser and not ex), 400, "NO_EXISTING_GRANTS", "当前发布层尚无存量有效授权，无法保留现有授权发布")
    _check(body.keep_existing_grants or ser, 400, "EMPTY_PUBLICATION_GRANTS", "请至少指定一个发布授权目标，或勾选保留现有授权")
    eff = [{"grantee_type": g.grantee_type, "grantee_id": g.grantee_id, "access_level": g.access_level,
            "policy_payload": dict(g.policy_payload or {}), "expires_at": g.expires_at.isoformat() if g.expires_at else None} for g in ex] + ser
    targets = list(dict.fromkeys([(g["grantee_type"], g["grantee_id"]) for g in eff]))
    mode: Literal["direct", "approval_required"] = "direct"
    if body.publish_layer == "platform":
        reason = "平台管理员执行平台级发布，免审直接生效"
    else:
        t = await db.scalar(select(Tenant).where(Tenant.id == actor.tenant_id, Tenant.is_deleted == 0))
        gov = dict(t.governance_policy or {}) if t is not None else {}
        is_admin, is_script = await is_tenant_governance_admin(db, actor), rt == ResourceType.SKILL and bool(meta.has_scripts)
        pub_req = gov.get("require_approval_for_asset_publish", True) is not False
        need_app = bool(gov.get("require_approval_for_admin_publish")) if is_admin else (pub_req or is_script)
        mode = "approval_required" if need_app else "direct"
        reason = (("当前租户治理策略要求管理员发布也需经过审批流程" if need_app else "租户治理管理员发布，免审直接生效") if is_admin
                  else ("含可执行脚本的 Skill 发布必须经过安全审批" if is_script else "当前租户治理策略要求普通成员发布资产须先通过审批") if need_app
                  else "当前租户治理策略已关闭普通资产发布审批，免审直接生效")
    return _Plan(adp, meta, _META_MAP[rt][0], tid, sec, mode, reason, ser, eff, targets)

async def preview_publication(db: AsyncSession, *, actor: RequestActorContext, body: PublicationPreviewIn) -> PublicationPreviewOut:
    p = await _prepare_plan(db, actor=actor, body=body)
    raw = (await preview_approval_chain(db, actor=actor, ticket_kind=p.ticket_kind, grant_targets=p.targets))[0] if p.mode == "approval_required" else []
    warns = await p.adapter.inspect_publish_dependencies(db, body.resource_id, target_tenant_id=p.target_tid, grants=p.eff_grants)
    return PublicationPreviewOut(mode=p.mode, reason=p.reason, approval_chain=[ApprovalChainStepOut.model_validate(s) for s in raw],
                                 dependency_warnings=[PublicationDependencyWarningOut.model_validate(w) for w in (warns or ())])

async def submit_publication(db: AsyncSession, *, actor: RequestActorContext, body: PublicationSubmitIn) -> PublicationSubmitOut:
    rt, rid = body.resource_type, body.resource_id
    p = await _prepare_plan(db, actor=actor, body=body)
    _check(body.expected_version is None or p.meta.current_version == body.expected_version, 412, "ETAG_MISMATCH", "资产版本已变化，请刷新后重试")
    if p.mode == "direct":
        if p.is_secondary:
            pub_ver: int | None = p.meta.published_version or p.meta.current_version
        else:
            ver, snap, sha = await p.adapter.capture_publish_snapshot(db, rid)
            with _plat_ctx(p.target_tid is None, "commit_platform_publication"):
                pub_ver = await p.adapter.commit_publication(db, rid, target_version=ver, snapshot=snap, snapshot_sha256=sha)
                await db.flush()
        synced = await sync_layer_grants(
            db, tenant_id=p.target_tid, resource_type=rt, resource_id=rid, grants_spec=p.grants, keep_existing_grants=body.keep_existing_grants,
            granted_by_user_id=actor.user_id, skill_published_version=pub_ver if rt == ResourceType.SKILL else None, actor=actor, skip_validators=True,
        )
        det = {"publish_layer": body.publish_layer, "published_version": pub_ver, "keep_existing_grants": body.keep_existing_grants,
               "secondary_distribution": p.is_secondary, "grant_ids": [g.id for g in synced]}
        await _audit_flush(db, "asset.published", actor.user_id, p.target_tid, rt, rid, det, "audit_platform_publication")
        await db.commit()
        return PublicationSubmitOut(status="published", published_version=pub_ver, grants=await enrich_grants_display(db, synced), ticket=None)
    has_pending = bool(await _pending_tickets(db, actor.tenant_id, rt, rid))
    _check(not has_pending, 409, "PENDING_APPROVAL_EXISTS", "当前资产已存在待审批的发布工单，请等待审批完结或撤回后再提交")
    ver, snap, sha = (p.meta.published_version or p.meta.current_version, None, None) if p.is_secondary else await p.adapter.capture_publish_snapshot(db, rid)
    req_p: dict[str, Any] = {
        "action": "publish", "grants": p.grants, "keep_existing_grants": body.keep_existing_grants, "submitted_snapshot": snap,
        "snapshot_sha256": sha, "resource_name": p.meta.name, **({"skip_commit_publication": True} if p.is_secondary else {}),
    }
    ticket = await create_approval_ticket(
        db, actor=actor, ticket_kind=p.ticket_kind, resource_type=rt, resource_id=rid, resource_version=ver,
        requested_grant_payload=req_p, reason=body.reason, external_oa_ref=body.external_oa_ref, skip_target_validator=True,
    )
    [out] = await enrich_approval_tickets(db, [ticket])
    return PublicationSubmitOut(status="pending_approval", published_version=None, grants=[], ticket=out)

async def unpublish_asset(db: AsyncSession, *, actor: RequestActorContext, body: UnpublishIn) -> UnpublishOut:
    rt, rid = body.resource_type, body.resource_id
    adp, meta, tid, _ = await _resolve_access(db, actor=actor, rtype=rt, rid=rid, layer=body.publish_layer, unpub=True)
    grants = await list_layer_resource_grants(db, tenant_id=tid, resource_type=rt, resource_id=rid)
    revoked = sum([1 for g in grants if await revoke_resource_grant(db, grant_id=g.id, actor_id=actor.user_id, actor=actor)])
    now, pending, hooks = shanghai_now(naive=True), await _pending_tickets(db, actor.tenant_id, rt, rid), []
    for t in pending:
        t.state, t.current_approver_org_id, t.decided_at = ApprovalTicketState.CANCELLED.value, None, now
        t.version += 1
        d = {"reason": "asset_unpublished", "publish_layer": body.publish_layer, "resource_type": t.resource_type, "resource_id": t.resource_id}
        audit(db, "approval_ticket.cancelled", actor_id=actor.user_id, tenant_id=t.tenant_id, resource_type="approval_ticket", resource_id=t.id, details=d)
        hooks.append({"ticket_id": t.id, "tenant_id": t.tenant_id, "ticket_kind": t.ticket_kind, "state": t.state,
                      "resource_type": t.resource_type, "resource_id": t.resource_id, "external_oa_ref": t.external_oa_ref})
    if pending:
        await db.flush()
    cleared, G, rtv = False, ResourceGrant, rt.value
    if (meta.tenant_id is None and body.publish_layer == "platform") or meta.tenant_id is not None:
        is_plat = meta.tenant_id is None
        with _plat_ctx(is_plat, "clear_platform_publication"):
            cond = G.tenant_id.is_(None) if is_plat else (G.tenant_id == actor.tenant_id)
            c_stmt = select(func.count()).select_from(G).where(cond, G.resource_type == rtv, G.resource_id == rid, G.is_deleted == 0)
            if int((await db.scalar(c_stmt)) or 0) == 0:
                await adp.clear_publication(db, rid)
                if is_plat:
                    await db.flush()
                cleared = True
    u_det = {"publish_layer": body.publish_layer, "revoked_grants": revoked, "cancelled_tickets": len(pending), "cleared_publication": cleared}
    await _audit_flush(db, "asset.unpublished", actor.user_id, tid, rt, rid, u_det, "audit_platform_unpublish")
    await db.commit()
    for p in hooks:
        await notify_approval_webhook("approval_ticket.cancelled", p)
    return UnpublishOut(revoked_grants=revoked, cancelled_tickets=len(pending), cleared_publication=cleared)
