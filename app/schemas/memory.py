# -*- coding: utf-8 -*-
"""记忆管理接口强类型契约（v2 纯 GET/POST）。"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from app.core.enums.memory import (
    MemoryItemOrigin,
    MemoryItemState,
    MemoryKind,
    MemoryLearningMode,
    MemoryReviewDecision,
    MemoryScopeKind,
    MemorySourceState,
    MemorySourceType,
    ProjectMemoryMode,
)
from app.core.http import PageOut, UtcDatetime


class MemoryScopeTargetIn(BaseModel):
    """记忆归属范围定位；服务端按当前登录用户校验管理权，禁止指定其他用户。"""

    kind: MemoryScopeKind = Field(description="范围维度：personal / agent / project / project_agent / space", examples=["personal"])
    agent_id: int | None = Field(default=None, gt=0, description="Agent 专属范围的 Agent ID（agent、project_agent 必填）", examples=[12, None])
    project_id: str | None = Field(
        default=None, max_length=36, description="项目工作区 ID（project、project_agent 必填）", examples=["0b6f3c1e-1d2a-4c55-9a51-2d0a9f7c1b11", None]
    )
    space_id: str | None = Field(default=None, max_length=36, description="协作空间 ID（space 必填）", examples=["3f2a8e9b-7c41-4a6d-b2c0-5d1e8f9a0b12", None])


class MemoryScopeOut(BaseModel):
    """记忆归属范围摘要。"""

    id: int = Field(description="范围 ID", examples=[3])
    kind: MemoryScopeKind = Field(description="范围维度", examples=["project"])
    agent_id: int | None = Field(default=None, description="Agent 专属范围的 Agent ID", examples=[12, None])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID", examples=["0b6f3c1e-1d2a-4c55-9a51-2d0a9f7c1b11", None])
    space_id: str | None = Field(default=None, description="所属协作空间 ID", examples=[None])


class MemoryEvidenceOut(BaseModel):
    """记忆证据来源引用（不复制来源正文）。"""

    source_type: MemorySourceType = Field(description="来源类型", examples=["run_message"])
    source_id: str = Field(description="来源 ID", examples=["9c1f0a7e-52f3-4b9e-a0c1-4d2b7e8f9a10"])
    source_version: str | None = Field(default=None, description="来源版本或序号", examples=["42", None])
    locator: str | None = Field(default=None, description="证据定位信息", examples=["seq=42", None])
    source_state: MemorySourceState = Field(description="来源有效性", examples=["valid"])


class MemoryItemOut(BaseModel):
    """记忆条目或待审建议详情。"""

    id: int = Field(description="条目 ID", examples=[101])
    scope: MemoryScopeOut = Field(description="所属范围", examples=[{"id": 3, "kind": "personal"}])
    kind: MemoryKind = Field(description="记忆类别", examples=["preference"])
    subject: str = Field(description="主题或适用对象", examples=["周报格式"])
    content: str = Field(description="记忆正文（遗忘后为空）", examples=["周报先列风险，再列进展"])
    applies_when: str | None = Field(default=None, description="适用条件", examples=["撰写周报时", None])
    pref_key: str | None = Field(default=None, description="可枚举偏好的稳定键", examples=["weekly_report.section_order", None])
    valid_from: UtcDatetime | None = Field(default=None, description="有效期起点", examples=[None])
    valid_to: UtcDatetime | None = Field(default=None, description="有效期终点", examples=[None])
    revision: int = Field(description="乐观锁修订号（同时通过 ETag 返回）", examples=[1])
    state: MemoryItemState = Field(description="条目状态", examples=["active"])
    pinned: bool = Field(description="是否置顶为常驻记忆", examples=[False])
    origin: MemoryItemOrigin = Field(description="写入来源", examples=["manual"])
    target_item_id: int | None = Field(default=None, description="修订建议所替换的条目 ID", examples=[None])
    expected_revision: int | None = Field(default=None, description="修订建议基于的目标修订号", examples=[None])
    proposed_by_agent_id: int | None = Field(default=None, description="提议该条目的 Agent ID", examples=[None])
    created_by_user_id: int | None = Field(default=None, description="创建或触发用户 ID", examples=[2])
    confirmed_by_user_id: int | None = Field(default=None, description="确认生效用户 ID", examples=[2, None])
    confirmed_at: UtcDatetime | None = Field(default=None, description="确认时间", examples=[None])
    review_note: str | None = Field(default=None, description="提议原因或审核备注", examples=[None])
    recallable: bool = Field(description="当前是否满足召回条件（生效、在有效期内且来源仍有效）", examples=[True])
    sources: list[MemoryEvidenceOut] = Field(default_factory=list, description="证据来源引用列表", examples=[[]])
    create_time: UtcDatetime = Field(description="创建时间", examples=["2026-12-15T08:00:00Z"])
    update_time: UtcDatetime = Field(description="更新时间", examples=["2026-12-15T08:00:00Z"])


class MemoryItemPageOut(PageOut[MemoryItemOut]):
    """记忆条目分页结果。"""


class MemoryCreateIn(BaseModel):
    """人工新增记忆条目。"""

    scope: MemoryScopeTargetIn = Field(description="归属范围", examples=[{"kind": "personal"}])
    kind: MemoryKind = Field(description="记忆类别", examples=["preference"])
    subject: str = Field(min_length=1, max_length=255, description="主题或适用对象", examples=["周报格式"])
    content: str = Field(min_length=1, max_length=4000, description="记忆正文", examples=["周报先列风险，再列进展"])
    applies_when: str | None = Field(default=None, max_length=512, description="适用条件", examples=["撰写周报时", None])
    pref_key: str | None = Field(default=None, max_length=128, description="可枚举偏好的稳定键", examples=["weekly_report.section_order", None])
    valid_from: datetime | None = Field(default=None, description="有效期起点", examples=[None])
    valid_to: datetime | None = Field(default=None, description="有效期终点", examples=[None])
    pinned: bool = Field(default=False, description="是否置顶为常驻记忆", examples=[False])
    operation_key: str | None = Field(
        default=None, max_length=128, description="同范围幂等键：相同键相同内容返回原结果，同键异参拒绝", examples=["create-weekly-pref-1", None]
    )


class MemoryReviseIn(BaseModel):
    """更正生效条目（需 If-Match 携带当前修订号，过期返回 412）。"""

    subject: str | None = Field(default=None, min_length=1, max_length=255, description="新主题；留空保持不变", examples=["周报格式"])
    content: str | None = Field(default=None, min_length=1, max_length=4000, description="新正文；留空保持不变", examples=["周报先列风险和阻塞，再列进展"])
    applies_when: str | None = Field(default=None, max_length=512, description="新适用条件；留空保持不变", examples=[None])
    valid_to: datetime | None = Field(default=None, description="新有效期终点；留空保持不变", examples=[None])
    pinned: bool | None = Field(default=None, description="是否置顶；留空保持不变", examples=[True, None])


class MemoryForgetIn(BaseModel):
    """遗忘条目（需 If-Match 携带当前修订号）。"""

    note: str | None = Field(default=None, max_length=255, description="可选遗忘说明", examples=["客户已更换联系人", None])


class MemoryReviewIn(BaseModel):
    """审核待审建议（需 If-Match 携带建议当前修订号）。"""

    decision: MemoryReviewDecision = Field(description="处理决定：approve 确认 / reject 驳回", examples=["approve"])
    subject: str | None = Field(default=None, min_length=1, max_length=255, description="编辑后确认的主题；留空沿用建议", examples=[None])
    content: str | None = Field(
        default=None, min_length=1, max_length=4000, description="编辑后确认的正文；留空沿用建议", examples=["华东一期 12 月 18 日验收"]
    )
    note: str | None = Field(default=None, max_length=255, description="审核备注", examples=[None])


class MemorySettingsUpdateIn(BaseModel):
    """更新范围记忆策略设置（字段留空保持不变）。"""

    scope: MemoryScopeTargetIn = Field(description="归属范围", examples=[{"kind": "project", "project_id": "0b6f3c1e-1d2a-4c55-9a51-2d0a9f7c1b11"}])
    enabled: bool | None = Field(default=None, description="是否启用该范围记忆读取", examples=[True, None])
    learning_mode: MemoryLearningMode | None = Field(default=None, description="学习策略（个人、Agent 与项目范围）", examples=["semi_auto", None])
    project_mode: ProjectMemoryMode | None = Field(default=None, description="项目读取模式（仅 project 范围）", examples=["project_isolated", None])
    extraction_enabled: bool | None = Field(default=None, description="是否开启后台提炼（群范围为后台提议）", examples=[True, None])


class MemorySettingsOut(BaseModel):
    """范围记忆策略设置。"""

    scope: MemoryScopeOut | None = Field(default=None, description="已建立的范围；尚未建立时为空", examples=[None])
    enabled: bool = Field(description="是否启用该范围记忆读取", examples=[True])
    learning_mode: MemoryLearningMode = Field(description="学习策略", examples=["semi_auto"])
    project_mode: ProjectMemoryMode = Field(description="项目读取模式", examples=["default"])
    extraction_enabled: bool = Field(description="是否开启后台提炼", examples=[True])
    policy_version: int = Field(description="策略版本", examples=[1])


class MemoryRecallItemOut(BaseModel):
    """召回预览中的单条记忆及其检索分数。"""

    item: MemoryItemOut = Field(description="回表核验后的记忆条目", examples=[{"id": 101}])
    lexical_score: float = Field(description="词法分", examples=[0.42])
    semantic_score: float = Field(description="语义分", examples=[0.81])
    fused_score: float = Field(description="RRF 融合分", examples=[0.0325])
    pinned_resident: bool = Field(description="是否为置顶常驻条目", examples=[False])


class MemorySearchOut(BaseModel):
    """当前用户在指定范围内的记忆检索预览。"""

    items: list[MemoryRecallItemOut] = Field(description="回表核验后的命中列表", examples=[[]])
    budget_tokens: int = Field(description="本次召回的动态 Token 预算", examples=[1638])
    used_tokens: int = Field(description="已占用的估算 Token 数", examples=[120])
    semantic_enabled: bool = Field(description="本次是否启用向量语义检索（无可用向量模型时自动降级纯词法）", examples=[False])


class MemoryKindCountsOut(BaseModel):
    """四类长期记忆的生效数量分布。"""

    preference: int = Field(default=0, ge=0, description="偏好类生效记忆数量", examples=[3])
    fact: int = Field(default=0, ge=0, description="事实类生效记忆数量", examples=[5])
    decision: int = Field(default=0, ge=0, description="决策类生效记忆数量", examples=[2])
    experience: int = Field(default=0, ge=0, description="经验类生效记忆数量", examples=[1])


class MemoryScopeOverviewItemOut(BaseModel):
    """单个授权可见记忆范围的聚合总览卡片。"""

    scope_kind: MemoryScopeKind = Field(description="记忆范围维度（personal / agent / project / project_agent / space）", examples=["project"])
    scope_id: int | None = Field(default=None, description="已建立的记忆范围 ID；尚未建档时为空", examples=[3, None])
    label: str = Field(description="范围展示名称（如 个人通用记忆、智能体名、项目名或协作空间标题）", examples=["产品研发工作区"])
    agent_id: int | None = Field(default=None, description="关联专职 Agent ID；通用范围为空", examples=[12, None])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID；非项目范围为空", examples=["0b6f3c1e-1d2a-4c55-9a51-2d0a9f7c1b11", None])
    space_id: str | None = Field(default=None, description="所属协作空间 ID；非空间范围为空", examples=["3f2a8e9b-7c41-4a6d-b2c0-5d1e8f9a0b12", None])
    can_manage: bool = Field(default=True, description="当前用户是否对该范围具备新增、修订、审核与策略管理权", examples=[True])
    enabled: bool = Field(default=True, description="该范围是否开启记忆读取", examples=[True])
    active_count: int = Field(default=0, ge=0, description="当前生效记忆条目数量", examples=[6])
    pending_review_count: int = Field(default=0, ge=0, description="待确认记忆建议数量（非空间管理员视角恒为 0）", examples=[1])
    pinned_count: int = Field(default=0, ge=0, description="已置顶常驻生效记忆数量", examples=[2])
    by_kind: MemoryKindCountsOut = Field(
        default_factory=MemoryKindCountsOut,
        description="该范围生效记忆的四类数量分布",
        examples=[{"preference": 2, "fact": 3, "decision": 1, "experience": 0}],
    )
    updated_at: UtcDatetime | None = Field(default=None, description="该范围最近一次记忆变更时间（UTC）", examples=["2026-12-16T08:00:00Z", None])


class MemoryOverviewOut(BaseModel):
    """当前用户在当前租户下跨四维授权可见记忆范围的分类总览。"""

    total_active: int = Field(default=0, ge=0, description="全部授权可见范围的生效记忆总数", examples=[18])
    total_pending_review: int = Field(default=0, ge=0, description="全部可管理范围的待审建议总数", examples=[2])
    total_pinned: int = Field(default=0, ge=0, description="全部授权可见范围的置顶常驻记忆总数", examples=[4])
    totals_by_kind: MemoryKindCountsOut = Field(
        default_factory=MemoryKindCountsOut,
        description="全部授权可见生效记忆按类别汇总分布",
        examples=[{"preference": 5, "fact": 8, "decision": 3, "experience": 2}],
    )
    personal: MemoryScopeOverviewItemOut = Field(
        description="个人通用记忆范围总览",
        examples=[{"scope_kind": "personal", "label": "个人通用记忆", "active_count": 4}],
    )
    agents: list[MemoryScopeOverviewItemOut] = Field(
        default_factory=list,
        description="个人与专职智能体专属记忆范围列表（非零项排前）",
        examples=[[]],
    )
    projects: list[MemoryScopeOverviewItemOut] = Field(
        default_factory=list,
        description="未归档自有项目工作区（含项目内专职 Agent）记忆范围列表（非零项排前）",
        examples=[[]],
    )
    spaces: list[MemoryScopeOverviewItemOut] = Field(
        default_factory=list,
        description="未归档已加入协作空间记忆范围列表（非零项排前）",
        examples=[[]],
    )
