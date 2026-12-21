# -*- coding: utf-8 -*-
"""多租户五维记忆域 ORM 模型（4 张严格租户隔离表：范围、条目、证据、任务）。"""

from datetime import datetime
import json
from typing import Any

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, cast, text
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import UserDefinedType

from app.core.enums.memory import (
    MemoryItemOrigin,
    MemoryItemState,
    MemoryJobState,
    MemorySourceState,
)
from app.models.base import CustomBaseModel, ShanghaiDateTime

_ACTIVE_JOB_WHERE = text("state IN ('pending', 'claimed')")
_HNSW_VECTOR_DIMS: tuple[int, ...] = (768, 1024, 1536)


class PgVectorType(UserDefinedType):
    """轻量原生 pgvector 列类型：PostgreSQL 编译为 VECTOR，SQLite 退化为 TEXT（零新增第三方依赖）。"""

    cache_ok = True

    def get_col_spec(self, **kw: Any) -> str:
        del kw
        return "VECTOR"

    def bind_processor(self, dialect: Any):
        del dialect

        def process(value: Any) -> str | None:
            if value is None:
                return None
            if isinstance(value, str):
                return value
            return json.dumps([float(v) for v in value], separators=(",", ":"))

        return process

    def bind_expression(self, bindvalue: Any) -> Any:
        return cast(bindvalue, self)


@compiles(PgVectorType, "postgresql")
def _compile_pg_vector_postgresql(type_: PgVectorType, compiler: Any, **kw: Any) -> str:
    del type_, compiler, kw
    return "VECTOR"


@compiles(PgVectorType, "sqlite")
def _compile_pg_vector_sqlite(type_: PgVectorType, compiler: Any, **kw: Any) -> str:
    del type_, compiler, kw
    return "TEXT"


class MemoryScope(CustomBaseModel):
    __table_name__ = "memory_scope"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_yp_memory_scope_subject",
            "tenant_id",
            "kind",
            "subject_key",
            unique=True,
            sqlite_where=text("agent_id IS NULL"),
            postgresql_where=text("agent_id IS NULL"),
        ),
        Index(
            "uq_yp_memory_scope_subject_agent",
            "tenant_id",
            "kind",
            "subject_key",
            "agent_id",
            unique=True,
            sqlite_where=text("agent_id IS NOT NULL"),
            postgresql_where=text("agent_id IS NOT NULL"),
        ),
        {"comment": "记忆归属范围表（个人、个人与 Agent、项目、项目内 Agent、群）"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属租户 ID")
    kind: Mapped[str] = mapped_column(String(24), nullable=False, comment="范围维度：personal / agent / project / project_agent / space")
    subject_key: Mapped[str] = mapped_column(String(64), nullable=False, comment="范围主体键：用户 ID、项目 ID 或群 ID")
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="Agent 专属范围的稳定 Agent ID；通用范围为空")
    owner_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="个人或项目范围的管理者用户 ID；群范围为空")
    settings: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="范围策略设置：学习模式、项目读取模式、开关等")
    policy_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="范围策略版本，变更后在途提炼结果失效")
    enabled_since_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="后台提炼启用水位时间，仅处理之后的来源")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="所属项目或群已删除或归档时取消可见性")


class MemoryItem(CustomBaseModel):
    __table_name__ = "memory_item"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index("ix_yp_memory_item_scope_state", "tenant_id", "scope_id", "state", "pinned"),
        Index("ix_yp_memory_item_target", "tenant_id", "target_item_id", "state"),
        Index(
            "uq_yp_memory_item_operation",
            "tenant_id",
            "scope_id",
            "operation_key",
            unique=True,
            sqlite_where=text("operation_key IS NOT NULL"),
            postgresql_where=text("operation_key IS NOT NULL"),
        ),
        Index(
            "uq_yp_memory_item_active_pref",
            "tenant_id",
            "scope_id",
            "pref_key",
            unique=True,
            sqlite_where=text("state = 'active' AND pref_key IS NOT NULL"),
            postgresql_where=text("state = 'active' AND pref_key IS NOT NULL"),
        ),
        Index(
            "ix_yp_memory_item_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ).ddl_if(dialect="postgresql"),
        *(
            Index(
                f"ix_yp_memory_item_hnsw_{dim}",
                text(f"(embedding::vector({dim})) vector_cosine_ops"),
                postgresql_using="hnsw",
                postgresql_where=text(f"state = 'active' AND is_deleted = 0 AND vector_dims(embedding) = {dim}"),
            ).ddl_if(dialect="postgresql")
            for dim in _HNSW_VECTOR_DIMS
        ),
        Index(
            "ix_yp_memory_item_hnsw_3072",
            text("(embedding::halfvec(3072)) halfvec_cosine_ops"),
            postgresql_using="hnsw",
            postgresql_where=text("state = 'active' AND is_deleted = 0 AND vector_dims(embedding) = 3072"),
        ).ddl_if(dialect="postgresql"),
        {"comment": "记忆条目表（生效条目原位递增版本，内置强一致词法检索文本与唯一向量列，待审建议为独立行）"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属租户 ID")
    scope_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="所属记忆范围 ID")
    kind: Mapped[str] = mapped_column(String(16), nullable=False, comment="记忆类别：preference / fact / decision / experience")
    subject: Mapped[str] = mapped_column(String(255), nullable=False, default="", comment="记忆主题或适用对象")
    content: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="记忆正文；遗忘后清空")
    applies_when: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="适用条件")
    pref_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="可枚举偏好的稳定键；同范围同键仅一条生效")
    valid_from: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="有效期起点")
    valid_to: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="有效期终点")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="乐观锁修订号")
    state: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=MemoryItemState.PENDING_REVIEW.value,
        server_default=MemoryItemState.PENDING_REVIEW.value,
        comment="条目状态：pending_review / active / applied / rejected / invalidated / forgotten",
    )
    pinned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否置顶为常驻记忆")
    target_item_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="修订建议所替换的生效条目 ID")
    expected_revision: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="修订建议基于的目标条目修订号")
    operation_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="同范围操作幂等键")
    request_digest: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="幂等请求摘要，同键异参拒绝")
    origin: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=MemoryItemOrigin.MANUAL.value,
        server_default=MemoryItemOrigin.MANUAL.value,
        comment="写入来源：manual / tool / extractor",
    )
    proposed_by_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="提议该条目的 Agent ID")
    created_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="创建或触发该条目的用户 ID")
    confirmed_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="确认生效的用户 ID")
    confirmed_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="确认生效时间")
    extractor_version: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="提炼插件、模型与提示词版本标识")
    review_note: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="提议原因或审核备注")
    search_text: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
        server_default="",
        comment="词法检索文本（与条目写入同事务同步维护，遗忘时清空）",
    )
    embedding: Mapped[str | None] = mapped_column(
        PgVectorType(),
        nullable=True,
        comment="原生 pgvector 向量列（SQLite 退化为 TEXT，唯一向量存储）；无可用向量模型时为空",
    )
    embedding_key: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="向量模型与维数标识")
    embedding_dim: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="向量维数")
    embedding_revision: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="当前向量对应的条目修订号（异步回填与版本防陈旧校验）",
    )


class MemoryEvidence(CustomBaseModel):
    __table_name__ = "memory_evidence"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index("ix_yp_memory_evidence_source", "tenant_id", "source_type", "source_id"),
        Index("ix_yp_memory_evidence_item", "tenant_id", "item_id"),
        Index("ix_yp_memory_evidence_suppressed", "tenant_id", "scope_id", "suppressed"),
        {"comment": "记忆证据与来源抑制墓碑表"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属租户 ID")
    scope_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="所属记忆范围 ID")
    item_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联记忆条目 ID")
    item_revision: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="证据对应的条目修订号")
    source_type: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        comment="来源类型：manual / run_message / run_steering / ask_user_answer / space_message",
    )
    source_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="不可变来源 ID")
    source_version: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源版本或序号")
    locator: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="证据定位信息")
    source_state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=MemorySourceState.VALID.value,
        server_default=MemorySourceState.VALID.value,
        comment="来源状态：valid / withdrawn",
    )
    claim_digest: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="断言摘要，用于抑制墓碑匹配")
    suppressed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否为遗忘或驳回后的抑制墓碑")
    suppression_reason: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="抑制原因：rejected / forgotten")


class MemoryJob(CustomBaseModel):
    __table_name__ = "memory_job"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "ix_yp_memory_job_due",
            "kind",
            "due_at",
            "id",
            sqlite_where=_ACTIVE_JOB_WHERE,
            postgresql_where=_ACTIVE_JOB_WHERE,
        ),
        Index("uq_yp_memory_job_dedupe", "tenant_id", "dedupe_key", unique=True),
        {"comment": "记忆后台任务表（同事务入队，短事务租约领取）"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属租户 ID")
    kind: Mapped[str] = mapped_column(String(16), nullable=False, comment="任务类型：extract / index")
    scope_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联记忆范围 ID")
    item_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联记忆条目 ID")
    payload: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="任务引用参数（来源引用、目标修订号、操作），不含正文")
    policy_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="入队时的范围策略版本")
    dedupe_key: Mapped[str] = mapped_column(String(191), nullable=False, comment="任务幂等去重键")
    state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=MemoryJobState.PENDING.value,
        server_default=MemoryJobState.PENDING.value,
        comment="任务状态：pending / claimed / done / failed / skipped",
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="已领取执行次数")
    due_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="可领取时间")
    lease_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="执行者租约令牌")
    lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="执行者租约到期时间")
    last_error: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="最近一次脱敏失败原因")
