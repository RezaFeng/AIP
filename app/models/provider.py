# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.model import ModelKind, ModelProbeStatus, ProviderAuthType
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class ProviderConnection(CustomBaseModel):
    __table_name__ = "provider_connection"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_provider_connection_tenant_name_key",
            "tenant_id",
            "name_key",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_provider_connection_platform_name_key",
            "name_key",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        {
            "comment": "模型推理通道与供应商连接表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享通道")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="连接名称")
    name_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="小写连接名称唯一键")
    kind: Mapped[str] = mapped_column(String(32), nullable=False, comment="协议类型：openai_chat、openai_responses")
    base_url: Mapped[str] = mapped_column(String(512), nullable=False, comment="推理服务根地址")
    auth_type: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ProviderAuthType.BEARER,
        server_default=ProviderAuthType.BEARER,
        comment="认证方式：none、bearer、api_key_header、static_headers、oauth2_client_credentials、hmac_ak_sk",
    )
    auth_config: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
        comment="非敏感认证配置与动态透传头映射",
    )
    encrypted_credentials: Mapped[str | None] = mapped_column(Text, nullable=True, comment="加密的密钥、敏感请求头或 AK/SK 凭据")
    has_api_key: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否配置主密钥或凭据")
    has_custom_headers: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否配置自定义或敏感请求头")
    connect_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=5,
        server_default="5",
        comment="TCP/TLS 建连超时秒数",
    )
    first_token_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=120,
        server_default="120",
        comment="首字节/Prefill 响应超时秒数",
    )
    stream_idle_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=30,
        server_default="30",
        comment="流式相邻分片空闲超时秒数",
    )
    max_concurrency: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="单通道在途请求并发上限")
    remark: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="备注")
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ModelCatalog(CustomBaseModel):
    __table_name__ = "model_catalog"
    __tenant_scope__ = "dual"
    __table_args__ = (
        UniqueConstraint("provider_id", "external_id", name="uq_loom_model_catalog_provider_external"),
        {
            "comment": "逻辑模型目录表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享模型")
    provider_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属供应商连接 ID")
    external_id: Mapped[str] = mapped_column(String(255), nullable=False, comment="上游模型 ID")
    display_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="模型显示名称")
    model_kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=ModelKind.CHAT,
        server_default=ModelKind.CHAT,
        index=True,
        comment="模型模态类别：chat、embedding、rerank",
    )
    capability_overrides: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
        comment="人工覆写能力开关（true 强制启用，false 强制禁用）",
    )
    probe_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=ModelProbeStatus.IDLE.value,
        server_default=ModelProbeStatus.IDLE.value,
        comment="后台自动探测状态：idle、queued、probing、verified、failed",
    )
    availability_failure: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="最近确认的模型访问故障，空值表示未被阻断")
    availability_checked_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="最近模型访问状态核验时间")
    context_window: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="管理员显式配置的上下文窗口 Token 数")
    probed_context_window: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="最近一次上游探测自动识别的上下文窗口 Token 数（max_model_len / context_length）",
    )
    standard_model: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="手动映射的标准模型标识（如 openai:gpt-5），用于自动继承标准上下文窗口等元信息",
    )
    max_output_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="模型物理最大输出 Token 数")
    embedding_dimensions: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="向量模型输出维度")
    dialect_config: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
        comment="协议参数与方言覆盖配置",
    )
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")
    published_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="当前已发布对外生效的配置版本号")
    published_snapshot: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="已发布对外生效的配置快照")


class ModelDefaultSlotBinding(CustomBaseModel):
    __table_name__ = "model_default_slot"
    __tenant_scope__ = "explicit"
    __table_args__ = (
        {
            "comment": "平台按业务角色划分的默认模型槽位映射表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    tenant_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=0, server_default="0", comment="所属租户 ID；0 表示平台全局默认槽位")
    slot: Mapped[str] = mapped_column(String(32), primary_key=True, comment="平台默认角色槽位键")
    model_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="绑定的逻辑模型 ID")
    updated_by: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="最后修改的管理员 ID")
    updated_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=shanghai_now, comment="最后更新时间")
