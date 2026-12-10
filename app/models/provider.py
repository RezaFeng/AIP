# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import Boolean, Integer, JSON, String, Text, UniqueConstraint, text, true
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.model import ModelFamily, ModelKind, ProviderAuthType
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class ProviderConnection(CustomBaseModel):
    __table_name__ = "provider_connection"
    __table_args__ = (
        UniqueConstraint("name_key", name="uq_yp_provider_connection_name_key"),
        {
            "comment": "内网模型推理通道与供应商连接表",
        },
    )

    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="连接名称")
    name_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="小写连接名称唯一键")
    kind: Mapped[str] = mapped_column(String(32), nullable=False, comment="推理引擎或协议类型")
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
    verify_ssl: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=true(),
        comment="是否校验证书链",
    )
    ca_bundle_path: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="内网私有 CA 证书路径")
    max_concurrency: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="单通道在途请求并发上限")
    remark: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="备注")
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ModelCatalog(CustomBaseModel):
    __table_name__ = "model_catalog"
    __table_args__ = (
        {
            "comment": "逻辑模型目录表（物理节点由 yp_model_endpoint 独立托管）",
        },
    )

    display_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="模型显示名称")
    model_kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=ModelKind.CHAT,
        server_default=ModelKind.CHAT,
        index=True,
        comment="模型模态类别：chat、embedding、rerank、ocr",
    )
    model_family: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ModelFamily.GENERAL,
        server_default=ModelFamily.GENERAL,
        comment="模型族标识：general、qwen、deepseek、minimax、paddleocr",
    )
    capabilities: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="模型声明的能力标签")
    verified_capabilities: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="实际探测通过的模型能力")
    capabilities_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="能力是否已实际验证")
    availability_failure: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="最近确认的模型访问故障，空值表示未被阻断")
    availability_checked_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="最近模型访问状态核验时间")
    context_window: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="上下文窗口 Token 数")
    max_output_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="模型物理最大输出 Token 数")
    embedding_dimensions: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="向量模型输出维度")
    dialect_config: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
        comment="引擎与模型族方言覆盖配置",
    )
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ModelEndpoint(CustomBaseModel):
    __table_name__ = "model_endpoint"
    __table_args__ = (
        UniqueConstraint("model_id", "provider_id", "external_id", name="uq_yp_model_endpoint_model_provider_ext"),
        {
            "comment": "逻辑模型绑定的物理推理节点副本池",
        },
    )

    model_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属逻辑模型 ID")
    provider_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属推理通道连接 ID")
    external_id: Mapped[str] = mapped_column(String(255), nullable=False, comment="该节点对应的上游模型 ID")
    weight: Mapped[int] = mapped_column(Integer, nullable=False, default=100, server_default="100", comment="同优先级内一致性哈希权重")
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="节点优先级（数值越小越优先，大于 0 用作备层）")
    max_concurrency: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="该副本节点的最大在途并发上限")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=true(), comment="该副本节点是否参与调度")
    remark: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="副本节点备注")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ModelDefaultSlotBinding(CustomBaseModel):
    __table_name__ = "model_default_slot"
    __table_args__ = (
        {
            "comment": "平台按业务角色划分的默认模型槽位映射表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    slot: Mapped[str] = mapped_column(String(32), primary_key=True, comment="平台默认角色槽位键")
    model_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="绑定的逻辑模型 ID")
    updated_by: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="最后修改的管理员 ID")
    updated_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=shanghai_now, comment="最后更新时间")
