# -*- coding: utf-8 -*-

from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, Integer, JSON, Numeric, String, Text, UniqueConstraint
from sqlalchemy.dialects.mysql import DATETIME
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime

class ProviderConnection(CustomBaseModel):
    __table_name__ = "provider_connection"
    __table_args__ = (
        UniqueConstraint("name_key", name="uq_yp_provider_connection_name_key"),
        {
            "comment": "模型供应商连接表",
        },
    )

    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="连接名称")
    name_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="小写连接名称唯一键")
    kind: Mapped[str] = mapped_column(String(32), nullable=False, comment="供应商类型")
    base_url: Mapped[str] = mapped_column(String(512), nullable=False, comment="供应商接口根地址")
    encrypted_credentials: Mapped[str | None] = mapped_column(Text, nullable=True, comment="加密的 API 密钥和自定义请求头")
    has_api_key: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否配置 API 密钥")
    has_custom_headers: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否配置自定义请求头")
    api_version: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="供应商接口版本")
    region: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="供应商区域")
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=15, comment="请求超时秒数")
    remark: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="备注")
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")


class ProviderRetryCooldown(CustomBaseModel):
    """同一连接的不同操作具有独立的冷却期限和上游状态。"""

    __table_name__ = "provider_retry_cooldown"
    __table_args__ = (
        {
            "comment": "供应商操作故障冷却和探测窗口",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    provider_id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="供应商连接 ID")
    operation: Mapped[str] = mapped_column(String(24), primary_key=True, comment="独立的模型请求操作")
    blocked_until: Mapped[datetime] = mapped_column(
        ShanghaiDateTime().with_variant(DATETIME(fsp=6), "mysql"),
        nullable=False,
        comment="冷却或探测窗口到期时间",
    )
    upstream_status: Mapped[int] = mapped_column(Integer, nullable=False, comment="最近的脱敏瞬时失败状态")


class ModelCatalog(CustomBaseModel):
    __table_name__ = "model_catalog"
    __table_args__ = (
        UniqueConstraint("provider_id", "external_id", name="uq_yp_model_catalog_provider_external"),
        UniqueConstraint("default_slot", name="uq_yp_model_catalog_default_slot"),
        {
            "comment": "可选模型表",
        },
    )

    provider_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属供应商连接 ID")
    external_id: Mapped[str] = mapped_column(String(255), nullable=False, comment="供应商模型 ID")
    display_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="模型显示名称")
    capabilities: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="模型能力标签")
    verified_capabilities: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="实际探测通过的模型能力")
    capabilities_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="能力是否已实际验证")
    embedding_dimensions: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="实际嵌入探测通过的向量维度")
    availability_failure: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="最近确认的模型访问故障，空值表示未被阻断")
    availability_checked_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="最近模型访问状态核验时间")
    context_window: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="上下文窗口 Token 数")
    input_price: Mapped[Decimal | None] = mapped_column(Numeric(14, 6), nullable=True, comment="每百万输入 Token 价格")
    output_price: Mapped[Decimal | None] = mapped_column(Numeric(14, 6), nullable=True, comment="每百万输出 Token 价格")
    price_currency: Mapped[str] = mapped_column(String(3), nullable=False, default="USD", comment="价格币种 ISO 4217 代码")
    is_default: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否为默认模型")
    default_slot: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="全局默认模型占位键")
    creator_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="创建人 ID")
