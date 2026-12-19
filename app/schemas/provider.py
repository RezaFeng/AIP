# -*- coding: utf-8 -*-
"""模型供应商、模型目录、默认槽位与连通性探测接口契约（v2）。"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, StringConstraints

from app.core.enums.governance import AssetOwnerScope, AssetPublishStatus
from app.core.enums.model import (
    ModelCapability,
    ModelDefaultSlot,
    ModelKind,
    ModelProbeFailure,
    ModelProbeStatus,
    ProviderAuthType,
    ProviderKind,
)
from app.core.enums.run import SessionModelReason
from app.core.http import UtcDatetime

Capability = ModelCapability
ConnectionName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
BaseUrl = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
ExternalModelId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]
DisplayName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]


class ProviderCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: ConnectionName = Field(description="推理通道连接名称", examples=["内网 OpenAI 推理通道"])
    kind: ProviderKind = Field(default=ProviderKind.OPENAI_CHAT, description="上游协议类型", examples=["openai_chat"])
    base_url: BaseUrl = Field(description="推理服务根地址", examples=["http://192.168.7.153:8000/v1"])
    auth_type: ProviderAuthType | None = Field(
        default=None,
        description="认证策略；省略时根据是否传入密钥或请求头自动推断",
        examples=["bearer"],
    )
    auth_config: dict[str, Any] = Field(
        default_factory=dict,
        description="非敏感认证配置（自定义头名、OAuth2 地址、HMAC 模板、透传头映射等）",
        examples=[{"header_name": "X-Api-Key", "passthrough_headers": {"X-User-Id": "user_id"}}],
    )
    api_key: SecretStr | None = Field(default=None, description="接口主密钥或 Bearer Token", examples=["sk-intranet-token"])
    custom_headers: dict[str, SecretStr] | None = Field(
        default=None,
        description="加密保存的敏感自定义请求头",
        examples=[{"X-Auth-Token": "secret-token"}],
    )
    access_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK 认证的 Access Key", examples=["ak-demo"])
    secret_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK 认证的 Secret Key", examples=["sk-demo"])
    client_id: SecretStr | None = Field(default=None, description="OAuth2 Client Credentials 客户端 ID", examples=["client-1"])
    client_secret: SecretStr | None = Field(default=None, description="OAuth2 Client Credentials 客户端密钥", examples=["secret-1"])
    connect_timeout_seconds: int = Field(default=5, ge=1, le=120, description="TCP/TLS 建连超时秒数", examples=[5])
    first_token_timeout_seconds: int = Field(default=120, ge=5, le=3600, description="首字节/Prefill 响应超时秒数", examples=[120])
    stream_idle_timeout_seconds: int = Field(default=30, ge=5, le=600, description="流式相邻分片空闲超时秒数", examples=[30])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="单通道最大在途请求并发数", examples=[32])
    remark: str | None = Field(default=None, max_length=512, description="备注", examples=["内网推理通道"])
    status: Literal[0, 1] = Field(default=1, description="状态：1 启用，0 停用", examples=[1])
    scope: AssetOwnerScope = Field(
        default=AssetOwnerScope.TENANT,
        description="推理通道归属作用域（tenant 租户级，platform 平台级统发）",
        examples=["tenant"],
    )


class ProviderUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: ConnectionName | None = Field(default=None, description="推理通道连接名称", examples=["DeepSeek 通道"])
    kind: ProviderKind | None = Field(default=None, description="上游协议类型", examples=["openai_responses"])
    base_url: BaseUrl | None = Field(default=None, description="推理服务根地址", examples=["http://192.168.7.154:8000/v1"])
    auth_type: ProviderAuthType | None = Field(default=None, description="认证策略", examples=["api_key_header"])
    auth_config: dict[str, Any] | None = Field(default=None, description="非敏感认证配置与动态透传头映射", examples=[{"header_name": "X-Api-Key"}])
    api_key: SecretStr | None = Field(default=None, description="接口主密钥；省略保留，传 null 清除", examples=["sk-new-token"])
    custom_headers: dict[str, SecretStr] | None = Field(
        default=None,
        description="敏感自定义请求头；省略保留，传 null 清除",
        examples=[{"X-Auth-Token": "new-secret"}],
    )
    access_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK Access Key；省略保留，传 null 清除", examples=["ak-new"])
    secret_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK Secret Key；省略保留，传 null 清除", examples=["sk-new"])
    client_id: SecretStr | None = Field(default=None, description="OAuth2 客户端 ID；省略保留，传 null 清除", examples=["client-new"])
    client_secret: SecretStr | None = Field(default=None, description="OAuth2 客户端密钥；省略保留，传 null 清除", examples=["secret-new"])
    connect_timeout_seconds: int | None = Field(default=None, ge=1, le=120, description="TCP/TLS 建连超时秒数", examples=[5])
    first_token_timeout_seconds: int | None = Field(default=None, ge=5, le=3600, description="首字节/Prefill 响应超时秒数", examples=[180])
    stream_idle_timeout_seconds: int | None = Field(default=None, ge=5, le=600, description="流式相邻分片空闲超时秒数", examples=[30])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="单通道最大在途请求并发数；null 清除上限", examples=[64])
    remark: str | None = Field(default=None, max_length=512, description="备注", examples=["已完成密钥轮换"])
    status: Literal[0, 1] | None = Field(default=None, description="状态：1 启用，0 停用", examples=[1])


class ProviderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="供应商连接 ID", examples=[1])
    name: str = Field(description="供应商连接名称", examples=["内网 OpenAI 推理通道"])
    kind: ProviderKind = Field(description="上游协议类型", examples=["openai_chat"])
    base_url: str = Field(description="推理服务根地址", examples=["http://192.168.7.153:8000/v1"])
    auth_type: ProviderAuthType = Field(description="认证策略", examples=["bearer"])
    auth_config: dict[str, Any] = Field(default_factory=dict, description="非敏感认证配置与透传头映射", examples=[{}])
    has_api_key: bool = Field(description="是否已配置主密钥或凭据", examples=[True])
    has_custom_headers: bool = Field(description="是否已配置敏感自定义请求头", examples=[False])
    connect_timeout_seconds: int = Field(description="TCP/TLS 建连超时秒数", examples=[5])
    first_token_timeout_seconds: int = Field(description="首字节/Prefill 响应超时秒数", examples=[120])
    stream_idle_timeout_seconds: int = Field(description="流式相邻分片空闲超时秒数", examples=[30])
    max_concurrency: int | None = Field(default=None, description="单通道最大在途请求并发数", examples=[32])
    remark: str | None = Field(default=None, description="备注", examples=["内网推理通道"])
    status: int | None = Field(description="状态：1 启用，0 停用", examples=[1])
    creator_id: int = Field(description="创建人 ID", examples=[1])
    owner_scope: AssetOwnerScope = Field(default=AssetOwnerScope.TENANT, description="推理通道归属作用域", examples=["tenant"])
    can_edit: bool = Field(default=False, description="当前主体是否具有编辑与管理该推理通道的权限", examples=[True])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class ProviderPageOut(BaseModel):
    items: list[ProviderOut] = Field(description="当前页推理通道列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的推理通道总数", examples=[2])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ProviderKindOut(BaseModel):
    kind: ProviderKind = Field(description="上游协议类型标识", examples=["openai_chat"])
    display_name: str = Field(description="协议显示名称", examples=["OpenAI Chat Completions 兼容"])
    description: str = Field(description="适用场景简述", examples=["标准 /chat/completions、/embeddings、/rerank 兼容协议"])
    supported_model_kinds: list[ModelKind] = Field(description="该协议常见支持的模型模态", examples=[["chat", "embedding", "rerank"]])
    suggested_base_url: str | None = Field(default=None, description="建议的服务根地址示例", examples=["http://127.0.0.1:8000/v1"])


class StandardModelOut(BaseModel):
    canonical_id: str = Field(description="标准模型唯一标识（provider:model_id）", examples=["openai:gpt-5"])
    provider_id: str = Field(description="标准厂商标识", examples=["openai"])
    model_id: str = Field(description="标准模型 ID", examples=["gpt-5"])
    display_name: str = Field(description="标准模型显示名称", examples=["GPT-5"])
    context_window: int | None = Field(default=None, description="权威上下文窗口大小（Token 数）", examples=[400000])


class ModelCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_id: int = Field(gt=0, description="所属推理通道连接 ID", examples=[1])
    external_id: ExternalModelId = Field(description="上游模型 ID", examples=["Qwen3-32B"])
    display_name: DisplayName = Field(description="逻辑模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind = Field(default=ModelKind.CHAT, description="模型模态类别", examples=["chat"])
    capability_overrides: dict[Capability, bool] = Field(
        default_factory=dict,
        description="人工能力覆写（true 强制开启，false 强制关闭）",
        examples=[{"tools": True}],
    )
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
    standard_model: str | None = Field(
        default=None,
        max_length=128,
        description="手动映射的标准模型标识（如 openai:gpt-5），用于自动继承权威上下文窗口",
        examples=["openai:gpt-5", None],
    )
    max_output_tokens: int | None = Field(default=None, gt=0, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, gt=0, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] = Field(default_factory=dict, description="协议参数与方言覆盖配置", examples=[{}])
    status: Literal[0, 1] = Field(default=1, description="状态：1 启用，0 停用", examples=[1])
    scope: AssetOwnerScope = Field(
        default=AssetOwnerScope.TENANT,
        description="逻辑模型归属作用域（tenant 租户级，platform 平台级统发）",
        examples=["tenant"],
    )


class ModelUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_id: int | None = Field(default=None, gt=0, description="所属推理通道连接 ID", examples=[1])
    external_id: ExternalModelId | None = Field(default=None, description="上游模型 ID", examples=["Qwen3-32B"])
    display_name: DisplayName | None = Field(default=None, description="模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind | None = Field(default=None, description="模型模态类别", examples=["chat"])
    capability_overrides: dict[Capability, bool | None] | None = Field(
        default=None,
        description="人工能力覆写（true 强制开启，false 强制关闭，null 清除该项恢复原生；传空对象清空全部覆写）",
        examples=[{"vision": False, "tools": None}],
    )
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
    standard_model: str | None = Field(
        default=None,
        max_length=128,
        description="手动映射的标准模型标识（如 openai:gpt-5），用于自动继承权威上下文窗口",
        examples=["openai:gpt-5", None],
    )
    max_output_tokens: int | None = Field(default=None, gt=0, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, gt=0, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] | None = Field(default=None, description="协议参数与方言覆盖配置", examples=[{}])
    status: Literal[0, 1] | None = Field(default=None, description="状态：1 启用，0 停用", examples=[1])


class ModelDefaultsOut(BaseModel):
    chat_default: int | None = Field(default=None, description="平台默认对话模型 ID", examples=[1, None])
    summary_default: int | None = Field(default=None, description="平台默认摘要快模型 ID", examples=[2, None])
    embedding_default: int | None = Field(default=None, description="平台默认向量模型 ID", examples=[None])
    rerank_default: int | None = Field(default=None, description="平台默认重排模型 ID", examples=[None])


class ModelDefaultsUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    chat_default: int | None = Field(default=None, gt=0, description="对话默认槽位模型 ID；传 null 清除", examples=[1, None])
    summary_default: int | None = Field(default=None, gt=0, description="摘要默认槽位模型 ID；传 null 清除", examples=[2, None])
    embedding_default: int | None = Field(default=None, gt=0, description="向量默认槽位模型 ID；传 null 清除", examples=[None])
    rerank_default: int | None = Field(default=None, gt=0, description="重排默认槽位模型 ID；传 null 清除", examples=[None])


class ModelOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="逻辑模型 ID", examples=[1])
    provider_id: int = Field(description="所属推理通道 ID", examples=[1])
    provider_name: str | None = Field(default=None, description="所属推理通道名称", examples=["内网 OpenAI 推理通道", None])
    external_id: str = Field(description="上游模型 ID", examples=["Qwen3-32B"])
    display_name: str = Field(description="模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind = Field(description="模型模态类别", examples=["chat"])
    native_capabilities: list[Capability] = Field(
        default_factory=list,
        description="基于 Pydantic AI 原生 ModelProfile 派生的默认能力列表",
        examples=[["text", "streaming", "tools", "vision", "structured_output"]],
    )
    capability_overrides: dict[Capability, bool] = Field(
        default_factory=dict,
        description="人工覆写能力开关（true 强制开启，false 强制关闭）",
        examples=[{}],
    )
    effective_capabilities: list[Capability] = Field(
        default_factory=list,
        description="结合原生能力与人工覆写后的当前生效能力",
        examples=[["text", "streaming", "tools"]],
    )
    capabilities_verified: bool = Field(default=False, description="是否已通过连通性探测核验", examples=[True])
    probe_status: ModelProbeStatus = Field(default=ModelProbeStatus.IDLE, description="最近一次连通性探测状态", examples=["verified"])
    availability_failure: str | None = Field(default=None, description="最近确认的模型访问故障", examples=[None])
    availability_checked_at: UtcDatetime | None = Field(default=None, description="最近模型访问状态核验时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    context_window: int | None = Field(default=None, description="上下文窗口大小（Token 数）", examples=[131072])
    probed_context_window: int | None = Field(
        default=None,
        description="最近一次上游探测自动识别的上下文窗口（Token 数）",
        examples=[32768, None],
    )
    standard_model: str | None = Field(
        default=None,
        description="手动映射的标准模型标识（如 openai:gpt-5）",
        examples=["openai:gpt-5", None],
    )
    effective_context_window: int | None = Field(
        default=None,
        description="综合手动配置、标准模型映射与自动识别后的当前生效上下文窗口（Token 数）",
        examples=[400000, None],
    )
    max_output_tokens: int | None = Field(default=None, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] = Field(default_factory=dict, description="协议参数与方言覆盖配置", examples=[{}])
    supports_reasoning_effort: bool = Field(
        default=False,
        description="推理模型是否支持 low/medium/high 三档思考强度调节",
        examples=[True, False],
    )
    default_slots: list[ModelDefaultSlot] = Field(default_factory=list, description="该模型当前绑定的平台默认槽位列表", examples=[["chat_default"]])
    selectable: bool | None = Field(default=None, description="当以 usable 视图查询时表示当前上下文是否可选", examples=[True, None])
    reason: SessionModelReason | None = Field(default=None, description="不可选原因码", examples=[None])
    notice: str | None = Field(default=None, description="不可选或故障原因说明", examples=[None])
    status: int | None = Field(description="状态：1 启用，0 停用", examples=[1])
    creator_id: int = Field(description="创建人 ID", examples=[1])
    owner_scope: AssetOwnerScope = Field(default=AssetOwnerScope.TENANT, description="逻辑模型归属作用域", examples=["tenant"])
    publish_status: AssetPublishStatus = Field(
        default=AssetPublishStatus.DRAFT,
        description="模型发布治理状态",
        examples=["published"],
    )
    published_version: int | None = Field(default=None, description="当前已发布对外生效的配置版本号", examples=[1, None])
    has_unpublished_changes: bool = Field(default=False, description="是否存在未发布的草稿配置变更", examples=[False])
    pending_ticket_id: str | None = Field(default=None, description="当前待审批的发布工单 ID", examples=[None])
    share_scope: str = Field(default="private", description="当前最宽有效共享范围", examples=["tenant"])
    can_edit: bool = Field(default=False, description="当前主体是否可编辑该模型配置", examples=[True])
    can_publish: bool = Field(default=False, description="当前主体是否可发起发布或下架", examples=[True])
    can_grant: bool = Field(default=False, description="当前主体是否可管理该模型的授权分发", examples=[True])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class ModelPageOut(BaseModel):
    items: list[ModelOut] = Field(description="当前页逻辑模型列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的模型总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ModelImportItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    external_id: ExternalModelId = Field(description="从供应商列表选中的模型 ID", examples=["Qwen3-32B"])
    display_name: DisplayName | None = Field(default=None, description="模型显示名称；省略时使用模型 ID", examples=["Qwen3 32B"])
    model_kind: ModelKind = Field(default=ModelKind.CHAT, description="模型模态类别", examples=["chat"])
    capability_overrides: dict[Capability, bool] = Field(
        default_factory=dict,
        description="人工覆写能力开关（true 强制开启，false 强制关闭）",
        examples=[{}],
    )
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
    standard_model: str | None = Field(
        default=None,
        max_length=128,
        description="手动映射的标准模型标识（如 openai:gpt-5）",
        examples=["openai:gpt-5", None],
    )
    max_output_tokens: int | None = Field(default=None, gt=0, description="物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, gt=0, description="向量模型输出维度", examples=[1024])
    status: Literal[0, 1] = Field(default=1, description="状态：1 启用，0 停用", examples=[1])


class ModelImportIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_id: int = Field(gt=0, description="所属推理通道连接 ID", examples=[1])
    models: list[ModelImportItem] = Field(
        min_length=1,
        max_length=100,
        description="选中后要批量导入的模型及补充参数",
        examples=[[{"external_id": "Qwen3-32B"}]],
    )


class ModelImportOut(BaseModel):
    created: list[ModelOut] = Field(description="本次新增的模型", examples=[[]])
    skipped_existing: list[str] = Field(description="已存在并跳过的上游模型 ID", examples=[["Qwen3-32B"]])


class DiscoveredModelOut(BaseModel):
    external_id: str = Field(description="上游返回的模型 ID", examples=["Qwen3-32B"])
    display_name: str = Field(description="建议的模型显示名称", examples=["Qwen3-32B"])
    inferred_kind: ModelKind = Field(default=ModelKind.CHAT, description="按名称推断的模态类别", examples=["chat"])
    detected_context_window: int | None = Field(
        default=None,
        description="上游 /models 返回的上下文窗口长度（如 vLLM max_model_len）",
        examples=[32768, None],
    )
    already_added: bool = Field(description="该模型是否已录入目录", examples=[False])


class ModelDiscoveryOut(BaseModel):
    available: bool = Field(description="模型列表接口是否可用", examples=[True])
    latency_ms: int = Field(description="模型列表请求耗时（毫秒）", examples=[120])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200])
    model_count: int | None = Field(default=None, description="上游返回的模型数量", examples=[2])
    models: list[DiscoveredModelOut] = Field(default_factory=list, description="可选择的模型列表", examples=[[]])
    failure: Literal["authentication", "rate_limit", "model_list_unavailable", "timeout", "network", "upstream", "invalid_response"] | None = Field(
        default=None,
        description="模型列表获取失败原因",
        examples=["timeout"],
    )


class ConnectionTestOut(BaseModel):
    available: bool = Field(description="连接是否可用", examples=[True])
    latency_ms: int = Field(description="连接测试耗时（毫秒）", examples=[120])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200])
    model_count: int | None = Field(default=None, description="上游返回的模型数量", examples=[3])
    models: list[str] = Field(default_factory=list, description="上游返回的模型 ID 列表", examples=[["Qwen3-32B"]])
    model_names: dict[str, str] = Field(default_factory=dict, description="上游提供的模型显示名称", examples=[{"Qwen3-32B": "Qwen3 32B"}])
    model_context_windows: dict[str, int] = Field(
        default_factory=dict,
        description="上游返回的各模型上下文窗口大小（max_model_len / context_length）",
        examples=[{"Qwen3-32B": 32768}],
    )
    failure: Literal["authentication", "rate_limit", "model_list_unavailable", "timeout", "network", "upstream", "invalid_response"] | None = Field(
        default=None,
        description="连接失败原因",
        examples=["timeout"],
    )


class ModelTestOut(BaseModel):
    model_id: int = Field(description="被测试的模型 ID", examples=[1])
    external_id: str = Field(description="上游模型 ID", examples=["Qwen3-32B"])
    available: bool = Field(description="本次探测调用是否成功", examples=[True])
    latency_ms: int = Field(description="总调用耗时（毫秒）", examples=[350])
    ttft_ms: int | None = Field(default=None, description="首字节响应耗时（毫秒）", examples=[120])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200])
    input_tokens: int | None = Field(default=None, description="输入 Token 数", examples=[24])
    output_tokens: int | None = Field(default=None, description="输出 Token 数", examples=[8])
    cached_input_tokens: int | None = Field(default=None, description="KV-Cache 命中 Token 数", examples=[0])
    reasoning_tokens: int | None = Field(default=None, description="推理思考 Token 数", examples=[0])
    reasoning_detected: bool = Field(default=False, description="本次探测响应是否观测到推理思考输出", examples=[False])
    embedding_dimensions: int | None = Field(default=None, description="Embedding 实测维度", examples=[1024])
    failure: ModelProbeFailure | None = Field(default=None, description="探测失败原因", examples=["rate_limit"])


class ModelAgentReferenceOut(BaseModel):
    agent_id: int = Field(description="引用该模型的智能体 ID", examples=[10])
    name: str = Field(description="智能体名称", examples=["财务分析助手"])
    owner_id: int = Field(description="智能体所属用户 ID", examples=[2])
    tenant_id: int | None = Field(default=None, description="智能体所属租户 ID；空值表示平台级智能体", examples=[1, None])
    tenant_name: str | None = Field(default=None, description="智能体所属租户名称", examples=["默认租户", None])
    usage_fields: list[Literal["default", "summary", "fallback"]] = Field(
        description="智能体引用该模型的字段位置集合",
        examples=[["default", "fallback"]],
    )


class ModelReferencesOut(BaseModel):
    model_id: int = Field(description="被盘点的逻辑模型 ID", examples=[1])
    total_agents: int = Field(ge=0, description="引用该模型的未删除智能体总数", examples=[2])
    agents: list[ModelAgentReferenceOut] = Field(default_factory=list, description="引用该模型的智能体清单", examples=[[]])
    default_slots: list[ModelDefaultSlot] = Field(default_factory=list, description="绑定该模型的默认槽位列表", examples=[["chat_default"]])
    project_count: int = Field(ge=0, description="绑定该模型作为默认模型的项目工作区数量", examples=[1])
    space_count: int = Field(ge=0, description="绑定该模型作为默认或路由模型的协作空间数量", examples=[1])
    automation_count: int = Field(ge=0, description="绑定该模型作为覆写模型的自动化规则数量", examples=[0])


class ProviderReferencesOut(BaseModel):
    provider_id: int = Field(description="被盘点的推理通道连接 ID", examples=[1])
    model_ids: list[int] = Field(default_factory=list, description="该通道下未删除的模型 ID 列表", examples=[[1, 2]])
    total_agents: int = Field(ge=0, description="引用该通道下任意模型的去重智能体总数", examples=[3])
    models: list[ModelReferencesOut] = Field(default_factory=list, description="该通道下各模型的引用盘点明细", examples=[[]])


class ModelMigrationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["replace", "follow_conversation"] = Field(
        description="引用迁移策略：replace 批量替换为目标模型，follow_conversation 切回跟随对话模型（置空）",
        examples=["replace"],
    )
    target_model_id: int | None = Field(
        default=None,
        gt=0,
        description="replace 模式下的全局替换目标模型 ID",
        examples=[2, None],
    )
    agent_overrides: dict[int, int | None] = Field(
        default_factory=dict,
        description="按智能体 ID 细粒度指定替换目标模型 ID（null 表示该智能体切回跟随对话模型）",
        examples=[{10: 3, 11: None}],
    )
    inherit_tenant_grants: bool = Field(
        default=False,
        description="平台模型替换为另一平台模型时，是否自动为受影响租户补发目标模型的平台层租户授权（仅平台管理员可用）",
        examples=[False],
    )


class ProviderDeactivateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    migration: ModelMigrationIn | None = Field(
        default=None,
        description="通道下所有受影响模型的默认迁移策略",
        examples=[{"mode": "follow_conversation"}],
    )
    per_model: dict[int, ModelMigrationIn] = Field(
        default_factory=dict,
        description="按模型 ID 单独指定的迁移策略覆写",
        examples=[{1: {"mode": "replace", "target_model_id": 2}}],
    )


class ModelDeactivateOut(BaseModel):
    model_id: int = Field(description="已停用或删除的逻辑模型 ID", examples=[1])
    status: int = Field(description="操作后的模型状态（0 表示已停用）", examples=[0])
    migrated_agents: int = Field(ge=0, description="本次事务原子迁移的智能体数量", examples=[2])
    cleared_slots: int = Field(ge=0, description="本次事务清理的默认模型槽位绑定数量", examples=[1])
    updated_projects: int = Field(ge=0, description="本次事务迁移或清空默认模型的项目工作区数量", examples=[1])
    updated_spaces: int = Field(ge=0, description="本次事务迁移或清空模型的协作空间数量", examples=[1])
    updated_automations: int = Field(ge=0, description="本次事务迁移或清空覆写模型的自动化规则数量", examples=[0])


class ProviderDeactivateOut(BaseModel):
    provider_id: int = Field(description="已停用的推理通道连接 ID", examples=[1])
    status: int = Field(description="操作后的通道状态（0 表示已停用）", examples=[0])
    migrated_agents: int = Field(ge=0, description="本次事务原子迁移的智能体数量", examples=[3])
    cleared_slots: int = Field(ge=0, description="本次事务清理的默认模型槽位绑定数量", examples=[1])
    updated_projects: int = Field(ge=0, description="本次事务迁移或清空默认模型的项目工作区数量", examples=[1])
    updated_spaces: int = Field(ge=0, description="本次事务迁移或清空模型的协作空间数量", examples=[1])
    updated_automations: int = Field(ge=0, description="本次事务迁移或清空覆写模型的自动化规则数量", examples=[0])
