# -*- coding: utf-8 -*-
"""内网多模态模型供应商、逻辑模型、节点池、默认槽位与能力探测接口契约（v2）。"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, StringConstraints, model_validator

from app.core.enums.model import (
    ModelCapability,
    ModelDefaultSlot,
    ModelFamily,
    ModelKind,
    ModelProbeFailure,
    ProviderAuthType,
    ProviderKind,
)
from app.core.enums.run import SessionModelReason
from app.core.http import UtcDatetime

Capability = ModelCapability
ProbeCapability = Literal[
    ModelCapability.TEXT,
    ModelCapability.VISION,
    ModelCapability.TOOLS,
    ModelCapability.STREAMING,
    ModelCapability.STRUCTURED_OUTPUT,
    ModelCapability.REASONING,
    ModelCapability.EMBEDDING,
    ModelCapability.RERANK,
    ModelCapability.OCR,
]
ConnectionName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
BaseUrl = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
ExternalModelId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]
DisplayName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]


class ProviderCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: ConnectionName = Field(description="内网推理通道连接名称", examples=["内网 vLLM 集群 A"])
    kind: ProviderKind = Field(default=ProviderKind.OPENAI_COMPATIBLE, description="推理引擎或协议类型", examples=["vllm"])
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
    verify_ssl: bool = Field(default=True, description="是否校验证书链", examples=[True])
    ca_bundle_path: str | None = Field(default=None, max_length=512, description="内网私有 CA 证书路径", examples=["/etc/ssl/certs/intranet-ca.pem"])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="单通道最大在途请求并发数", examples=[32])
    remark: str | None = Field(default=None, max_length=512, description="备注", examples=["昇腾 910B 推理集群"])
    status: Literal[0, 1] = Field(default=1, description="状态：1 启用，0 停用", examples=[1])


class ProviderUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: ConnectionName | None = Field(default=None, description="内网推理通道连接名称", examples=["内网 vLLM 集群 B"])
    kind: ProviderKind | None = Field(default=None, description="推理引擎或协议类型", examples=["sglang"])
    base_url: BaseUrl | None = Field(default=None, description="推理服务根地址", examples=["http://192.168.7.154:8000/v1"])
    auth_type: ProviderAuthType | None = Field(default=None, description="认证策略", examples=["api_key_header"])
    auth_config: dict[str, Any] | None = Field(default=None, description="非敏感认证配置与动态透传头映射", examples=[{"header_name": "X-Api-Key"}])
    api_key: SecretStr | None = Field(default=None, description="接口主密钥；省略保留，传 null 清除", examples=["sk-new-token"])
    custom_headers: dict[str, SecretStr] | None = Field(default=None, description="敏感自定义请求头；省略保留，传 null 清除", examples=[{"X-Auth-Token": "new-secret"}])
    access_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK Access Key；省略保留，传 null 清除", examples=["ak-new"])
    secret_key: SecretStr | None = Field(default=None, description="HMAC/AK-SK Secret Key；省略保留，传 null 清除", examples=["sk-new"])
    client_id: SecretStr | None = Field(default=None, description="OAuth2 客户端 ID；省略保留，传 null 清除", examples=["client-new"])
    client_secret: SecretStr | None = Field(default=None, description="OAuth2 客户端密钥；省略保留，传 null 清除", examples=["secret-new"])
    connect_timeout_seconds: int | None = Field(default=None, ge=1, le=120, description="TCP/TLS 建连超时秒数", examples=[5])
    first_token_timeout_seconds: int | None = Field(default=None, ge=5, le=3600, description="首字节/Prefill 响应超时秒数", examples=[180])
    stream_idle_timeout_seconds: int | None = Field(default=None, ge=5, le=600, description="流式相邻分片空闲超时秒数", examples=[30])
    verify_ssl: bool | None = Field(default=None, description="是否校验证书链", examples=[False])
    ca_bundle_path: str | None = Field(default=None, max_length=512, description="内网私有 CA 证书路径", examples=["/etc/ssl/certs/intranet-ca.pem"])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="单通道最大在途请求并发数；null 清除上限", examples=[64])
    remark: str | None = Field(default=None, max_length=512, description="备注", examples=["已完成密钥轮换"])
    status: Literal[0, 1] | None = Field(default=None, description="状态：1 启用，0 停用", examples=[1])


class ProviderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="供应商连接 ID", examples=[1])
    name: str = Field(description="供应商连接名称", examples=["内网 vLLM 集群 A"])
    kind: ProviderKind = Field(description="推理引擎或协议类型", examples=["vllm"])
    base_url: str = Field(description="推理服务根地址", examples=["http://192.168.7.153:8000/v1"])
    auth_type: ProviderAuthType = Field(description="认证策略", examples=["bearer"])
    auth_config: dict[str, Any] = Field(default_factory=dict, description="非敏感认证配置与透传头映射", examples=[{}])
    has_api_key: bool = Field(description="是否已配置主密钥或凭据", examples=[True])
    has_custom_headers: bool = Field(description="是否已配置敏感自定义请求头", examples=[False])
    connect_timeout_seconds: int = Field(description="TCP/TLS 建连超时秒数", examples=[5])
    first_token_timeout_seconds: int = Field(description="首字节/Prefill 响应超时秒数", examples=[120])
    stream_idle_timeout_seconds: int = Field(description="流式相邻分片空闲超时秒数", examples=[30])
    verify_ssl: bool = Field(description="是否校验证书链", examples=[True])
    ca_bundle_path: str | None = Field(default=None, description="内网私有 CA 证书路径", examples=[None])
    max_concurrency: int | None = Field(default=None, description="单通道最大在途请求并发数", examples=[32])
    remark: str | None = Field(default=None, description="备注", examples=["内网推理通道"])
    status: int | None = Field(description="状态：1 启用，0 停用", examples=[1])
    creator_id: int = Field(description="创建人 ID", examples=[1])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class ProviderPageOut(BaseModel):
    items: list[ProviderOut] = Field(description="当前页推理通道列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的推理通道总数", examples=[2])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ProviderKindOut(BaseModel):
    kind: ProviderKind = Field(description="推理引擎或协议类型标识", examples=["vllm"])
    display_name: str = Field(description="引擎或协议显示名称", examples=["vLLM"])
    description: str = Field(description="适用场景简述", examples=["高性能开源推理引擎，支持 APC 前缀缓存与受限解码"])
    supported_model_kinds: list[ModelKind] = Field(description="该引擎常见支持的模型模态", examples=[["chat", "embedding", "rerank"]])
    suggested_base_url: str | None = Field(default=None, description="建议的服务根地址示例", examples=["http://127.0.0.1:8000/v1"])


class ModelEndpointIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_id: int = Field(gt=0, description="所属推理通道连接 ID", examples=[1])
    external_id: ExternalModelId = Field(description="该副本节点的上游模型 ID", examples=["Qwen3-235B-A22B"])
    weight: int = Field(default=100, ge=1, le=10000, description="同优先级内一致性哈希权重", examples=[100])
    priority: int = Field(default=0, ge=0, le=100, description="节点优先级（0 为主层，大于 0 为备层）", examples=[0])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="该副本节点最大在途并发数", examples=[16])
    enabled: bool = Field(default=True, description="是否参与调度", examples=[True])
    remark: str | None = Field(default=None, max_length=255, description="副本节点备注", examples=["昇腾节点 01"])


class ModelEndpointUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    external_id: ExternalModelId | None = Field(default=None, description="上游模型 ID", examples=["Qwen3-235B-A22B"])
    weight: int | None = Field(default=None, ge=1, le=10000, description="一致性哈希权重", examples=[100])
    priority: int | None = Field(default=None, ge=0, le=100, description="节点优先级", examples=[1])
    max_concurrency: int | None = Field(default=None, ge=1, le=4096, description="该副本节点最大在途并发数；null 清除", examples=[16])
    enabled: bool | None = Field(default=None, description="是否参与调度", examples=[True])
    remark: str | None = Field(default=None, max_length=255, description="副本节点备注", examples=["备用节点"])


class ModelEndpointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int = Field(description="副本节点 ID", examples=[1])
    model_id: int = Field(description="所属逻辑模型 ID", examples=[1])
    provider_id: int = Field(description="所属推理通道连接 ID", examples=[1])
    external_id: str = Field(description="上游模型 ID", examples=["Qwen3-235B-A22B"])
    weight: int = Field(description="一致性哈希权重", examples=[100])
    priority: int = Field(description="节点优先级", examples=[0])
    max_concurrency: int | None = Field(default=None, description="节点最大在途并发数", examples=[16])
    enabled: bool = Field(description="是否参与调度", examples=[True])
    remark: str | None = Field(default=None, description="副本节点备注", examples=["主节点"])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])


class ModelCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: DisplayName = Field(description="逻辑模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind = Field(default=ModelKind.CHAT, description="模型模态类别", examples=["chat"])
    model_family: ModelFamily = Field(default=ModelFamily.GENERAL, description="模型族预设标识", examples=["qwen"])
    capabilities: list[Capability] = Field(default_factory=list, description="模型声明的能力标签", examples=[["text", "streaming", "tools"]])
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
    max_output_tokens: int | None = Field(default=None, gt=0, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, gt=0, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] = Field(default_factory=dict, description="引擎与模型族方言覆盖配置", examples=[{}])
    status: Literal[0, 1] = Field(default=1, description="状态：1 启用，0 停用", examples=[1])
    endpoints: list[ModelEndpointIn] = Field(
        min_length=1,
        max_length=32,
        description="初始绑定的物理推理节点列表（至少 1 个）",
        examples=[[{"provider_id": 1, "external_id": "Qwen3-32B"}]],
    )


class ModelUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: DisplayName | None = Field(default=None, description="模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind | None = Field(default=None, description="模型模态类别", examples=["chat"])
    model_family: ModelFamily | None = Field(default=None, description="模型族预设标识", examples=["qwen"])
    capabilities: list[Capability] | None = Field(default=None, description="模型声明的能力标签", examples=[["text", "tools"]])
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
    max_output_tokens: int | None = Field(default=None, gt=0, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, gt=0, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] | None = Field(default=None, description="引擎与模型族方言覆盖配置", examples=[{}])
    status: Literal[0, 1] | None = Field(default=None, description="状态：1 启用，0 停用", examples=[1])


class ModelDefaultsOut(BaseModel):
    chat_default: int | None = Field(default=None, description="平台默认对话模型 ID", examples=[1, None])
    summary_default: int | None = Field(default=None, description="平台默认摘要快模型 ID", examples=[2, None])
    embedding_default: int | None = Field(default=None, description="平台默认向量模型 ID", examples=[None])
    rerank_default: int | None = Field(default=None, description="平台默认重排模型 ID", examples=[None])
    ocr_default: int | None = Field(default=None, description="平台默认 OCR 模型 ID", examples=[None])


class ModelDefaultsUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    chat_default: int | None = Field(default=None, gt=0, description="对话默认槽位模型 ID；传 null 清除", examples=[1, None])
    summary_default: int | None = Field(default=None, gt=0, description="摘要默认槽位模型 ID；传 null 清除", examples=[2, None])
    embedding_default: int | None = Field(default=None, gt=0, description="向量默认槽位模型 ID；传 null 清除", examples=[None])
    rerank_default: int | None = Field(default=None, gt=0, description="重排默认槽位模型 ID；传 null 清除", examples=[None])
    ocr_default: int | None = Field(default=None, gt=0, description="OCR 默认槽位模型 ID；传 null 清除", examples=[None])


class ModelOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="逻辑模型 ID", examples=[1])
    display_name: str = Field(description="模型显示名称", examples=["Qwen3 32B"])
    model_kind: ModelKind = Field(description="模型模态类别", examples=["chat"])
    model_family: ModelFamily = Field(description="模型族预设标识", examples=["qwen"])
    capabilities: list[Capability] = Field(description="模型声明的能力标签", examples=[["text", "streaming"]])
    verified_capabilities: list[Capability] = Field(description="实际探测通过的模型能力", examples=[["text"]])
    capabilities_verified: bool = Field(description="声明能力是否全部已验证", examples=[False])
    availability_failure: str | None = Field(default=None, description="最近确认的模型访问故障", examples=[None])
    availability_checked_at: UtcDatetime | None = Field(default=None, description="最近模型访问状态核验时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    context_window: int | None = Field(default=None, description="上下文窗口大小（Token 数）", examples=[131072])
    max_output_tokens: int | None = Field(default=None, description="模型物理最大输出 Token 数", examples=[16384])
    embedding_dimensions: int | None = Field(default=None, description="向量模型输出维度", examples=[1024])
    dialect_config: dict[str, Any] = Field(default_factory=dict, description="引擎与模型族方言覆盖配置", examples=[{}])
    default_slots: list[ModelDefaultSlot] = Field(default_factory=list, description="该模型当前绑定的平台默认槽位列表", examples=[["chat_default"]])
    endpoint_count: int = Field(default=0, description="已启用的物理副本节点数量", examples=[1])
    primary_provider_id: int | None = Field(default=None, description="最高优先级物理节点所属推理通道 ID", examples=[1, None])
    primary_provider_name: str | None = Field(default=None, description="最高优先级物理节点所属推理通道名称", examples=["内网 vLLM", None])
    primary_external_id: str | None = Field(default=None, description="最高优先级物理节点的上游模型 ID", examples=["Qwen3-32B", None])
    selectable: bool | None = Field(default=None, description="当以 usable 视图查询时表示当前上下文是否可选", examples=[True, None])
    reason: SessionModelReason | None = Field(default=None, description="不可选原因码", examples=[None])
    notice: str | None = Field(default=None, description="不可选或故障原因说明", examples=[None])
    status: int | None = Field(description="状态：1 启用，0 停用", examples=[1])
    creator_id: int = Field(description="创建人 ID", examples=[1])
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
    model_family: ModelFamily = Field(default=ModelFamily.GENERAL, description="模型族标识", examples=["qwen"])
    capabilities: list[Capability] = Field(default_factory=list, description="模型支持的能力标签", examples=[["text", "streaming"]])
    context_window: int | None = Field(default=None, gt=0, description="上下文窗口大小（Token 数）", examples=[131072])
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
    inferred_family: ModelFamily = Field(default=ModelFamily.GENERAL, description="按名称推断的模型族", examples=["qwen"])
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
    failure: Literal["authentication", "rate_limit", "model_list_unavailable", "timeout", "network", "upstream", "invalid_response"] | None = Field(
        default=None,
        description="连接失败原因",
        examples=["timeout"],
    )


class ModelTestOut(BaseModel):
    record_id: int | None = Field(default=None, description="已保存的调用记录 ID", examples=[1])
    model_id: int = Field(description="被测试的模型 ID", examples=[1])
    endpoint_id: int | None = Field(default=None, description="命中的物理节点 ID", examples=[1])
    external_id: str = Field(description="上游模型 ID", examples=["Qwen3-32B"])
    available: bool = Field(description="本次探测调用是否成功", examples=[True])
    latency_ms: int = Field(description="总调用耗时（毫秒）", examples=[350])
    ttft_ms: int | None = Field(default=None, description="首字节响应耗时（毫秒）", examples=[120])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200])
    input_tokens: int | None = Field(default=None, description="输入 Token 数", examples=[24])
    output_tokens: int | None = Field(default=None, description="输出 Token 数", examples=[8])
    cached_input_tokens: int | None = Field(default=None, description="KV-Cache 命中 Token 数", examples=[0])
    reasoning_tokens: int | None = Field(default=None, description="推理思考 Token 数", examples=[0])
    embedding_dimensions: int | None = Field(default=None, description="Embedding 实测维度", examples=[1024])
    failure: ModelProbeFailure | None = Field(default=None, description="探测失败原因", examples=["rate_limit"])


class ModelProbeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    capabilities: list[ProbeCapability] | None = Field(
        default=None,
        description="要并发验证的能力列表；省略时验证模型已声明的全部能力或默认基础能力",
        examples=[["text", "streaming", "tools"]],
    )

    @model_validator(mode="after")
    def _dedupe(self) -> "ModelProbeIn":
        if self.capabilities is not None:
            self.capabilities = list(dict.fromkeys(self.capabilities))
        return self


class CapabilityTestOut(BaseModel):
    capability: ProbeCapability = Field(description="本次验证的能力", examples=["streaming"])
    result: ModelTestOut = Field(
        description="脱敏后的调用结果",
        examples=[{"model_id": 1, "external_id": "Qwen3-32B", "available": True, "latency_ms": 300}],
    )
    verified_capabilities: list[Capability] = Field(description="当前已通过探测的能力", examples=[["text", "streaming"]])


class ModelProbeOut(BaseModel):
    results: list[CapabilityTestOut] = Field(description="各项能力的并发验证结果列表", examples=[[]])
    verified_capabilities: list[Capability] = Field(description="验证汇总后的已通过能力", examples=[["text", "streaming"]])


class ModelCallOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="调用记录 ID", examples=[1])
    actor_id: int = Field(description="发起调用的用户 ID", examples=[1])
    provider_id: int = Field(description="调用时的推理通道 ID", examples=[1])
    model_id: int = Field(description="调用时的模型 ID", examples=[1])
    endpoint_id: int | None = Field(default=None, description="命中的物理推理节点 ID", examples=[1])
    run_id: str | None = Field(default=None, description="关联运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    external_id: str = Field(description="调用时的上游模型 ID", examples=["Qwen3-32B"])
    call_type: str = Field(description="调用类型", examples=["runtime_step"])
    available: bool = Field(description="调用是否成功", examples=[True])
    latency_ms: int = Field(description="总耗时（毫秒）", examples=[350])
    ttft_ms: int | None = Field(default=None, description="首字节响应耗时（毫秒）", examples=[110])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200])
    failure: str | None = Field(default=None, description="脱敏后的故障类别", examples=[None])
    input_tokens: int | None = Field(default=None, description="输入 Token 数", examples=[512])
    output_tokens: int | None = Field(default=None, description="输出 Token 数", examples=[128])
    cached_input_tokens: int | None = Field(default=None, description="KV-Cache 命中 Token 数", examples=[384])
    reasoning_tokens: int | None = Field(default=None, description="推理思考 Token 数", examples=[64])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="调用记录创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class ModelGatewayCallPageOut(BaseModel):
    items: list[ModelCallOut] = Field(description="当前页的推理网关调用记录", examples=[[]])
    total: int = Field(ge=0, description="符合条件的记录总数", examples=[1])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])
