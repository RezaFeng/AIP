# -*- coding: utf-8 -*-
"""远端 MCP 连接、工具目录同步与细粒度共享授权接口契约（v2）。"""

from typing import Annotated, Any
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.common import Visibility
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import ToolApprovalMode


def _validate_mcp_url(value: str) -> str:
    raw = value.strip()
    try:
        parts = urlsplit(raw)
        port = parts.port
        valid = (
            parts.scheme in ("http", "https")
            and bool(parts.hostname)
            and parts.username is None
            and parts.password is None
            and not parts.fragment
            and (port is None or 1 <= port <= 65535)
            and not any(char.isspace() or ord(char) < 32 for char in raw)
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("MCP 地址必须是无内嵌凭据的 HTTP 或 HTTPS 地址，端口范围为 1–65535")
    return raw


class McpConnectionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64, description="MCP 连接名称", examples=["internal-docs"])
    transport: McpTransport = Field(default=McpTransport.STREAMABLE_HTTP, description="MCP 传输协议", examples=["streamable_http"])
    url: str = Field(min_length=1, max_length=512, description="远端 MCP 服务地址", examples=["https://mcp.example.com/mcp"])
    auth_type: McpAuthType = Field(default=McpAuthType.NONE, description="HTTP 鉴权类型", examples=["bearer"])
    secret: str | None = Field(default=None, max_length=8192, description="主鉴权密钥（Bearer Token 或 API Key，仅写入）", examples=[None])
    api_key_header: str | None = Field(default=None, max_length=64, description="API Key 请求头名称", examples=["X-API-Key"])
    headers: dict[str, str] = Field(default_factory=dict, description="自定义普通 HTTP 请求头", examples=[{}])
    sensitive_headers: dict[str, str | None] = Field(default_factory=dict, description="加密存储的敏感请求头键值对", examples=[{}])
    share_credentials: bool = Field(default=False, strict=True, description="是否向获共享用户开放连接凭据", examples=[False])
    enabled: bool = Field(default=True, strict=True, description="是否启用该 MCP 连接", examples=[True])
    stateful: bool = Field(default=False, strict=True, description="远端服务是否需要维持有状态会话", examples=[False])
    approval_mode: ToolApprovalMode = Field(default=ToolApprovalMode.WRITES, description="连接默认审批策略", examples=["writes"])
    visibility: Visibility = Field(
        default=Visibility.PRIVATE,
        description="连接可见范围：private 私有或按人共享，public 平台全员可用（仅管理员）",
        examples=["private"],
    )
    propagate_user_identity: bool = Field(
        default=False,
        strict=True,
        description="是否向远端服务注入平台 HMAC 签名的调用者身份请求头（仅管理员）",
        examples=[False],
    )
    user_binding_mode: McpUserBindingMode = Field(
        default=McpUserBindingMode.NONE,
        description="调用者个人绑定模式：none 免绑定，pairing_code 一次性配对码，oauth_redirect 网页授权跳转，user_secret 个人密钥托管",
        examples=["none"],
    )
    binding_url: str | None = Field(
        default=None,
        max_length=512,
        description="远端个人绑定委托基地址（pairing_code 或 oauth_redirect 模式下必填）",
        examples=[None],
    )

    @field_validator("approval_mode")
    @classmethod
    def validate_approval_mode(cls, value: ToolApprovalMode) -> ToolApprovalMode:
        if value == ToolApprovalMode.INHERIT:
            raise ValueError("连接审批方式不能为 inherit")
        return value

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        return _validate_mcp_url(value)

    @field_validator("binding_url")
    @classmethod
    def validate_binding_url(cls, value: str | None) -> str | None:
        return None if value is None else _validate_mcp_url(value)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("连接名称不能为空白")
        return cleaned


class McpConnectionUpdateIn(BaseModel):
    """局部更新 MCP 连接（JSON Merge Patch：省略保留，secret 传 null 清除凭据，与 Provider 对称）。"""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=64, description="MCP 连接名称", examples=["internal-docs"])
    url: str | None = Field(default=None, min_length=1, max_length=512, description="远端 MCP 服务地址", examples=["https://mcp.example.com/mcp"])
    auth_type: McpAuthType | None = Field(default=None, description="HTTP 鉴权类型", examples=["bearer"])
    secret: str | None = Field(default=None, max_length=8192, description="主鉴权密钥；省略保留，传 null 清除", examples=[None])
    api_key_header: str | None = Field(default=None, max_length=64, description="API Key 请求头名称", examples=["X-API-Key"])
    headers: dict[str, str] | None = Field(default=None, description="替换普通 HTTP 请求头", examples=[{}])
    sensitive_headers: dict[str, str | None] | None = Field(
        default=None,
        description="更新或按 null 删除敏感请求头；整个对象传 null 清空全部敏感头",
        examples=[{}],
    )
    share_credentials: bool | None = Field(default=None, strict=True, description="是否向获共享用户开放连接凭据", examples=[False])
    enabled: bool | None = Field(default=None, strict=True, description="是否启用该 MCP 连接", examples=[True])
    stateful: bool | None = Field(default=None, strict=True, description="远端服务是否需要维持有状态会话", examples=[False])
    approval_mode: ToolApprovalMode | None = Field(default=None, description="连接默认审批策略", examples=["writes"])
    visibility: Visibility | None = Field(
        default=None,
        description="连接可见范围：private 私有或按人共享，public 平台全员可用（仅管理员）",
        examples=["private"],
    )
    propagate_user_identity: bool | None = Field(
        default=None,
        strict=True,
        description="是否向远端服务注入平台 HMAC 签名的调用者身份请求头（仅管理员）",
        examples=[False],
    )
    user_binding_mode: McpUserBindingMode | None = Field(
        default=None,
        description="调用者个人绑定模式：none 免绑定，pairing_code 一次性配对码，oauth_redirect 网页授权跳转，user_secret 个人密钥托管",
        examples=["none"],
    )
    binding_url: str | None = Field(
        default=None,
        max_length=512,
        description="远端个人绑定委托基地址；省略保留，传 null 清空",
        examples=[None],
    )

    @field_validator("approval_mode")
    @classmethod
    def validate_approval_mode(cls, value: ToolApprovalMode | None) -> ToolApprovalMode | None:
        if value == ToolApprovalMode.INHERIT:
            raise ValueError("连接审批方式不能为 inherit")
        return value

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str | None) -> str | None:
        return None if value is None else _validate_mcp_url(value)

    @field_validator("binding_url")
    @classmethod
    def validate_binding_url(cls, value: str | None) -> str | None:
        return None if value is None else _validate_mcp_url(value)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("连接名称不能为空白")
        return cleaned


class McpConnectionSyncIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dry_run: bool = Field(default=False, strict=True, description="是否仅探测远端工具清单而不写入目录", examples=[False])


class McpConnectionShareIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    selection_mode: McpSelectionMode = Field(default=McpSelectionMode.ALL, description="共享给该用户的工具选择模式", examples=["all"])
    allowed_tool_names: list[Annotated[str, Field(min_length=1, max_length=128)]] = Field(
        default_factory=list,
        max_length=128,
        description="白名单模式下授权调用的工具名列表",
        examples=[["search_docs"]],
    )
    allow_credentials: bool = Field(default=False, description="是否允许该共享用户使用连接凭据", examples=[False])

    @model_validator(mode="after")
    def normalize_selection(self):
        self.allowed_tool_names = list(dict.fromkeys(self.allowed_tool_names))
        if self.selection_mode == McpSelectionMode.ALL:
            self.allowed_tool_names = []
        return self


class McpConnectionToolOut(BaseModel):
    id: int | None = Field(default=None, description="已同步工具记录 ID（dry_run 探测时为空）", examples=[1, None])
    connection_id: int | None = Field(default=None, description="所属连接 ID", examples=[1, None])
    remote_name: str = Field(description="远端 MCP 工具名称", examples=["search_docs"])
    description: str = Field(default="", description="工具说明", examples=["检索内部文档"])
    input_schema: dict[str, Any] = Field(default_factory=dict, description="入参 JSON Schema", examples=[{"type": "object"}])
    output_schema: dict[str, Any] | None = Field(default=None, description="可选出参 JSON Schema", examples=[None])
    annotations: dict[str, Any] = Field(default_factory=dict, description="MCP 工具注解", examples=[{}])
    effect: str = Field(default="write", description="工具副作用类别（read 或 write）", examples=["read"])
    enabled: bool = Field(default=True, description="是否启用", examples=[True])
    synced_at: str | None = Field(default=None, description="最近同步时间", examples=[None])
    callability: dict[str, Any] | None = Field(default=None, description="当前用户可调用性评估", examples=[None])


class McpConnectionOut(BaseModel):
    id: int = Field(description="MCP 连接 ID", examples=[1])
    name: str = Field(description="连接名称", examples=["internal-docs"])
    version: int = Field(ge=1, description="并发乐观锁版本号", examples=[1])
    owner_id: int | None = Field(default=None, description="所有者用户 ID", examples=[1])
    can_edit: bool = Field(default=True, description="当前用户是否可编辑", examples=[True])
    transport: str | None = Field(default="streamable_http", description="传输协议", examples=["streamable_http"])
    url: str | None = Field(default=None, description="远端服务地址（仅所有者可见）", examples=["https://mcp.example.com/mcp"])
    auth_type: str | None = Field(default="none", description="鉴权方式", examples=["bearer"])
    api_key_header: str | None = Field(default=None, description="API Key 请求头名", examples=["X-API-Key"])
    header_names: list[str] = Field(default_factory=list, description="普通自定义头名称列表", examples=[[]])
    sensitive_header_names: list[str] = Field(default_factory=list, description="加密敏感头名称列表", examples=[[]])
    has_auth_key: bool = Field(default=False, description="是否配置主密钥", examples=[True])
    has_credentials: bool = Field(default=False, description="是否配置任意加密凭据", examples=[True])
    share_credentials: bool = Field(default=False, description="是否允许共享凭据", examples=[False])
    enabled: bool = Field(description="是否启用", examples=[True])
    stateful: bool = Field(default=False, description="是否有状态会话", examples=[False])
    approval_mode: str = Field(default="writes", description="默认审批策略", examples=["writes"])
    visibility: str = Field(default="private", description="连接可见范围（private 或 public）", examples=["private"])
    propagate_user_identity: bool = Field(default=False, description="是否启用调用者身份签名透传", examples=[False])
    user_binding_mode: str = Field(default="none", description="调用者个人绑定模式", examples=["none"])
    binding_url: str | None = Field(default=None, description="远端绑定委托基地址（仅所有者可见）", examples=[None])
    has_user_credentials: bool = Field(default=False, description="当前用户是否已配置个人凭据（user_secret 模式）", examples=[False])
    share_version: int | None = Field(default=None, description="共享给当前用户时的授权版本", examples=[None])
    share_selection_mode: str | None = Field(default=None, description="共享工具选择模式", examples=[None])
    allow_credentials: bool | None = Field(default=None, description="当前用户是否获准借用凭据", examples=[None])
    tools: list[McpConnectionToolOut] = Field(default_factory=list, description="同步的工具目录列表", examples=[[]])


class McpConnectionPageOut(BaseModel):
    items: list[McpConnectionOut] = Field(description="当前页 MCP 连接列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的连接总数", examples=[2])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class McpSyncResultOut(BaseModel):
    connection_id: int = Field(description="MCP 连接 ID", examples=[1])
    dry_run: bool = Field(default=False, description="是否为仅探测不落库模式", examples=[False])
    total: int = Field(ge=0, description="发现或同步后的有效工具总数", examples=[5])
    added: int = Field(default=0, ge=0, description="新增工具数", examples=[2])
    updated: int = Field(default=0, ge=0, description="更新工具数", examples=[1])
    disabled: int = Field(default=0, ge=0, description="停用工具数", examples=[0])
    tools: list[McpConnectionToolOut] = Field(default_factory=list, description="工具目录列表", examples=[[]])


class McpConnectionShareOut(BaseModel):
    user_id: int = Field(description="获授权用户 ID", examples=[2])
    username: str = Field(description="获授权用户名", examples=["bob"])
    version: int = Field(ge=1, description="共享配置乐观锁版本号", examples=[1])
    selection_mode: McpSelectionMode = Field(description="授权工具选择模式", examples=["all"])
    allowed_tool_names: list[str] = Field(default_factory=list, description="白名单工具列表", examples=[[]])
    allow_credentials: bool = Field(description="是否允许使用连接凭据", examples=[False])


class McpUserBindingStatusOut(BaseModel):
    connection_id: int = Field(description="MCP 连接 ID", examples=[1])
    mode: McpUserBindingMode = Field(description="调用者个人绑定模式", examples=["pairing_code"])
    bound: bool = Field(description="当前用户是否已完成个人绑定", examples=[True])
    online: bool | None = Field(default=None, description="远端个人会话或终端是否在线", examples=[True])
    account_label: str | None = Field(default=None, description="已绑定远端账号或设备标签", examples=["alice@example.com"])
    expires_at: str | None = Field(default=None, description="个人绑定凭据过期时间", examples=[None])
    has_user_credentials: bool = Field(default=False, description="当前用户是否已配置个人托管凭据", examples=[False])
    sensitive_header_names: list[str] = Field(default_factory=list, description="当前用户已配置的个人敏感请求头名称列表", examples=[[]])


class McpUserBindingStartIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    redirect_uri: str | None = Field(
        default=None,
        max_length=1024,
        description="OAuth 授权完成后的前端回跳地址（仅 oauth_redirect 模式使用）",
        examples=["https://app.example.com/settings/mcp"],
    )

    @field_validator("redirect_uri")
    @classmethod
    def validate_redirect_uri(cls, value: str | None) -> str | None:
        return None if value is None else _validate_mcp_url(value)


class McpUserBindingStartOut(BaseModel):
    connection_id: int = Field(description="MCP 连接 ID", examples=[1])
    mode: McpUserBindingMode = Field(description="调用者个人绑定模式", examples=["pairing_code"])
    pairing_code: str | None = Field(default=None, description="一次性配对码（pairing_code 模式返回）", examples=["PAIR-123456"])
    authorize_url: str | None = Field(
        default=None,
        description="远端网页授权跳转地址（oauth_redirect 模式返回）",
        examples=["https://auth.example.com/authorize?state=xyz"],
    )
    ws_url: str | None = Field(default=None, description="远端本地桥接 WebSocket 地址", examples=[None])
    state: str | None = Field(default=None, description="远端绑定流程状态标识", examples=["state-abc"])
    expires_in: int | None = Field(default=None, description="配对码或授权会话有效秒数", examples=[300])
    expires_at: str | None = Field(default=None, description="配对码或授权会话过期时间", examples=[None])
    instruction: str | None = Field(default=None, description="向用户展示的绑定操作说明", examples=["请在客户端输入配对码完成绑定"])


class McpUserSecretUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    secret: str | None = Field(default=None, max_length=8192, description="个人主鉴权密钥；省略保留，传 null 清空", examples=[None])
    sensitive_headers: dict[str, str | None] | None = Field(
        default=None,
        description="更新或按 null 删除个人敏感请求头；整个对象传 null 清空全部个人敏感头",
        examples=[{}],
    )
    clear_credentials: bool = Field(default=False, strict=True, description="是否一次性清空当前用户在该连接上的全部个人凭据", examples=[False])


class McpUserBindingUnbindOut(BaseModel):
    connection_id: int = Field(description="MCP 连接 ID", examples=[1])
    mode: McpUserBindingMode = Field(description="调用者个人绑定模式", examples=["pairing_code"])
    unbound: bool = Field(default=True, description="是否已解除当前用户的个人绑定", examples=[True])
