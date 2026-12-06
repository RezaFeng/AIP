# -*- coding: utf-8 -*-
"""用户 Tool 命名、Schema、依赖规范与执行定义校验。"""

import ast
from collections import Counter
import hashlib
import json
import re

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name

from app.core.enums.common import Visibility
from app.core.enums.tool import RecoveryPolicy, ScriptLanguage, ToolApprovalMode, ToolEffect, ToolKind
from app.models.tool import UserTool, UserToolVersion

TOOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
MAX_SOURCE_BYTES = 64 * 1024
MAX_SCHEMA_BYTES = 16 * 1024


def normalize_requirements(items: list[str] | None) -> list[str]:
    """规范化标准包声明，拒绝 URL、文件路径、pip 参数和过大的输入。"""
    if items is None:
        return []
    if not isinstance(items, list) or len(items) > 32:
        raise ValueError("Python 依赖最多 32 项")
    result = set()
    for item in items:
        if not isinstance(item, str) or not 1 <= len(item.encode()) <= 256 or "\n" in item or "\r" in item:
            raise ValueError("每项依赖必须是 256 字节内的单行包声明")
        try:
            requirement = Requirement(item.strip())
        except InvalidRequirement as exc:
            raise ValueError("依赖需使用标准包名和版本约束，不接受文件路径或 pip 选项") from exc
        if requirement.url is not None:
            raise ValueError("依赖不接受 URL、Git 或本地文件引用")
        requirement.name = canonicalize_name(requirement.name)
        result.add(str(requirement))
    return sorted(result)


def tool_display_name(tool: UserTool) -> str:
    """返回可读显示名称，兼容既有工具和 Skill 管理的脚本。"""
    return tool.display_name or tool.name


def model_tool_name(tool: UserTool) -> str:
    """生成跨所有者唯一、不会覆盖内置工具的模型可见名称。"""
    return f"user_tool_{tool.id}_{tool.name}"


def tool_name_aliases(tools: list[UserTool], reserved_names: set[str] | frozenset[str]) -> dict[str, str]:
    """仅为本轮唯一且不与注册名称冲突的工具生成自然名称别名。"""
    counts = Counter(tool.name for tool in tools)
    reserved = set(reserved_names) | {model_tool_name(tool) for tool in tools}
    return {tool.name: model_tool_name(tool) for tool in tools if counts[tool.name] == 1 and tool.name not in reserved}


def skill_tool_catalog(tools: list[UserTool], aliases: dict[str, str]) -> str:
    """生成本轮已授权工具名称映射，不将 Skill 描述视为新增授权。"""
    lines = [
        "\n\n## 本轮平台工具映射（由服务端生成）",
        "Skill 中的工具名称或同名 .py/.sh 脚本指向下列已注册 Tool；调用对应模型工具，不要尝试读取或执行不存在的脚本文件。",
        "Skill 的 allowed-tools 和文字描述不会新增工具权限。未列出的工具不可调用；重名时须根据明确的工具 ID/所有者选择，否则请用户澄清。",
    ]
    for tool in tools:
        status = "名称唯一" if tool.name in aliases else "名称冲突，必须明确工具 ID/所有者"
        lines.append(f"- {tool_display_name(tool)}（内部标识={tool.name}，Tool ID={tool.id}，所有者={tool.owner_id}，{status}）→ {model_tool_name(tool)}")
    if not tools:
        lines.append("- 本轮未关联可用的用户 Tool。")
    return "\n".join(lines)


def validate_tool_definition(kind: str, name: str, fields: dict) -> tuple[str, str, bool, str]:
    """校验脚本或 MCP 执行定义，并返回读写属性、审批策略及摘要。"""
    if TOOL_NAME_RE.fullmatch(name) is None:
        raise ValueError("Tool 内部调用标识只能使用小写字母、数字和下划线，且以字母开头")
    schema = fields.get("input_schema")
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise ValueError("Tool 参数结构必须是对象型 JSON Schema（type: object），不能提交示例参数或返回结果")
    if len(json.dumps(schema).encode()) > MAX_SCHEMA_BYTES:
        raise ValueError("Tool 参数结构不能超过 16 KiB")
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError("Tool 参数 JSON Schema 无效") from exc
    requirements = normalize_requirements(fields.get("requirements"))
    if requirements and (kind != ToolKind.SCRIPT or fields.get("script_language") != ScriptLanguage.PYTHON):
        raise ValueError("只有 Python 脚本 Tool 可以声明 pip 依赖")
    if kind == ToolKind.SCRIPT:
        language, source = fields.get("script_language"), fields.get("source_code")
        if language not in ScriptLanguage or not isinstance(source, str) or not 1 <= len(source.encode()) <= MAX_SOURCE_BYTES:
            raise ValueError("脚本需提供 64 KiB 内的 Python 或 Bash 源码")
        if any(fields.get(key) for key in ("mcp_url", "mcp_connection_id", "mcp_tool_name", "mcp_config", "encrypted_credentials")):
            raise ValueError("脚本 Tool 不能包含 MCP 连接配置")
        if language == ScriptLanguage.PYTHON:
            try:
                ast.parse(source)
            except SyntaxError as exc:
                raise ValueError("Python 脚本语法无效") from exc
        effect, approval = ToolEffect.READ, fields.get("requires_approval", False)
        fields["recovery_policy"] = RecoveryPolicy.SAFE
        fields["idempotency_key_field"] = None
    elif kind == ToolKind.MCP:
        remote_name = fields.get("mcp_tool_name")
        if not fields.get("mcp_connection_id") or not isinstance(fields.get("mcp_config"), dict) or not isinstance(remote_name, str) or not remote_name or len(remote_name) > 128:
            raise ValueError("MCP Tool 需要有效的共享连接与远端工具名")
        output_schema = fields.get("output_schema")
        if output_schema is not None:
            if not isinstance(output_schema, dict) or output_schema.get("type") != "object":
                raise ValueError("MCP Tool 输出结构必须是对象型 JSON Schema（type: object）")
            if len(json.dumps(output_schema, ensure_ascii=False).encode()) > MAX_SCHEMA_BYTES:
                raise ValueError("MCP Tool 输出结构不能超过 16 KiB")
            try:
                Draft202012Validator.check_schema(output_schema)
            except SchemaError as exc:
                raise ValueError("MCP Tool 输出 JSON Schema 无效") from exc
        if fields.get("source_code") or fields.get("script_language"):
            raise ValueError("MCP Tool 不能包含脚本源码")
        if fields.get("visibility") == Visibility.PUBLIC and fields.get("encrypted_credentials") and not fields.get("share_credentials"):
            raise ValueError("公开 MCP Tool 需明确授权共享连接凭据")
        effect = fields.get("effect") or ToolEffect.WRITE
        mode = fields.get("approval_mode")
        if mode in (None, ToolApprovalMode.INHERIT):
            mode = fields.get("connection_approval_mode", ToolApprovalMode.WRITES)
            if fields.get("approval_mode") is None and fields.get("requires_approval"):
                mode = ToolApprovalMode.ALWAYS
        approval = mode == ToolApprovalMode.ALWAYS or mode == ToolApprovalMode.WRITES and effect != ToolEffect.READ
        policy = fields.get("recovery_policy") or (RecoveryPolicy.SAFE if effect == ToolEffect.READ else RecoveryPolicy.MANUAL)
        key = fields.get("idempotency_key_field")
        if effect == ToolEffect.READ and policy != RecoveryPolicy.SAFE:
            raise ValueError("只读 MCP 使用 safe 恢复策略")
        if effect == ToolEffect.WRITE and policy not in (RecoveryPolicy.MANUAL, RecoveryPolicy.IDEMPOTENT):
            raise ValueError("外部写 MCP 仅支持人工核对或已声明幂等键的策略")
        if policy == RecoveryPolicy.IDEMPOTENT and (not key or schema.get("properties", {}).get(key, {}).get("type") != "string"):
            raise ValueError("幂等写工具必须声明顶层字符串幂等键参数")
        fields["recovery_policy"] = policy
        if policy != RecoveryPolicy.IDEMPOTENT:
            fields["idempotency_key_field"] = None
    else:
        raise ValueError("Tool 类型不受支持")
    fields["requires_approval"] = bool(approval)
    fields["effect"] = effect
    fields.pop("effect_explicit", None)
    fields.pop("read_only_reason", None)
    fields.pop("connection_approval_mode", None)
    digest = hashlib.sha256(json.dumps(fields, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()
    return effect, kind, approval, digest


def version_fields(body: dict, previous: UserToolVersion | None = None) -> dict:
    """构造新版本的完整执行定义并加密新增凭据。"""
    keys = (
        "requirements",
        "input_schema",
        "output_schema",
        "script_language",
        "source_code",
        "mcp_url",
        "mcp_connection_id",
        "mcp_connection_version",
        "mcp_config",
        "mcp_tool_name",
        "share_credentials",
        "encrypted_credentials",
        "recovery_policy",
        "idempotency_key_field",
        "requires_approval",
        "approval_mode",
        "effect_source",
        "mcp_annotations",
        "read_confirmation",
    )
    fields = {key: getattr(previous, key) if previous is not None else None for key in keys}
    fields.update({key: value for key, value in body.items() if key in keys})
    if "approval_mode" in body and "requires_approval" in body:
        raise ValueError("审批覆盖与兼容审批开关不能同时提交")
    if "approval_mode" in body:
        fields["approval_mode"] = body["approval_mode"]
    elif "requires_approval" in body:
        fields["approval_mode"] = ToolApprovalMode.ALWAYS if body["requires_approval"] else ToolApprovalMode.WRITES
    elif fields["approval_mode"] is None:
        fields["approval_mode"] = ToolApprovalMode.ALWAYS if fields["requires_approval"] else ToolApprovalMode.INHERIT
    if previous is None and "requires_approval" not in body:
        fields["requires_approval"] = False
    fields["read_only_reason"] = body.get("read_only_reason")
    fields["effect_explicit"] = "effect" in body
    fields["effect"] = body.get("effect", previous.effect if previous is not None else None)
    fields["requirements"] = normalize_requirements(fields.get("requirements"))
    fields["share_credentials"] = bool(fields["share_credentials"])
    fields["visibility"] = body["visibility"]
    return fields
