import ast
import hashlib
import json
import re
from collections import Counter
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name

from app.core.enums.tool import RecoveryPolicy, ScriptLanguage, ToolEffect, ToolKind
from app.models.tool import UserTool, UserToolVersion
from app.services.tools.registry import LEGACY_RESERVED_TOOL_NAMES, iter_catalog_entries


def list_builtin_tools() -> list[dict]:
    return [
        {
            "model_name": entry.model_name,
            "display_name": entry.display_name,
            "description": entry.description,
            "kind": "builtin",
            "visibility": "builtin",
            "tier": entry.tier,
            "capability_key": entry.capability_key,
        }
        for entry in iter_catalog_entries()
    ]


def reserved_tool_names() -> frozenset[str]:
    return LEGACY_RESERVED_TOOL_NAMES | {"tool_search"} | frozenset(entry.model_name for entry in iter_catalog_entries())


TOOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
MAX_SOURCE_BYTES = 64 * 1024
MAX_SCHEMA_BYTES = 16 * 1024


def normalize_requirements(items: list[str] | None) -> list[str]:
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
    return tool.display_name or tool.name


def model_tool_name(tool: UserTool) -> str:
    return f"user_tool_{tool.id}_{tool.name}"


def tool_name_aliases(tools: list[UserTool], reserved_names: set[str] | frozenset[str]) -> dict[str, str]:
    counts = Counter(tool.name for tool in tools)
    reserved = set(reserved_names) | {model_tool_name(tool) for tool in tools}
    return {tool.name: model_tool_name(tool) for tool in tools if counts[tool.name] == 1 and tool.name not in reserved}


def skill_tool_catalog(tools: list[UserTool], aliases: dict[str, str]) -> str:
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
    if TOOL_NAME_RE.fullmatch(name) is None:
        raise ValueError("Tool 内部调用标识只能使用小写字母、数字和下划线，且以字母开头")
    if kind != ToolKind.SCRIPT:
        raise ValueError("Tool 仅支持脚本类型，MCP 工具请通过 MCP 连接管理")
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
    if requirements and fields.get("script_language") != ScriptLanguage.PYTHON:
        raise ValueError("只有 Python 脚本 Tool 可以声明 pip 依赖")
    language, source = fields.get("script_language"), fields.get("source_code")
    if language not in ScriptLanguage or not isinstance(source, str) or not 1 <= len(source.encode()) <= MAX_SOURCE_BYTES:
        raise ValueError("脚本需提供 64 KiB 内的 Python 或 Bash 源码")
    if language == ScriptLanguage.PYTHON:
        try:
            ast.parse(source)
        except SyntaxError as exc:
            raise ValueError("Python 脚本语法无效") from exc
    effect = ToolEffect.READ
    approval = bool(fields.get("requires_approval", False))
    fields["requirements"] = requirements
    fields["recovery_policy"] = RecoveryPolicy.SAFE
    fields["requires_approval"] = approval
    fields["effect"] = effect
    digest = hashlib.sha256(json.dumps(fields, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()
    return effect, kind, approval, digest


def version_fields(body: dict, previous: UserToolVersion | None = None) -> dict:
    keys = (
        "requirements",
        "input_schema",
        "script_language",
        "source_code",
        "recovery_policy",
        "requires_approval",
    )
    fields = {key: getattr(previous, key) if previous is not None else None for key in keys}
    fields.update({key: value for key, value in body.items() if key in keys})
    if fields.get("requirements") is None:
        fields["requirements"] = []
    if fields.get("requires_approval") is None:
        fields["requires_approval"] = False
    return fields
