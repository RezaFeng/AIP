import ast
import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name
from typing import Literal

from app.core.enums.tool import RecoveryPolicy, ScriptLanguage, ToolEffect, ToolKind
from app.models.tool import UserTool, UserToolVersion


@dataclass(frozen=True, slots=True)
class BuiltinToolEntry:

    model_name: str
    display_name: str
    description: str
    tier: Literal["system", "capability"]
    capability_key: str | None = None


BUILTIN_TOOL_CATALOG: tuple[BuiltinToolEntry, ...] = (
    BuiltinToolEntry(
        model_name="list_session_files",
        display_name="列出会话文件",
        description="列出当前会话（及授权工作区交接）内的历史上传附件与已生成产物",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="read_session_file",
        display_name="分页读取会话文件",
        description="按字符偏移分页读取当前会话内的历史上传附件或生成产物正文",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="publish_workspace_file",
        display_name="发布工作区文件",
        description="将 /workspace 中的任意文本或二进制文件发布为可下载交付物卡片",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="delete_session_file",
        display_name="删除待发布文件",
        description="撤回本轮待发布生成产物",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="write_workspace_file",
        display_name="写入工作区文件",
        description="写入或追加会话沙箱 /workspace 中间文本文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="edit_workspace_file",
        display_name="编辑工作区文件",
        description="精确替换会话沙箱 /workspace 文本文件片段并返回带行号上下文预览",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="read_workspace_file",
        display_name="读取工作区文件",
        description="按行号范围分页读取会话沙箱 /workspace 文本文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="glob_workspace_files",
        display_name="匹配工作区文件",
        description="按通配符与目录范围检索会话沙箱 /workspace 文件清单（按修改时间倒序）",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="grep_workspace_files",
        display_name="检索工作区内容",
        description="按正则表达式或字面量检索会话沙箱 /workspace 文本内容与行号上下文",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="read_tool_result",
        display_name="分页读取工具结果",
        description="按字符偏移分段读取大工具结果或大 MCP 响应快照",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="tool_search",
        display_name="按需加载工具",
        description="在本轮授权集合内按需检索并累加绑定 MCP 或脚本工具参数结构",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="update_task_list",
        display_name="更新任务清单",
        description="在复杂多步骤任务中动态拆解并实时同步步骤进度",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="ask_user",
        display_name="向用户确认",
        description="在缺少关键决策时向用户发起单题选项确认并挂起等待恢复",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="search_skills",
        display_name="检索可用技能",
        description="按关键词检索当前用户可见的已发布 Skill 目录",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="load_skill",
        display_name="加载技能说明",
        description="按需加载指定 Skill 的完整说明与文件清单",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="run_skill_script",
        display_name="运行技能脚本",
        description="在无网络只读沙箱中运行当前已授权 Skill 包内脚本",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="read_workspace_delivery",
        display_name="读取工作区交付",
        description="按字符偏移分页读取授权工作区前序或参考成员交付正文",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="delegate_to_agent",
        display_name="委派专职成员",
        description="由工作区主控编排智能体并行或分波次委派任务给授权专职成员 Agent 执行",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="execute_python",
        display_name="Python 代码执行",
        description="在独立无外网会话沙箱常驻 Python 内核中运行数据分析、绘图与文档生成",
        tier="capability",
        capability_key="code_execution",
    ),
    BuiltinToolEntry(
        model_name="execute_bash",
        display_name="沙箱 Bash 命令",
        description="在独立无外网会话沙箱 /workspace 中执行受控 Bash 命令",
        tier="capability",
        capability_key="code_execution",
    ),
)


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
        for entry in BUILTIN_TOOL_CATALOG
    ]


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
