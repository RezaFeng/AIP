# -*- coding: utf-8 -*-
"""平台内置工具目录唯一数据源：清晰区分系统自动接管工具与 Agent 可配置能力开关。"""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class BuiltinToolEntry:
    """平台内置工具的公开元数据描述。"""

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
        description="将 /workspace 或 /output 中的任意文本或二进制文件发布为可下载交付物卡片",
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
        description="精确替换会话沙箱 /workspace 文本文件的局部片段",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="read_workspace_file",
        display_name="读取工作区文件",
        description="分页读取会话沙箱 /workspace 文本文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="list_workspace_files",
        display_name="列出工作区文件",
        description="列出会话沙箱 /workspace 内文件清单及大小",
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
        model_name="render_skill_document",
        display_name="渲染技能模板文档",
        description="按本轮固定 Skill 版本的 DOCX 模板与字段契约生成报告文件",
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
    BuiltinToolEntry(
        model_name="search_knowledge_base",
        display_name="知识库检索",
        description="检索当前运行关联的知识库授权片段并返回定位引用",
        tier="capability",
        capability_key="knowledge_search",
    ),
    BuiltinToolEntry(
        model_name="read_knowledge_context",
        display_name="知识片段扩展",
        description="按片段标识读取命中知识块前后的连续原文上下文",
        tier="capability",
        capability_key="knowledge_search",
    ),
    BuiltinToolEntry(
        model_name="search_personal_memory",
        display_name="个人记忆检索",
        description="在个人会话中检索用户已保存的个人记忆条目",
        tier="capability",
        capability_key="personal_memory",
    ),
)


def list_builtin_tools() -> list[dict]:
    """返回统一序列化后的内置工具目录条目列表。"""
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
