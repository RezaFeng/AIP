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
        model_name="request_workspace_evidence",
        display_name="请求成员补证",
        description="在工作区协作汇总阶段向本轮其他成员发起补充证据请求",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="create_text_artifact",
        display_name="生成文本文件",
        description="生成可下载的 TXT、Markdown、HTML、JSON 或 CSV 文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="create_document_artifact",
        display_name="生成文档文件",
        description="根据 Markdown 正文生成可下载的 DOCX 或 PDF 文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="create_spreadsheet_artifact",
        display_name="生成表格工作簿",
        description="根据工作表数据生成可下载的 XLSX 表格文件",
        tier="system",
    ),
    BuiltinToolEntry(
        model_name="create_presentation_artifact",
        display_name="生成演示文稿",
        description="根据结构化幻灯片定义生成可编辑的 PPTX 演示文稿",
        tier="system",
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
