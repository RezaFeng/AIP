# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 10:08:18
# @Author  : yangyuexiong
# @File    : knowledge_formats.py

"""集中定义知识库专用扩展格式及解析共享类型，不扩大普通对话附件的上传范围。"""

import unicodedata
from dataclasses import dataclass, field

from app.core.enums.knowledge import KnowledgeFailure

MAX_TEXT_CHARACTERS = 500000
MAX_PARSER_BYTES = 8 * 1024 * 1024

ROUTED_PARSER_VERSION = "structured-formats-v1"
PPTX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
KNOWLEDGE_EXTRA_MEDIA_TYPES = {
    ".html": "text/html",
    ".htm": "text/html",
    ".json": "application/json",
    ".yaml": "application/yaml",
    ".yml": "application/yaml",
    ".pptx": PPTX_MEDIA_TYPE,
}
ROUTED_MEDIA_TYPES = frozenset(KNOWLEDGE_EXTRA_MEDIA_TYPES.values())


class KnowledgeProcessingError(ValueError):
    """携带脱敏失败类别，原始文件和上游异常不写入日志。"""

    def __init__(self, code: KnowledgeFailure):
        """保存可持久化和安全对外展示的失败类别。"""
        self.code = code
        super().__init__(code.value)


@dataclass(frozen=True)
class ParsedKnowledge:
    """规范原文和可追溯页面标题块。"""

    text: str
    blocks: list[dict]
    metadata: dict = field(default_factory=dict)


def normalize_knowledge_text(text: str) -> str:
    """统一换行和 Unicode，保留可直接切片核对的规范原文。"""
    text = unicodedata.normalize("NFC", text.replace("\r\n", "\n").replace("\r", "\n"))
    return "\n".join((line.rstrip() for line in text.replace("\x00", "").splitlines())).strip()
