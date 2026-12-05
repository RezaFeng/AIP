# -*- coding: utf-8 -*-
"""知识库检索、文档解析、PDF OCR 与索引任务枚举。"""

from enum import StrEnum


class KnowledgeAnswerMode(StrEnum):
    """智能体知识检索与无证据时的回答策略。"""

    AUTO = "auto"
    KNOWLEDGE_ONLY = "knowledge_only"


class KnowledgeSearchMode(StrEnum):
    """知识检索组合策略。"""

    KEYWORD = "keyword"
    HYBRID = "hybrid"


class KnowledgeProcessingMode(StrEnum):
    """文档加工偏好，自动模式仅使用明确配置的能力。"""

    AUTO = "auto"
    ORIGINAL = "original"
    ENHANCED = "enhanced"


class KnowledgeSourceKind(StrEnum):
    """知识证据来源的结构类型。"""

    TEXT = "text"
    TABLE = "table"
    PDF = "pdf"
    HTML = "html"
    CONFIG = "config"
    SLIDE = "slide"


class KnowledgeContentRole(StrEnum):
    """结构化证据的语义区域，正文与演讲者备注分开存储。"""

    TEXT = "text"
    HEADING = "heading"
    TABLE = "table"
    CODE = "code"
    NOTES = "notes"


class KnowledgePdfMode(StrEnum):
    """PDF 页面提取策略，独立于语义加工模式。"""

    AUTO = "auto"
    TEXT = "text"
    OCR = "ocr"


class KnowledgePdfPageKind(StrEnum):
    """PDF 页面的原始内容分类。"""

    TEXT = "text"
    SCAN = "scan"
    MIXED = "mixed"
    BLANK = "blank"


class KnowledgePdfExtraction(StrEnum):
    """PDF 证据文字的实际提取方式。"""

    NATIVE = "native"
    OCR = "ocr"


class KnowledgePdfLayout(StrEnum):
    """PDF 证据的布局类别。"""

    TEXT = "text"
    TABLE = "table"
    UNVERIFIED = "unverified"


class KnowledgeIndexState(StrEnum):
    """不可变索引代的发布状态。"""

    BUILDING = "building"
    READY = "ready"
    FAILED = "failed"
    CANCELLED = "cancelled"


class KnowledgeJobState(StrEnum):
    """文档异步处理阶段及可恢复终态。"""

    UPLOADED = "uploaded"
    PARSING = "parsing"
    CHUNKING = "chunking"
    ENRICHING = "enriching"
    EMBEDDING = "embedding"
    INDEXING = "indexing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLED = "cancelled"


class KnowledgeFailure(StrEnum):
    """知识任务可对外公开的脱敏失败类别。"""

    PARSE_FAILED = "parse_failed"
    OCR_REQUIRED = "ocr_required"
    OCR_UNAVAILABLE = "ocr_unavailable"
    OCR_LOW_CONFIDENCE = "ocr_low_confidence"
    SIZE_LIMIT = "size_limit"
    CANCELLED = "cancelled"
    SUPERSEDED = "superseded"
    WORKER_INTERRUPTED = "worker_interrupted"
    TIMEOUT = "timeout"
    AUTHENTICATION = "authentication"
    RATE_LIMIT = "rate_limit"
    UPSTREAM = "upstream"
    INVALID_EMBEDDING = "invalid_embedding"
    INVALID_KNOWLEDGE = "invalid_knowledge"
    INVALID_STRUCTURE = "invalid_structure"
    MODEL_UNAVAILABLE = "model_unavailable"
    BUDGET_EXCEEDED = "budget_exceeded"
    STORAGE_UNAVAILABLE = "storage_unavailable"


class KnowledgeVectorBackend(StrEnum):
    """知识向量距离计算适配。"""

    EXACT = "exact"
    PGVECTOR = "pgvector"


class KnowledgeRerank(StrEnum):
    """不依赖额外外部服务的可选重排策略。"""

    NONE = "none"
    COVERAGE = "coverage"
