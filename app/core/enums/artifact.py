# -*- coding: utf-8 -*-
"""附件与生成产物生命周期枚举。"""

from enum import StrEnum


class ArtifactState(StrEnum):
    """附件和生成文件的生命周期。"""

    PENDING = "pending"
    READY = "ready"
    DELETED = "deleted"


class ArtifactOrigin(StrEnum):
    """文件进入平台的来源。"""

    UPLOAD = "upload"
    SKILL_RESOURCE = "skill_resource"
    GENERATED = "generated"


class ArtifactVisibility(StrEnum):
    """生成产物的可见交付范围。"""

    DELIVERABLE = "deliverable"
    INTERNAL = "internal"


class WorkspaceFileSource(StrEnum):
    """项目工作区文件来源类型。"""

    USER_UPLOAD = "user_upload"
    AGENT_GENERATED = "agent_generated"
    AUTOMATION_GENERATED = "automation_generated"
