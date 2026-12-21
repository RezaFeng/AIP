from enum import StrEnum


class ArtifactState(StrEnum):
    PENDING, READY, DELETED = "pending", "ready", "deleted"


class ArtifactOrigin(StrEnum):
    UPLOAD, SKILL_RESOURCE, GENERATED = "upload", "skill_resource", "generated"


class ArtifactVisibility(StrEnum):
    DELIVERABLE, INTERNAL = "deliverable", "internal"


class WorkspaceFileSource(StrEnum):
    USER_UPLOAD, AGENT_GENERATED, AUTOMATION_GENERATED = "user_upload", "agent_generated", "automation_generated"
