from enum import StrEnum


class UserRole(StrEnum):
    ADMIN = "admin"
    USER = "user"


class Visibility(StrEnum):
    PRIVATE = "private"
    PUBLIC = "public"


class MessageRole(StrEnum):
    USER = "user"
    ASSISTANT = "assistant"
