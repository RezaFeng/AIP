# -*- coding: utf-8 -*-
"""通用账户、权限与消息角色枚举。"""

from enum import Enum, StrEnum


class UserStatus(str, Enum):
    normal = "正常"
    disable = "禁用"


class UserRole(StrEnum):
    """平台用户的访问角色。"""

    ADMIN = "admin"
    USER = "user"


class Visibility(StrEnum):
    """用户资源的可见范围。"""

    PRIVATE = "private"
    PUBLIC = "public"


class MessageRole(StrEnum):
    """平台持久化的会话消息角色。"""

    USER = "user"
    ASSISTANT = "assistant"
