# -*- coding: utf-8 -*-

"""Skill 不可变包元数据治理契约。"""

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.core.enums.common import Visibility


class SkillUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    category: str | None = Field(default=None, max_length=64, description="Skill 分组名称（传空字符串可清除）", examples=["合同审查"])
    visibility: Visibility | None = Field(default=None, description="可见性范围（private 或 public）", examples=["private"])
    enabled: bool | None = Field(default=None, strict=True, description="是否启用该 Skill", examples=[True])
    current_version: int | None = Field(default=None, ge=1, description="切换或回滚到的已发布不可变版本号", examples=[1])

    @field_validator("category")
    @classmethod
    def normalize_category(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None
