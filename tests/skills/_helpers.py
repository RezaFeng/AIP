# -*- coding: utf-8 -*-
"""Skill 领域测试共用的 SKILL.md 文本构造函数。"""


def skill_text(name: str, body: str = "步骤", description: str = "测试说明") -> str:
    """构造标准 Skill 说明文件。"""
    return f"---\nname: {name}\ndescription: {description}\n---\n\n# {body}\n"
