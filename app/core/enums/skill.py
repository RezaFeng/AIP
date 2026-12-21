from enum import StrEnum


class SkillFileKind(StrEnum):
    INSTRUCTION, REFERENCE, SCRIPT, ASSET, TEXT = "instruction", "reference", "script", "asset", "text"
