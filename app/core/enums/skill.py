from enum import StrEnum


class SkillActivityPhase(StrEnum):
    INSTRUCTIONS, RESOURCE, SCRIPT = "instructions", "resource", "script"


class SkillFileKind(StrEnum):
    INSTRUCTION, REFERENCE, SCRIPT, ASSET, TEXT = "instruction", "reference", "script", "asset", "text"
