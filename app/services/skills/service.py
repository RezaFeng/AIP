import hashlib
import json
import re
import unicodedata
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any

import yaml
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.models.skill import AgentSkill, Skill

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
MAX_FILES = 32
MAX_FILE_BYTES = 128 * 1024
MAX_TOTAL_BYTES = 512 * 1024
TEMPLATE = "---\nname: example-skill\ndescription: 简要说明何时使用这个 Skill\n---\n\n# 操作说明\n\n写明步骤、约束和预期输出。\n"


def package_path(path: str) -> str:
    if not isinstance(path, str):
        raise ValueError("文件路径必须是字符串")
    value = unicodedata.normalize("NFC", path)
    parts = value.split("/")
    if (
        not value
        or len(value) > 255
        or PurePosixPath(value).as_posix() != value
        or "\\" in value
        or any(not part or part.startswith(".") or ":" in part or len(part) > 128 for part in parts)
        or value.startswith("/")
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
    return value


@dataclass(frozen=True, slots=True)
class SkillFrontmatter:
    name: str
    description: str
    allowed_tools: tuple[str, ...]
    extra_metadata: dict[str, Any]


def parse_skill_frontmatter(markdown: str) -> SkillFrontmatter:
    match = re.match(r"\A---\s*\n(.*?)\n---\s*\n", markdown, re.DOTALL)
    if match is None:
        raise ValueError("SKILL.md 必须以 YAML frontmatter 开头")
    try:
        metadata = yaml.safe_load(match.group(1))
    except yaml.YAMLError as exc:
        raise ValueError("SKILL.md 元数据不是有效 YAML") from exc
    if not isinstance(metadata, dict):
        raise ValueError("SKILL.md 元数据必须是对象")
    name, description = metadata.get("name"), metadata.get("description")
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        raise ValueError("Skill 名称必须是小写字母、数字和连字符，最多 64 字符")
    if not isinstance(description, str) or not description.strip() or len(description) > 1024:
        raise ValueError("Skill 描述不能为空且最多 1024 字符")
    raw_allowed = metadata.get("allowed-tools")
    parsed_allowed: list[str] = []
    if raw_allowed is not None:
        if isinstance(raw_allowed, str):
            candidates = [part for part in re.split(r"[\s,]+", raw_allowed.strip()) if part]
        elif isinstance(raw_allowed, list) and all(isinstance(item, str) and item.strip() for item in raw_allowed):
            candidates = [item.strip() for item in raw_allowed]
        else:
            raise ValueError("SKILL.md allowed-tools 必须是字符串或非空字符串列表")
        for item in candidates:
            if item not in parsed_allowed:
                parsed_allowed.append(item)
    extra = {key: value for key, value in metadata.items() if key not in {"name", "description", "allowed-tools"}}
    return SkillFrontmatter(
        name=name,
        description=description.strip(),
        allowed_tools=tuple(parsed_allowed),
        extra_metadata=extra,
    )


def validate_package(files: dict[str, str]) -> tuple[str, str, list[dict], str]:
    if not files or len(files) > MAX_FILES or "SKILL.md" not in files:
        raise ValueError("Skill 必须包含 SKILL.md，且最多 32 个文件")
    normalized = {}
    total = 0
    for path, content in files.items():
        try:
            clean = package_path(path)
        except ValueError as exc:
            raise ValueError("Skill 文件路径不合法") from exc
        if clean != path:
            raise ValueError("Skill 文件路径不合法")
        if not isinstance(content, str) or "\x00" in content:
            raise ValueError("Skill 仅支持 UTF-8 文本文件")
        data = content.encode("utf-8")
        if len(data) > MAX_FILE_BYTES:
            raise ValueError("Skill 单文件超过 128 KiB")
        total += len(data)
        normalized[clean] = data
    if total > MAX_TOTAL_BYTES:
        raise ValueError("Skill 包超过 512 KiB")
    frontmatter = parse_skill_frontmatter(files["SKILL.md"])
    manifest = [
        {
            "path": path,
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        for path, data in sorted(normalized.items())
    ]
    digest = hashlib.sha256(json.dumps(files, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
    return frontmatter.name, frontmatter.description, manifest, digest


async def selected_skills(db: AsyncSession, skill_ids: list[int], owner_id: int, *, lock: bool = False) -> list[Skill]:
    if len(skill_ids) != len(set(skill_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="不能重复关联相同的 Skill")
    statement = select(Skill).where(Skill.id.in_(skill_ids))
    if lock:
        statement = statement.with_for_update()
    skills = (await db.scalars(statement)).all() if skill_ids else []
    if len(skills) != len(skill_ids) or any(
        item.is_deleted != 0 or not item.enabled or (item.owner_id != owner_id and item.visibility != Visibility.PUBLIC) for item in skills
    ):
        raise CustomException(status_code=404, custom_code=10002, detail="Skill 不存在或不可用")
    if len({item.name for item in skills}) != len(skills):
        raise CustomException(status_code=409, custom_code=10005, detail="关联的 Skill 名称冲突")
    return skills


async def agent_skill_rows(db: AsyncSession, agent_id: int) -> list[AgentSkill]:
    return (await db.scalars(select(AgentSkill).where(AgentSkill.agent_id == agent_id).order_by(AgentSkill.id))).all()
