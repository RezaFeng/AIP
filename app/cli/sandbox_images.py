# -*- coding: utf-8 -*-
# @Time    : 2026-11-30 10:35:09
# @Author  : yangyuexiong
# @File    : sandbox_images.py

"""供部署入口读取沙箱镜像引用；查询失败即返回非零，不执行删除。"""

import argparse
import asyncio
import json
import re

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import get_config
from app.core.enums.run import RunState
from app.core.enums.tool import ToolEnvironmentState, ToolKind
from app.db.session import AsyncSessionLocal, close_db
from app.models.run import AgentRun
from app.models.base import shanghai_now
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.models.tool import ToolExecutionLease
from app.services.tools.environments import docker_output


async def _resolve_image_id(tag: str, overrides: dict[str, str]) -> str:
    if tag in overrides:
        identifier = overrides[tag]
    else:
        metadata = json.loads(await docker_output("image", "inspect", tag))
        identifier = metadata[0]["Id"]
    if re.fullmatch(r"sha256:[a-f0-9]{64}", identifier) is None:
        raise ValueError("配置沙箱镜像 ID 无效")
    return identifier


async def image_references(sessions: async_sessionmaker, *, image_ids: dict[str, str] | None = None) -> dict:
    overrides = image_ids or {}
    current = await _resolve_image_id(get_config().SCRIPT_SANDBOX_IMAGE, overrides)
    images = {
        current: ["deployment-config"],
    }
    for profile in get_config().MCP_STDIO_PROFILES.values():
        identifier = await _resolve_image_id(profile["image"], overrides)
        images.setdefault(identifier, []).append("mcp-profile")
    unresolved = 0
    unresolved_details = []
    unbound_details = []
    async with sessions() as db:
        versions = (
            await db.scalars(
                select(UserToolVersion)
                .outerjoin(UserTool, UserTool.id == UserToolVersion.tool_id)
                .where(or_(UserTool.kind == ToolKind.SCRIPT, UserToolVersion.script_language.is_not(None)))
            )
        ).all()
        for version in versions:
            image = version.environment_image
            if image is None:
                # 执行层拒绝未绑定镜像的版本，不猜测原镜像，也不让它保护所有历史镜像。
                if version.verified or version.environment_state == ToolEnvironmentState.READY:
                    unbound_details.append(f"tool:{version.tool_id}:v{version.version}")
                continue
            if re.fullmatch(r"sha256:[a-f0-9]{64}", image) is None:
                raise ValueError("历史脚本镜像 ID 无效")
            images.setdefault(image, []).append(f"tool:{version.tool_id}:v{version.version}")
        missing = await db.scalar(
            select(RunTool.id)
            .outerjoin(UserToolVersion, (RunTool.tool_id == UserToolVersion.tool_id) & (RunTool.tool_version == UserToolVersion.version))
            .where(UserToolVersion.id.is_(None))
            .limit(1),
        )
        if missing is not None:
            unresolved += 1
            unresolved_details.append(f"run-tool:{missing}")
        busy_run = await db.scalar(
            select(AgentRun.id)
            .where(AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING, RunState.INTERRUPTED, RunState.CANCEL_REQUESTED)))
            .limit(1),
        )
        busy_lease = await db.scalar(select(ToolExecutionLease.id).where(ToolExecutionLease.expires_at > shanghai_now(naive=True)).limit(1))
        building = await db.scalar(select(UserToolVersion.id).where(UserToolVersion.environment_state == ToolEnvironmentState.BUILDING).limit(1))
    return {
        "version": 2,
        "unbound_details": unbound_details,
        "images": images,
        "unresolved": unresolved,
        "unresolved_details": unresolved_details,
        "busy": busy_run is not None or busy_lease is not None or building is not None,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--image-id", action="append", default=[])
    args = parser.parse_args()
    overrides: dict[str, str] = {}
    for entry in args.image_id:
        if "=" in entry:
            tag, digest = entry.split("=", 1)
            overrides[tag] = digest

    async def collect() -> dict:
        try:
            return await image_references(AsyncSessionLocal, image_ids=overrides)
        finally:
            await close_db()

    print(json.dumps(asyncio.run(collect()), ensure_ascii=False))


if __name__ == "__main__":
    main()
