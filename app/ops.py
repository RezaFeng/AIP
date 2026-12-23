# -*- coding: utf-8 -*-
"""容器内统一运维入口（python -m app.ops create-admin | sync-platform-skills）。"""

from __future__ import annotations

import argparse
import asyncio
from getpass import getpass
from pathlib import Path

from pydantic import ValidationError

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.registry import is_plugin_registries_frozen
from app.core.tenant import tenant_scope
from app.db.session import AsyncSessionLocal, close_db
from app.schemas.auth import SetupAdminIn
from app.services.agents.service import bind_skill_to_system_default_agents, ensure_system_default_agent
from app.services.auth.identity import bootstrap_first_admin, resolve_platform_admin_actor
from app.services.skills.package import pack_skill_dir_zip
from app.services.skills.registry import register_skill_governance_plugins, sync_platform_skill_package

DEFAULT_PLATFORM_SKILLS_DIR = Path(__file__).resolve().parent.parent / "sandbox" / "skills"


async def create_first_admin(username: str, mail: str | None, password: str) -> None:
    """仅在没有有效管理员时创建首位管理员（复用认证领域服务单一真相源）。"""
    try:
        payload = SetupAdminIn(username=username, mail=mail, password=password)
    except ValidationError as exc:
        raise SystemExit(f"管理员参数校验失败：{exc.errors()[0].get('msg', str(exc))}") from None
    async with AsyncSessionLocal() as db:
        try:
            admin = await bootstrap_first_admin(db, payload)
        except CustomException as exc:
            raise SystemExit(exc.detail) from None
        await ensure_system_default_agent(db, fallback_owner_id=admin.id)
        await db.commit()
        print(f"管理员已创建：{admin.id} ({admin.username})")


async def sync_platform_skills(skills_dir: Path | None = None, *, bind_default_agent: bool = True) -> list[tuple[int, str, str, int]]:
    """幂等同步 sandbox/skills/ 下的内置技能为平台级已发布 Skill，并按需绑定到个人默认主控智能体。"""
    if not is_plugin_registries_frozen():
        register_skill_governance_plugins()
    root = (skills_dir or DEFAULT_PLATFORM_SKILLS_DIR).resolve()
    if not root.is_dir():
        raise SystemExit(f"平台技能目录不存在：{root}")
    skill_dirs = sorted(p for p in root.iterdir() if p.is_dir() and (p / "SKILL.md").is_file())
    if not skill_dirs:
        raise SystemExit(f"未在目录中发现包含 SKILL.md 的技能子目录：{root}")
    results: list[tuple[int, str, str, int]] = []
    artifact_settings = get_config().to_artifact_settings()
    async with AsyncSessionLocal() as db:
        try:
            actor = await resolve_platform_admin_actor(db, session_id="ops-sync-platform-skills")
        except CustomException as exc:
            raise SystemExit(exc.detail) from None
        with tenant_scope(actor.tenant_id):
            for sub in skill_dirs:
                raw_zip = pack_skill_dir_zip(sub)
                skill_id, name, state = await sync_platform_skill_package(db, raw_zip=raw_zip, actor=actor, artifact_settings=artifact_settings)
                bound = await bind_skill_to_system_default_agents(db, skill_id) if bind_default_agent else 0
                if bound:
                    await db.commit()
                results.append((skill_id, name, state, bound))
                print(f"平台技能已同步：{name} (#{skill_id}, {state}, 新增默认主控绑定 {bound})")
    return results


def _cmd_create_admin(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    username = args.username.strip().lower()
    mail = args.mail.strip().lower() if args.mail else None
    if (
        not 3 <= len(username) <= 64
        or not username[0].isascii()
        or not username[0].isalpha()
        or not all(char.isascii() and (char.isalnum() or char == "_") for char in username)
    ):
        parser.error("用户名需以字母开头，使用 3-64 位英文字母、数字或下划线")
    password = getpass("密码：")
    confirmation = getpass("确认密码：")
    if password != confirmation:
        parser.error("两次密码不一致")

    async def _run() -> None:
        try:
            await create_first_admin(username, mail, password)
        finally:
            await close_db()

    asyncio.run(_run())


def _cmd_sync_platform_skills(args: argparse.Namespace) -> None:
    async def _run() -> None:
        try:
            await sync_platform_skills(skills_dir=args.skills_dir, bind_default_agent=not args.no_bind_default_agent)
        finally:
            await close_db()

    asyncio.run(_run())


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m app.ops", description="Loom 容器内统一运维入口")
    subparsers = parser.add_subparsers(dest="command", required=True)

    admin_p = subparsers.add_parser("create-admin", help="初始化首位管理员")
    admin_p.add_argument("username")
    admin_p.add_argument("--mail")

    sync_p = subparsers.add_parser("sync-platform-skills", help="幂等同步平台内置技能并绑定默认主控智能体")
    sync_p.add_argument("--skills-dir", type=Path, default=None, help="自定义技能源码目录（默认 sandbox/skills）")
    sync_p.add_argument("--no-bind-default-agent", action="store_true", help="仅同步发布平台技能，不自动绑定到默认主控智能体")

    args = parser.parse_args(argv)
    if args.command == "create-admin":
        _cmd_create_admin(args, parser)
    elif args.command == "sync-platform-skills":
        _cmd_sync_platform_skills(args)


if __name__ == "__main__":
    main()
