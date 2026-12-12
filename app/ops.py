# -*- coding: utf-8 -*-
"""容器内统一运维入口（python -m app.ops create-admin）。"""

from __future__ import annotations

import argparse
import asyncio
from getpass import getpass

from pydantic import ValidationError

from app.core.custom_exception import CustomException
from app.db.session import AsyncSessionLocal, close_db
from app.schemas.auth import SetupAdminIn
from app.services.agents.service import ensure_system_default_agent
from app.services.auth.identity import bootstrap_first_admin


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


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m app.ops", description="Y-Point 容器内统一运维入口")
    subparsers = parser.add_subparsers(dest="command", required=True)

    admin_p = subparsers.add_parser("create-admin", help="初始化首位管理员")
    admin_p.add_argument("username")
    admin_p.add_argument("--mail")

    args = parser.parse_args(argv)
    if args.command == "create-admin":
        _cmd_create_admin(args, parser)


if __name__ == "__main__":
    main()
