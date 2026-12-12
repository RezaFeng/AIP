# -*- coding: utf-8 -*-
"""容器内统一运维入口（python -m app.ops create-admin）。"""

from __future__ import annotations

import argparse
import asyncio
from getpass import getpass

from sqlalchemy import func, select

from app.core.enums.common import UserRole
from app.db.session import AsyncSessionLocal, close_db
from app.models.auth import Admin
from app.services.auth.identity import audit, ensure_unique_identity, set_user_password


async def create_first_admin(username: str, mail: str | None, password: str) -> None:
    """仅在没有有效管理员时创建首位管理员。"""
    async with AsyncSessionLocal() as db:
        if await db.scalar(
            select(func.count())
            .select_from(Admin)
            .where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0)
        ):
            raise SystemExit("已有有效管理员；请通过管理员 API 创建后续账户")
        await ensure_unique_identity(db, username=username, mail=mail)
        admin = Admin(username=username, mail=mail, role=UserRole.ADMIN, status=1, is_deleted=0)
        set_user_password(admin, password)
        db.add(admin)
        await db.flush()
        audit(db, "user.bootstrap_admin", actor_id=admin.id, target_id=admin.id)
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
