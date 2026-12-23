# -*- coding: utf-8 -*-
"""Alembic 单一基线迁移与双租户快照校验共享夹具。"""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import subprocess
import sys

from tests.support.paths import REPO_ROOT


def sqlite_alembic_env(db_path: Path) -> dict[str, str]:
    """构造隔离 SQLite 的 Alembic 子进程参数环境（经 `-x db_url=...` 传递）。"""
    return {
        **os.environ,
        "_ALEMBIC_DB_URL": f"sqlite+aiosqlite:///{db_path}",
    }


def run_alembic_raw(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    """执行统一 Alembic 子进程入口并返回完整执行结果（供正向与负向漂移检测共用）。"""
    proc_env = dict(env)
    db_url = proc_env.pop("_ALEMBIC_DB_URL", None)
    cmd = [sys.executable, "-m", "alembic"]
    if db_url:
        cmd.extend(["-x", f"db_url={db_url}"])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=proc_env,
        capture_output=True,
        text=True,
        check=False,
    )


def run_alembic_cmd(env: dict[str, str], *args: str) -> None:
    """执行统一 Alembic 子进程命令并严格要求退出码为 0。"""
    res = run_alembic_raw(env, *args)
    assert res.returncode == 0, f"alembic {' '.join(args)} failed (rc={res.returncode}):\n{res.stdout}\n{res.stderr}"


def sqlite_backup_file(src: Path, dst: Path) -> None:
    """使用 sqlite3 原生在线 backup API 备份/恢复完整 SQLite 数据库文件。"""
    with sqlite3.connect(src) as src_conn, sqlite3.connect(dst) as dst_conn:
        src_conn.backup(dst_conn)
