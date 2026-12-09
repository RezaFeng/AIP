# -*- coding: utf-8 -*-
"""MCP 领域测试共用的内存数据库、运行夹具与本地 Streamable HTTP FastMCP 服务。"""

import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import socket

from mcp.server.fastmcp import FastMCP
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import uvicorn

from app.models.auth import Admin
from app.models.base import Base
from app.services.runs.lifecycle import claim_run, create_run


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@asynccontextmanager
async def empty_db(path: Path):
    """创建不含预置用户的隔离 SQLite 业务库。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


@asynccontextmanager
async def database(path: Path):
    """创建含两名预置用户的隔离 SQLite 业务库。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add_all([Admin(id=index, username=f"sessions-{index}", password="unused", status=1, is_deleted=0) for index in (1, 2)])
    try:
        yield sessions
    finally:
        await engine.dispose()


async def running(sessions, owner: int = 1):
    async with sessions.begin() as db:
        run = await create_run(db, owner, input_text="检查浏览器状态")
        return await claim_run(db, run.id, lease_seconds=60)


@asynccontextmanager
async def serve_fastmcp(server: FastMCP, *, method_log: list[str] | None = None):
    """在本地随机端口启动真实 Streamable HTTP FastMCP 服务，可选记录 JSON-RPC method。"""
    port = free_port()
    asgi_app = server.streamable_http_app()

    async def observe(scope, receive, send):
        if method_log is not None and scope["type"] == "http" and scope["method"] == "POST":
            chunks: list[bytes] = []

            async def wrapped_receive():
                message = await receive()
                if message["type"] == "http.request":
                    chunks.append(message.get("body", b""))
                    if not message.get("more_body", False):
                        try:
                            parsed = json.loads(b"".join(chunks).decode("utf-8"))
                            if isinstance(parsed, dict) and isinstance(parsed.get("method"), str):
                                method_log.append(parsed["method"])
                        except Exception:
                            pass
                return message

            return await asgi_app(scope, wrapped_receive, send)
        return await asgi_app(scope, receive, send)

    http_server = uvicorn.Server(uvicorn.Config(observe, host="127.0.0.1", port=port, log_level="error"))
    task = asyncio.create_task(http_server.serve())
    try:
        while not http_server.started:
            if task.done():
                await task
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        http_server.should_exit = True
        await task
