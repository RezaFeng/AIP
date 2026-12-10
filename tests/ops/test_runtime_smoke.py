# -*- coding: utf-8 -*-
"""验证基础健康检查、中间件日志、初始迁移与独立代理 TLS/SSE 传递。"""

import asyncio
import httpx
import os
import pytest
import shutil
import sqlite3
import ssl
import subprocess
import sys
import time
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from loguru import logger
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request as UrlRequest, urlopen
from uuid import uuid4
from sqlalchemy.ext.asyncio import create_async_engine
import app.db.session as db_session_module
from app.core import config
from app.core.middleware import RequestLoggingMiddleware
from app.main import app
from app.models.base import Base
from tests.support.paths import REPO_ROOT


# ── test_m0 ──

PROJECT_ROOT = REPO_ROOT


def test_health(tmp_path: Path, monkeypatch) -> None:
    """验证基础健康检查接口可访问。"""
    isolated_engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'health.db'}")

    async def _prepare() -> None:
        async with isolated_engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    asyncio.run(_prepare())
    monkeypatch.setattr(db_session_module, "engine", isolated_engine)
    with TestClient(app) as client:
        response = client.get("/api/v1/health")
    assert response.status_code == 200
    assert response.json() == {
        "code": 200,
        "message": "操作成功",
        "data": {
            "status": "ok",
        },
    }


def test_initial_migration(tmp_path: Path) -> None:
    """验证迁移后的表字段与模型一致且不包含外键约束。"""
    database = tmp_path / "platform.db"
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
        },
    )
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], cwd=PROJECT_ROOT, env=env, check=True, capture_output=True, text=True)
    subprocess.run([sys.executable, "-m", "alembic", "check"], cwd=PROJECT_ROOT, env=env, check=True, capture_output=True, text=True)
    with sqlite3.connect(database) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"alembic_version", *Base.metadata.tables} <= tables
        for table in Base.metadata.sorted_tables:
            columns = {row[1] for row in connection.execute(f'PRAGMA table_info("{table.name}")')}
            assert {column.name for column in table.columns} == columns
            assert connection.execute(f'PRAGMA foreign_key_list("{table.name}")').fetchall() == []
            assert table.comment and all(column.comment for column in table.columns)


def test_development_local_secret_overrides_example(tmp_path: Path, monkeypatch) -> None:
    """验证未跟踪的开发配置可覆盖仓库内的占位密钥。"""
    (tmp_path / ".env.development").write_text("SECRET_KEY=your-secret-key\n", encoding="utf-8")
    (tmp_path / ".env.development.local").write_text("SECRET_KEY=local-testing-secret-with-more-than-32-bytes\n", encoding="utf-8")
    monkeypatch.setattr(config, "BASE_DIR", tmp_path)
    monkeypatch.delenv("ENV_FILE", raising=False)
    files = config.resolve_env_files("development")
    settings = config.BaseConfig(_env_file=[str(path) for path in files])
    assert settings.SECRET_KEY == "local-testing-secret-with-more-than-32-bytes"


@pytest.mark.parametrize("debug", [False, True])
def test_chat_request_logging_keeps_correlation_without_body(debug: bool) -> None:
    """对话请求在调试和部署日志中都保留关联标识，且可被处理器完整读取。"""
    test_app = FastAPI()
    test_app.add_middleware(RequestLoggingMiddleware, log_body=debug, log_headers=debug)
    marker = "synthetic-chat-log-marker-8a142e"

    @test_app.post("/{path:path}")
    async def receive(request: Request) -> dict:
        """确认中间件没有消费处理器需要读取的正文。"""
        assert (await request.json())["message"] == marker
        return {"run_id": request.state.request_id}

    async def exercise():
        """用同一个探针验证 Agent 与工作区统一分发的请求关联日志。"""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=test_app), base_url="http://test") as client:
            for index, path in enumerate((
                "/api/v1/agents/1/ag-ui",
                "/api/v1/orchestration/threads/test/dispatch",
            )):
                request_id = f"chat-log-test-{index}"
                response = await client.post(path, headers={"x-request-id": request_id}, json={"message": marker})
                assert response.headers["x-request-id"] == response.json()["run_id"] == request_id

    logs = []
    sink = logger.add(logs.append, format="{message}")
    try:
        asyncio.run(exercise())
    finally:
        logger.remove(sink)
    assert all(f"rid=chat-log-test-{index}" in "".join(logs) for index in range(2))
    assert marker not in "".join(logs)


# ── test_deployment_proxy ──

@pytest.mark.skipif(os.getenv("YPOINT_TEST_DEPLOYMENT_PROXY") != "1", reason="需显式启用并先构建本机部署 Web 镜像")
@pytest.mark.parametrize("https", [False, True])
def test_real_nginx_streams_sse_and_overwrites_untrusted_request_id(tmp_path: Path, https: bool) -> None:
    """HTTP 无证书与 HTTPS 均及时转发事件及 Cookie，并覆盖外来请求 ID。"""
    tls = tmp_path.resolve()
    if https:
        if shutil.which("openssl") is None:
            pytest.skip("HTTPS 验证需要 OpenSSL")
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                str(tls / "tls.key"),
                "-out",
                str(tls / "tls.crt"),
            ],
            check=True,
            capture_output=True,
            timeout=15,
        )
    suffix = uuid4().hex[:12]
    network = f"yp-deploy-proxy-{suffix}"
    upstream = f"yp-deploy-upstream-{suffix}"
    web = f"yp-deploy-web-{suffix}"

    def docker(*arguments: str) -> str:
        """仅操作本用例随机命名的 Docker 资源，不访问业务部署的数据或容器。"""
        return subprocess.check_output(["docker", *arguments], text=True, stderr=subprocess.STDOUT, timeout=45)

    source = """
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
class Handler(BaseHTTPRequestHandler):
    '提供延迟发送的两个 SSE 事件。'
    def do_GET(self):
        '返回公开探针事件与实际收到的代理头。'
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('X-Probe-Request-ID', self.headers.get('X-Request-ID', 'missing'))
        self.send_header('X-Probe-Cookie', str(self.headers.get('Cookie') == 'deployment_probe=ok'))
        self.end_headers()
        self.wfile.write(b'data: first\\n\\n')
        self.wfile.flush()
        time.sleep(1.25)
        self.wfile.write(b'data: second\\n\\n')
        self.wfile.flush()
HTTPServer(('0.0.0.0', 8000), Handler).serve_forever()
"""
    try:
        docker("network", "create", network)
        docker(
            "run",
            "-d",
            "--pull=never",
            "--rm",
            "--name",
            upstream,
            "--network",
            network,
            "--network-alias",
            "api",
            "--log-driver=local",
            "python:3.12-slim-bookworm",
            "python",
            "-u",
            "-c",
            source,
        )
        # Nginx 的健康入口不依赖上游；先确认探针服务监听，消除测试启动竞态。
        docker(
            "exec",
            upstream,
            "python",
            "-c",
            """
import socket, time
until = time.monotonic() + 15
while True:
    try:
        with socket.create_connection(('127.0.0.1', 8000), timeout=1):
            break
    except OSError:
        if time.monotonic() >= until:
            raise
        time.sleep(0.1)
""",
        )
        docker(
            "run",
            "-d",
            "--pull=never",
            "--rm",
            "--name",
            web,
            "--network",
            network,
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,nosuid,nodev,size=128m,mode=1777",
            "--env",
            f"YPOINT_HTTPS_ENABLED={str(https).lower()}",
            *(["--mount", f"type=bind,src={tls},dst=/run/tls,readonly"] if https else []),
            "--publish",
            f"127.0.0.1::{8443 if https else 8080}",
            "--log-driver=local",
            "y-point-web:local",
        )
        port = docker("port", web, f"{8443 if https else 8080}/tcp").strip().rsplit(":", 1)[1]
        context = ssl.create_default_context(cafile=str(tls / "tls.crt")) if https else None
        base_url = f"{'https' if https else 'http'}://127.0.0.1:{port}"
        deadline = time.monotonic() + 20
        while True:
            try:
                with urlopen(f"{base_url}/healthz", context=context, timeout=2) as response:
                    assert response.status == 200
                break
            except (URLError, OSError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)
        with urlopen(f"{base_url}/agents/1/sessions", context=context, timeout=5) as response:
            assert response.status == 200
            assert b'<div id="root">' in response.read()
        request = UrlRequest(
            f"{base_url}/api/v1/runs/proxy-probe/stream",
            headers={
                "X-Request-ID": "untrusted-client-id",
                "Cookie": "deployment_probe=ok",
            },
        )
        with urlopen(request, context=context, timeout=5) as response:
            assert response.headers["Content-Type"].startswith("text/event-stream")
            identifier = response.headers["X-Request-ID"]
            assert identifier != "untrusted-client-id"
            assert response.headers["X-Probe-Request-ID"] == identifier
            assert response.headers["X-Probe-Cookie"] == "True"
            assert response.readline() == b"data: first\n"
            first_at = time.monotonic()
            assert response.readline() == b"\n"
            assert response.readline() == b"data: second\n"
            assert time.monotonic() - first_at >= 0.9
    except Exception:
        # 仅输出隔离探针的日志，便于定位上游启动或代理配置故障。
        for container in (web, upstream):
            result = subprocess.run(["docker", "logs", "--tail", "20", container], capture_output=True, text=True, timeout=10)
            print(result.stdout, result.stderr)
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", web, upstream], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20, check=False)
        subprocess.run(["docker", "network", "rm", network], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20, check=False)
