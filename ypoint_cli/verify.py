# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:39:17
# @Author  : yangyuexiong
# @File    : verify.py

"""验证已启动的隔离 Docker 后端部署，不创建账号、不提交模型任务、不修改业务数据。"""

import argparse
import json
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


def main(argv: list[str] | None = None, *, root: Path = ROOT) -> None:
    """核对 API、worker、持久化挂载和可选的真实 Docker 沙箱。"""
    parser = argparse.ArgumentParser(prog="yp verify-deployment", description=__doc__)
    parser.add_argument("--environment", choices=("local", "staging", "production"), default="local", help="要检查的部署环境，默认 local")
    parser.add_argument("--directory", type=Path, help="私有部署目录，默认 .deployment/<environment>")
    parser.add_argument("--sandbox", action="store_true", help="使用 OpenSandbox 沙箱覆盖配置，并检查 API/Worker 的隔离脚本执行能力")
    parser.add_argument("--restart", action="store_true", help="重新创建 API 并验证服务恢复；仅在无活跃任务的隔离部署执行")
    args = parser.parse_args(argv)
    directory = (args.directory or root / ".deployment" / args.environment).expanduser().resolve()
    from ypoint_cli.deployment import compose_command, read_private_values

    values = read_private_values(directory / "compose.env")
    base_url = f"http://localhost:{values['YPOINT_HTTP_PORT']}"
    command = compose_command(args.environment, directory, sandbox=args.sandbox, root=root)

    def compose(*arguments: str) -> str:
        """执行选定部署的只读检查及显式请求的重建操作，避免输出私有配置。"""
        result = subprocess.run([*command, *arguments], check=False, capture_output=True, text=True, timeout=180, cwd=root)
        if result.returncode:
            raise RuntimeError(f"Compose {arguments[0]} 失败：{result.stderr[-2000:]}")
        return result.stdout

    def check(path: str, status: int = 200) -> tuple[bytes, object]:
        """核对后端 HTTP 响应状态与头信息。"""
        try:
            response = urlopen(Request(base_url + path), timeout=10)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, f"HTTP {response.status}: {path}"
            return response.read(), response.headers

    body, _ = check("/")
    assert json.loads(body)["status"] == "ok"
    body, headers = check("/health/live")
    assert json.loads(body)["status"] == "ok"
    request_id = headers["X-Request-ID"]
    assert request_id
    body, _ = check("/health/ready")
    assert json.loads(body)["worker_available"] is True
    check("/api/v2/not-a-real-route", 404)
    print("后端 HTTP API、健康探针、worker 和错误路由通过。")
    for service in ("api", "worker", "db", "redis"):
        identifier = compose("ps", "-q", service).strip()
        result = subprocess.run(
            ["docker", "inspect", "--format", "{{json .HostConfig.LogConfig}}", identifier],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        )
        logging = json.loads(result.stdout)
        assert logging["Type"] == "local"
        assert logging["Config"]["max-size"] == values["YPOINT_LOG_MAX_SIZE"]
        assert logging["Config"]["max-file"] == values["YPOINT_LOG_MAX_FILES"]
    assert compose("exec", "-T", "redis", "redis-cli", "--raw", "ping").strip() == "PONG"
    redis_probe = """
import asyncio
from app.core.config import get_config
from redis.asyncio import Redis
async def check_redis():
    config = get_config()
    if config.REDIS_ENABLED:
        client = Redis.from_url(config.redis_url, socket_connect_timeout=3, socket_timeout=3)
        try:
            assert await client.ping()
        finally:
            await client.aclose()
asyncio.run(check_redis())
"""
    compose("exec", "-T", "api", "python", "-c", redis_probe)
    print("Redis 带认证探针、应用连接与日志轮转通过。")
    compose("exec", "-T", "api", "alembic", "check")
    compose("exec", "-T", "worker", "python", "/app/deploy/healthcheck.py", "worker")
    compose("exec", "-T", "worker", "python", "-c", "from pathlib import Path; assert not Path('/app/.logs/worker.log').exists()")
    logs = compose("logs", "--no-color", "--since", "5m", "api")
    assert request_id in logs
    runtime = """
import subprocess
font = subprocess.check_output(['fc-match', 'sans:lang=zh-cn'], text=True)
assert 'Noto' in font
"""
    compose("exec", "-T", "worker", "python", "-c", runtime)
    print("迁移结构、专属心跳、日志轮转与请求 ID 追踪通过。")
    if args.sandbox:
        script = """
import asyncio, dataclasses, json
from app.core.config import get_config
from app.services.sandbox.script_runner import run_script
from app.services.sandbox.sessions import resolve_default_sandbox_backend
async def exercise():
    raw = get_config().to_app_settings()
    settings = dataclasses.replace(raw, code_sandbox=dataclasses.replace(raw.code_sandbox, warm_pool_max_idle=0))
    backend = resolve_default_sandbox_backend(settings)
    try:
        source = 'import json,sys; value=json.load(sys.stdin); print(json.dumps({"answer":value["value"]+1}))'
        result = await run_script('python', source, {'value': 41}, 10, settings=settings.script_sandbox, sandbox_backend=backend)
        assert json.loads(result) == {'answer': 42}
        inst = await backend.create_session_sandbox(scope_key='verify-probe', ttl_seconds=120)
        try:
            await inst.write_file('probe.txt', b'verify-ok')
            assert await inst.read_file('probe.txt') == b'verify-ok'
            py = await inst.exec_python("from pathlib import Path; print(Path('probe.txt').read_text())", timeout_seconds=15)
            assert py.exit_code == 0 and 'verify-ok' in py.stdout
        finally:
            await inst.destroy()
    finally:
        await backend.aclose()
asyncio.run(exercise())
"""
        for service in ("api", "worker"):
            compose("exec", "-T", service, "python", "-c", script)
        print("API 与 worker 的真实隔离沙箱脚本执行验证通过。")
    if args.restart:
        marker = directory / "data/runtime/.deployment-probe"
        marker.write_text("persistent", encoding="utf-8")
        compose("up", "-d", "--no-deps", "--force-recreate", "api")
        deadline = time.monotonic() + 90
        while True:
            try:
                body, _ = check("/health/live")
                assert json.loads(body)["status"] == "ok"
                break
            except (AssertionError, URLError, OSError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(2)
        compose("exec", "-T", "api", "python", "-c", f"from pathlib import Path; assert Path({str(marker)!r}).read_text() == 'persistent'")
        marker.unlink()
        print("API 容器重新创建后服务恢复和持久化文件访问通过。")
    print("部署检查通过；本检查不证明真实模型、业务审查质量、完整 SSE 会话或目标环境容量。")


if __name__ == "__main__":
    main()
