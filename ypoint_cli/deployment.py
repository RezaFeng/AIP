# -*- coding: utf-8 -*-
# @Time    : 2026-11-13 15:17:57
# @Author  : yangyuexiong
# @File    : deployment.py

"""生成隔离部署的私有配置，并统一传入 Compose 环境文件与覆盖配置。"""

import argparse
import base64
from ipaddress import IPv4Address
import json
import os
import secrets
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def private_file(path: Path, content: str, uid: int, gid: int) -> None:
    """以最小文件权限创建私有配置，root 初始化时将其交给运行用户。"""
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(content)
    if os.getuid() == 0:
        os.chown(path, uid, gid)


def read_private_values(path: Path) -> dict[str, str]:
    """读取部署脚本生成的环境文件，支持引号和行尾注释，不执行变量或命令。"""
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = " ".join(shlex.split(value, comments=True))
    return values


def update_private_values(path: Path, updates: dict[str, str]) -> None:
    """原子更新指定配置项，保留其他配置、文件所属用户和私有权限。"""
    original = path.read_text(encoding="utf-8")
    remaining = dict(updates)
    lines = []
    for line in original.splitlines():
        key = line.partition("=")[0].strip()
        if key in updates:
            lines.append(f"{key}={updates[key]}")
            remaining.pop(key, None)
        else:
            lines.append(line)
    lines.extend(f"{key}={value}" for key, value in remaining.items())
    content = "\n".join(lines) + "\n"
    if content == original:
        return
    metadata = path.stat()
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), 0o600)
            if os.getuid() == 0:
                os.fchown(stream.fileno(), metadata.st_uid, metadata.st_gid)
            stream.write(content)
            stream.flush()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def redis_configuration(directory: Path, previous: dict[str, str], application: dict[str, str]) -> tuple[Path, str]:
    """复用 Redis 凭据；已托管的凭据丢失时拒绝自动轮换。"""
    path = Path(previous.get("YPOINT_REDIS_ENV", str(directory / "redis.env")))
    if not previous and path.exists():
        raise SystemExit("部署配置不完整：仅存在 Redis 私有配置，请恢复完整配置或使用新的独立目录")
    if "YPOINT_REDIS_ENV" in previous and not path.is_file():
        raise SystemExit("Redis 私有配置缺失：请恢复 redis.env，不能自动轮换现有 Redis 密码")
    if path.exists():
        password = read_private_values(path).get("REDISCLI_AUTH", "")
        if not password:
            raise SystemExit("Redis 私有配置缺少 REDISCLI_AUTH，请恢复完整凭据")
    else:
        password = application.get("REDIS_PWD", "") if application.get("REDIS_HOST") == "redis" else ""
        password = password or secrets.token_urlsafe(36)
    if any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for char in password):
        raise SystemExit("托管 Redis 密码仅支持字母、数字、下划线和短横线，请恢复初始化生成的密码")
    if application.get("REDIS_HOST") == "redis" and application.get("REDIS_PWD") != password:
        raise SystemExit("application.env 与 redis.env 的 Redis 密码不一致，请恢复同一套配置")
    return path, password


def _toml_str(value: str, *, field_name: str) -> str:
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise SystemExit(f"{field_name} 不允许包含换行或控制字符")
    return json.dumps(value, ensure_ascii=False)


def _render_opensandbox_toml(api_key: str, *, oci_runtime: str = "") -> str:
    lines = [
        "[server]",
        'host = "0.0.0.0"',
        "port = 8090",
        f"api_key = {_toml_str(api_key, field_name='SANDBOX_SERVICE_API_KEY')}",
        "max_sandbox_timeout_seconds = 86400",
        "",
        "[log]",
        'level = "INFO"',
        "",
        "[runtime]",
        'type = "docker"',
        'execd_image = "opensandbox/execd:release-1.3.0"',
        "",
        "[docker]",
        'network_mode = "bridge"',
        'host_ip = "host.docker.internal"',
        "port_range_min = 40000",
        "port_range_max = 45000",
        "no_new_privileges = true",
        "pids_limit = 256",
        "",
        "[ingress]",
        'mode = "direct"',
        "",
        "[egress]",
        'image = "opensandbox/egress:release-1.3.0"',
        'mode = "dns"',
        "",
    ]
    clean_oci = oci_runtime.strip()
    if clean_oci:
        runtime_type = "gvisor" if "runsc" in clean_oci else "kata"
        lines.extend(
            [
                "[secure_runtime]",
                f"type = {_toml_str(runtime_type, field_name='SANDBOX_OCI_RUNTIME')}",
                f"docker_runtime = {_toml_str(clean_oci, field_name='SANDBOX_OCI_RUNTIME')}",
                "",
            ]
        )
    return "\n".join(lines)


def _write_opensandbox_config(path: Path, api_key: str, uid: int, gid: int, *, oci_runtime: str = "") -> None:
    content = _render_opensandbox_toml(api_key, oci_runtime=oci_runtime)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=".opensandbox.", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), 0o600)
            if os.getuid() == 0:
                os.fchown(stream.fileno(), uid, gid)
            stream.write(content)
            stream.flush()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def initialize(args: argparse.Namespace, directory: Path, *, root: Path = ROOT) -> None:
    """生成后端部署私有配置并保留已有业务凭据。"""
    if any(char in str(directory) for char in ("\n", "\r", '"', "'", "$")):
        raise SystemExit("部署目录不能包含换行、引号或 $ 字符")
    data = directory / "data"
    files = [directory / name for name in ("compose.env", "application.env", "database.env")]
    existing = [path.exists() for path in files]
    if any(existing) and not all(existing):
        raise SystemExit("部署配置不完整：请从备份恢复同一套配置，不能自动生成新数据库密码或加密密钥")
    previous = read_private_values(files[0]) if all(existing) else {}
    if previous and previous.get("COMPOSE_PROJECT_NAME") != f"y-point-{args.environment}":
        raise SystemExit("配置目录属于其他部署环境，请使用独立目录或匹配的 --environment")
    http_port = args.http_port if args.http_port is not None else int(previous.get("YPOINT_HTTP_PORT", "18080"))
    if not 1 <= http_port <= 65535:
        raise SystemExit("API 端口需在 1-65535 内")
    application = read_private_values(files[1]) if all(existing) else {}
    redis_path, redis_password = redis_configuration(directory, previous, application)
    uid = args.uid if args.uid is not None else int(previous.get("YPOINT_UID", os.getuid() or 10001))
    gid = args.gid if args.gid is not None else int(previous.get("YPOINT_GID", os.getgid() if os.getuid() else 10001))
    for path in (directory, data, data / "runtime", data / "artifacts", data / "tool-sandbox"):
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        if os.getuid() == 0:
            os.chown(path, uid, gid)
    if not redis_path.exists():
        private_file(redis_path, f"REDISCLI_AUTH={redis_password}\n", uid, gid)
    opensandbox_config_path = directory / "opensandbox.toml"
    sandbox_api_key = application.get("SANDBOX_SERVICE_API_KEY") or secrets.token_urlsafe(36)
    sandbox_oci_runtime = application.get("SANDBOX_OCI_RUNTIME", "")
    if all(existing):
        compose_updates = {
            "YPOINT_REDIS_ENV": f"'{redis_path}'",
            "YPOINT_OPENSANDBOX_CONFIG": f"'{opensandbox_config_path}'",
        }
        app_updates: dict[str, str] = {}
        if "YPOINT_REDIS_ENV" not in previous and application.get("REDIS_HOST", "redis") == "redis":
            app_updates.update(
                {
                    "REDIS_ENABLED": "True",
                    "REDIS_HOST": "redis",
                    "REDIS_PORT": "6379",
                    "REDIS_PWD": redis_password,
                    "REDIS_DB": application.get("REDIS_DB", "0"),
                }
            )
        if not application.get("SANDBOX_SERVICE_API_KEY"):
            app_updates["SANDBOX_SERVICE_API_KEY"] = sandbox_api_key
        if not application.get("SANDBOX_BACKEND"):
            app_updates["SANDBOX_BACKEND"] = "opensandbox"
        if not application.get("SANDBOX_SERVICE_URL"):
            app_updates["SANDBOX_SERVICE_URL"] = "http://sandbox:8090"
        if not application.get("CODE_SANDBOX_IMAGE"):
            app_updates["CODE_SANDBOX_IMAGE"] = "y-point-code-sandbox:1"
        if not application.get("SCRIPT_SANDBOX_IMAGE"):
            app_updates["SCRIPT_SANDBOX_IMAGE"] = "y-point-script-sandbox:1"
        for key, value in (("YPOINT_BIND_IP", args.bind_ip), ("YPOINT_HTTP_PORT", args.http_port)):
            if value is not None:
                compose_updates[key] = f"'{value}'"
        update_private_values(files[0], compose_updates)
        if app_updates:
            update_private_values(files[1], app_updates)
        _write_opensandbox_config(opensandbox_config_path, sandbox_api_key, uid, gid, oci_runtime=sandbox_oci_runtime)
        print("保留现有数据库密码、JWT 密钥和供应商加密密钥；补齐 Redis 与 OpenSandbox 部署配置。")
    else:
        password = secrets.token_urlsafe(36)
        values = {
            "ENV": "staging" if args.environment == "staging" else "production",
            "SECRET_KEY": secrets.token_urlsafe(48),
            "CREDENTIAL_ENCRYPTION_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
            "DB_PASSWORD": password,
            "REDIS_PASSWORD": redis_password,
            "SANDBOX_SERVICE_API_KEY": sandbox_api_key,
            "DATA_DIR": str(data),
        }
        template = (root / "deploy/config/application.env.example").read_text(encoding="utf-8")
        for key, value in values.items():
            template = template.replace("{{" + key + "}}", value)
        socket = Path(args.docker_socket)
        compose = {
            "COMPOSE_PROJECT_NAME": f"y-point-{args.environment}",
            "YPOINT_ENV": values["ENV"],
            "YPOINT_UID": str(uid),
            "YPOINT_GID": str(gid),
            "YPOINT_APP_ENV": str(directory / "application.env"),
            "YPOINT_DB_ENV": str(directory / "database.env"),
            "YPOINT_REDIS_ENV": str(redis_path),
            "YPOINT_OPENSANDBOX_CONFIG": str(opensandbox_config_path),
            "YPOINT_DATA_DIR": str(data),
            "YPOINT_BIND_IP": str(args.bind_ip or "127.0.0.1"),
            "YPOINT_HTTP_PORT": str(http_port),
            "YPOINT_SERVER_IMAGE": f"y-point-server:{args.environment}",
            "YPOINT_REDIS_IMAGE": "redis:7.4-alpine",
            "YPOINT_DOCKER_SOCKET": str(socket),
            "YPOINT_DOCKER_GID": str(args.docker_gid if args.docker_gid is not None else (socket.stat().st_gid if socket.exists() else 0)),
            "YPOINT_LOG_MAX_SIZE": "20m",
            "YPOINT_LOG_MAX_FILES": "5",
        }
        private_file(directory / "application.env", template, uid, gid)
        private_file(directory / "database.env", f"POSTGRES_USER=y_point\nPOSTGRES_DB=y_point\nPOSTGRES_PASSWORD={password}\n", uid, gid)
        private_file(directory / "compose.env", "".join(f"{key}='{value}'\n" for key, value in compose.items()), uid, gid)
        _write_opensandbox_config(opensandbox_config_path, sandbox_api_key, uid, gid, oci_runtime=sandbox_oci_runtime)
    print(f"部署配置：{directory / 'compose.env'}")
    print(f"私有数据：{data}")
    print(f"API 监听：{args.bind_ip or previous.get('YPOINT_BIND_IP', '127.0.0.1')}:{http_port}")


def compose_command(environment: str, directory: Path, *, sandbox: bool = False, root: Path = ROOT) -> list[str]:
    """按已保存配置构造 Compose 命令，不执行子进程或输出配置内容。"""
    config = directory / "compose.env"
    if not config.is_file():
        raise ValueError("请先执行 yp init 生成本环境的私有部署配置")
    command = ["docker", "compose", "--env-file", str(config), "-f", str(root / "docker-compose.yml")]
    if environment == "local":
        command.extend(["-f", str(root / "docker-compose.local.yml")])
    if environment == "production":
        command.extend(["-f", str(root / "docker-compose.production.yml")])
    if sandbox:
        command.extend(["-f", str(root / "docker-compose.sandbox.yml")])
    return command


def main(argv: list[str] | None = None, *, root: Path = ROOT) -> None:
    """选择部署环境并执行初始化或原样透传 Compose 子命令。"""
    arguments = list(sys.argv[1:] if argv is None else argv)
    command = arguments.pop(0) if arguments else ""
    if command not in {"init", "compose"}:
        raise ValueError("请选择 init 或 compose 子命令")
    parser = argparse.ArgumentParser(prog=f"yp {command}", description=__doc__)
    parser.set_defaults(command=command)
    parser.add_argument(
        "--environment", choices=("local", "staging", "production"), default="local", help="local / staging / production；默认 local，各环境配置独立"
    )
    parser.add_argument("--directory", type=Path, help="私有部署目录，默认 .deployment/<environment>")
    parser.add_argument("--sandbox", action="store_true", help="显式启用独立 OpenSandbox 沙箱服务")
    if command == "init":
        parser.add_argument("--uid", type=int, help="init：私有文件和数据目录的容器用户 UID；默认当前用户")
        parser.add_argument("--gid", type=int, help="init：私有文件和数据目录的容器用户 GID；默认当前用户组")
        parser.add_argument("--docker-socket", default="/var/run/docker.sock", help="init：宿主 Docker socket，默认 /var/run/docker.sock")
        parser.add_argument("--docker-gid", type=int, help="init：访问 Docker socket 所需的组 ID；默认从 socket 推断")
        parser.add_argument("--bind-ip", type=IPv4Address, help="init 时设置宿主 IPv4 监听地址，新配置默认 127.0.0.1")
        parser.add_argument("--http-port", type=int, help="init 时设置 API HTTP 端口，新配置默认 18080")
    args, forwarded = parser.parse_known_args(arguments)
    directory = (args.directory or root / ".deployment" / args.environment).expanduser().resolve()
    if args.command == "init":
        if forwarded:
            parser.error("init 不接受额外参数")
        initialize(args, directory, root=root)
        return
    own_arguments = arguments[: arguments.index("--")] if "--" in arguments else arguments
    init_options = {
        "--uid",
        "--gid",
        "--docker-socket",
        "--docker-gid",
        "--bind-ip",
        "--http-port",
    }
    if any(value.split("=", 1)[0] in init_options for value in own_arguments):
        parser.error("用户及监听选项仅用于 init；compose 自动读取已保存的配置")
    config = directory / "compose.env"
    if not config.is_file():
        parser.error("请先执行 init 生成本环境的私有部署配置")
    command_args = compose_command(args.environment, directory, sandbox=args.sandbox, root=root)
    if forwarded[:1] == ["--"]:
        forwarded = forwarded[1:]
    if not forwarded:
        forwarded = ["ps"]
    raise SystemExit(subprocess.call([*command_args, *forwarded], cwd=root))


if __name__ == "__main__":
    main()
