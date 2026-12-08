# -*- coding: utf-8 -*-
# @Time    : 2026-11-14 17:48:57
# @Author  : yangyuexiong
# @File    : test_deploy_all.py

"""验证一键部署的命令顺序、选项透传、私密输出和失败即停行为。"""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from ypoint_cli import deploy as deploy_all


@pytest.fixture
def docker_probe(monkeypatch: pytest.MonkeyPatch) -> tuple[list[tuple[list[str], dict]], dict]:
    """替代 Docker 命令边界，记录真实编排参数并提供包含秘密的已解析配置。"""
    calls = []
    config = {
        "services": {
            "api": {
                "environment": {
                    "SCRIPT_SANDBOX_IMAGE": "custom-script-sandbox:9",
                    "SECRET_KEY": "must-never-print-this-secret",
                },
            },
            "web": {
                "environment": {
                    "YPOINT_HTTPS_ENABLED": "false",
                },
                "ports": [
                    {
                        "host_ip": "0.0.0.0",
                        "published": "19080",
                        "target": 8080,
                    },
                ],
            },
        },
    }

    def invoke(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        """保留实际 run 包装器，模拟其子进程返回以检查输出捕获参数。"""
        calls.append((list(command), kwargs))
        output = (
            json.dumps(config)
            if command[-3:] == ["config", "--format", "json"]
            else ("sha256:" + "a" * 64 if command[:3] == ["docker", "image", "inspect"] else "")
        )
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    def initialize(arguments, *, root):
        calls.append(([sys.executable, "in-process-init", *arguments], {"cwd": root}))

    def compose_command(environment, directory, *, sandbox, root):
        command = ["docker", "compose", "--env-file", str(directory / "compose.env"), "-f", str(root / "docker-compose.yml")]
        if environment == "production":
            command.extend(["-f", str(root / "docker-compose.production.yml")])
        if config["services"]["web"]["environment"]["YPOINT_HTTPS_ENABLED"] == "true":
            command.extend(["-f", str(root / "docker-compose.https.yml")])
        if sandbox:
            command.extend(["-f", str(root / "docker-compose.sandbox.yml")])
        return command

    monkeypatch.setattr(deploy_all.deployment, "main", initialize)
    monkeypatch.setattr(deploy_all.deployment, "compose_command", compose_command)
    monkeypatch.setattr(deploy_all.shutil, "which", lambda name: "/usr/bin/docker")
    monkeypatch.setattr(deploy_all.subprocess, "run", invoke)
    return calls, config


def test_one_click_orders_steps_and_hides_private_configuration(docker_probe, tmp_path: Path, capsys) -> None:
    """所有步骤使用同一环境和目录，配置不泄露，访问地址来自解析后的 Compose。"""
    calls, _ = docker_probe
    directory = tmp_path / "private directory"
    deploy_all.main(["--environment", "production", "--directory", str(directory), "--http", "--bind-ip", "0.0.0.0", "--http-port", "19080"])
    commands = [command for command, _ in calls]
    assert commands[0] == ["docker", "compose", "version", "--short"]
    assert commands[1][:2] == ["docker", "info"]
    assert commands[2][2:5] == ["init", "--environment", "production"]
    assert commands[2][-5:] == ["--http", "--bind-ip", "0.0.0.0", "--http-port", "19080"]
    assert commands[3][-3:] == ["config", "--format", "json"]
    assert calls[3][1]["capture_output"] is True
    assert commands[4][-1] == "build"
    assert commands[5][-6:] == ["up", "-d", "--no-build", "--wait", "--wait-timeout", "180"]
    assert commands[6][-1] == "ps"
    assert str(directory) in commands[2]
    assert all(str(directory / "compose.env") in command for command in commands[3:])
    assert all(options["cwd"] == deploy_all.ROOT for _, options in calls)
    output = capsys.readouterr().out
    assert "http://<服务器IP>:19080" in output
    assert "must-never-print-this-secret" not in output
    assert "app.cli.create_admin" in output
    assert not any("app.cli.create_admin" in command for command in commands)


@pytest.mark.parametrize("skip_build", [False, True])
def test_sandbox_uses_configured_image_and_https_arguments(docker_probe, tmp_path: Path, skip_build: bool, capsys) -> None:
    """按实际应用配置准备沙箱镜像，并将 HTTPS 与沙箱参数透传给同一部署。"""
    calls, config = docker_probe
    web = config["services"]["web"]
    web["environment"]["YPOINT_HTTPS_ENABLED"] = "true"
    web["ports"].append(
        {
            "host_ip": "192.168.1.10",
            "published": "19443",
            "target": 8443,
        },
    )
    certificate = tmp_path / "certificate directory" / "tls.crt"
    key = tmp_path / "certificate directory" / "tls.key"
    arguments = ["--https", "--tls-cert", str(certificate), "--tls-key", str(key), "--sandbox", "--wait-timeout", "300"]
    deploy_all.main([*arguments, *(["--skip-build"] if skip_build else [])])
    commands = [command for command, _ in calls]
    initialize = commands[2]
    assert "--https" in initialize and str(certificate) in initialize and str(key) in initialize
    compose = [command for command in commands if "--env-file" in command]
    assert compose and all(str(deploy_all.ROOT / "docker-compose.sandbox.yml") in command for command in compose)
    if skip_build:
        assert any(command[:4] == ["docker", "image", "inspect", "custom-script-sandbox:9"] for command in commands)
        assert not any(command[-1] == "build" or command[:2] == ["docker", "build"] for command in commands)
    else:
        sandbox = next(command for command in commands if command[:2] == ["docker", "build"])
        assert sandbox[sandbox.index("-t") + 1] == "custom-script-sandbox:9"
        assert sandbox[sandbox.index("-f") + 1] == str(deploy_all.ROOT / "Dockerfile.sandbox")
    assert any(command[-2:] == ["--wait-timeout", "300"] for command in commands)
    assert "https://192.168.1.10:19443" in capsys.readouterr().out


@pytest.mark.parametrize("failure", ["info", "build", "up"])
@pytest.mark.parametrize("prune", [False, True])
def test_failed_step_stops_without_cleanup(docker_probe, monkeypatch: pytest.MonkeyPatch, failure: str, prune: bool, capsys) -> None:
    """检查、构建或启动失败均返回原失败码，不继续后续步骤或自动删除数据。"""
    calls, _ = docker_probe
    invoke = deploy_all.subprocess.run

    def fail(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        """在指定命令边界模拟失败，保留前面成功命令的记录。"""
        result = invoke(command, **kwargs)
        if (failure == "info" and command[:2] == ["docker", "info"]) or command[-1] == failure or (failure == "up" and "up" in command):
            raise subprocess.CalledProcessError(7, command)
        return result

    monkeypatch.setattr(deploy_all.subprocess, "run", fail)
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--sandbox", "--prune-sandbox-images"] if prune else [])
    assert error.value.code == 7
    commands = [command for command, _ in calls]
    assert commands[-1][-1] != "ps"
    assert not any("down" in command or "rm" in command or "app.cli.create_admin" in command for command in commands)
    output = capsys.readouterr()
    assert "已保留配置、数据和容器" in output.err
    assert "部署完成" not in output.out


def test_prune_requires_sandbox_before_mutation(docker_probe, capsys) -> None:
    """未启用沙箱时拒绝清理参数，不执行初始化或 Docker 命令。"""
    calls, _ = docker_probe
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--prune-sandbox-images"])
    assert error.value.code == 2
    assert not calls
    assert "必须与 --sandbox 一起使用" in capsys.readouterr().err


def test_prune_failure_reports_deployed_services(docker_probe, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    """健康部署后的清理故障单独报告，保留退出码且不进入管理员创建。"""
    calls, _ = docker_probe
    monkeypatch.setattr(deploy_all.sys.stdin, "isatty", lambda: True)

    def fail(image, *, compose, root):
        """在清理阶段模拟 Docker 删除冲突。"""
        assert image == "custom-script-sandbox:9"
        assert calls[-1][0][-1] == "ps"
        raise subprocess.CalledProcessError(9, ["docker", "image", "rm", "old-tag"])

    monkeypatch.setattr(deploy_all, "prune_sandbox_images", fail)
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--sandbox", "--prune-sandbox-images", "--create-admin", "admin"])
    assert error.value.code == 9
    assert not any("app.cli.create_admin" in command for command, _ in calls)
    output = capsys.readouterr()
    assert "服务已部署，但历史沙箱镜像核对或清理失败" in output.err
    assert "部署中止" not in output.err


def test_admin_creation_runs_only_after_health_wait(docker_probe, monkeypatch: pytest.MonkeyPatch) -> None:
    """显式请求时才在服务就绪后进入密码交互，不接受命令行密码。"""
    calls, _ = docker_probe
    monkeypatch.setattr(deploy_all.sys.stdin, "isatty", lambda: True)
    deploy_all.main(["--create-admin", "admin"])
    commands = [command for command, _ in calls]
    assert commands[-2][-1] == "ps"
    assert commands[-1][-6:] == ["exec", "api", "python", "-m", "app.cli.create_admin", "admin"]
    assert calls[-1][1]["capture_output"] is False


def test_noninteractive_admin_request_fails_before_mutation(docker_probe, monkeypatch: pytest.MonkeyPatch) -> None:
    """非交互终端应在部署前拒绝管理员密码交互，不留下半完成的初始化。"""
    calls, _ = docker_probe
    monkeypatch.setattr(deploy_all.sys.stdin, "isatty", lambda: False)
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--create-admin", "admin"])
    assert error.value.code == 2
    assert not calls


@pytest.mark.parametrize("prune_option", [[], ["--prune-sandbox-images"], ["--no-prune-sandbox-images"]])
def test_sandbox_deployment_cleans_unused_images_by_default(docker_probe, monkeypatch: pytest.MonkeyPatch, prune_option: list[str]) -> None:
    """普通沙箱部署健康后自动清理无引用标签，可显式关闭或要求严格执行。"""
    calls, _ = docker_probe
    cleaned = []

    def cleanup(image, *, compose, root):
        """只在服务健康和状态查询成功后触发清理。"""
        assert calls[-1][0][-1] == "ps"
        cleaned.append(image)

    monkeypatch.setattr(deploy_all, "prune_sandbox_images", cleanup)
    deploy_all.main(["--sandbox", "--http", *prune_option])
    assert cleaned == ([] if prune_option == ["--no-prune-sandbox-images"] else ["custom-script-sandbox:9"])


@pytest.mark.parametrize("failure", [ValueError("仍有任务运行"), subprocess.CalledProcessError(9, ["docker", "image", "rm", "old-tag"])])
def test_automatic_cleanup_failure_keeps_deployment_successful(docker_probe, monkeypatch: pytest.MonkeyPatch, capsys, failure: Exception) -> None:
    """自动清理受阻或删除失败时提示原因，不把已经健康的部署报告为失败。"""

    def cleanup(image, *, compose, root):
        """模拟维护窗口未满足或 Docker 拒绝删除。"""
        raise failure

    monkeypatch.setattr(deploy_all, "prune_sandbox_images", cleanup)
    deploy_all.main(["--sandbox", "--http"])
    output = capsys.readouterr()
    assert "部署完成" in output.out
    assert "自动清理未完成" in output.err


def test_no_prune_requires_sandbox_before_mutation(docker_probe, capsys) -> None:
    """关闭自动清理同样要求沙箱部署，避免无效参数被静默忽略。"""
    calls, _ = docker_probe
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--no-prune-sandbox-images"])
    assert error.value.code == 2
    assert not calls


def _prepare_fake_repo(root: Path, *, with_dist: bool = True, with_node_modules: bool = True) -> None:
    files = {
        "Dockerfile": "FROM python:3.12-slim-bookworm\n",
        "pyproject.toml": "[project]\nname = 'y-point'\n",
        "uv.lock": "version = 1\n",
        "web/Dockerfile": "FROM nginx:1.28-alpine\n",
        "Dockerfile.sandbox": "FROM python:3.12-slim-bookworm\n",
        "Dockerfile.code-sandbox": "FROM python:3.12-slim-bookworm\n",
        "sandbox/requirements.txt": "requests==2.32.0\n",
        "sandbox/code_requirements.txt": "numpy==2.0.0\n",
        "sandbox/fonts/99-chinese-soe-fonts.conf": "<fontconfig/>\n",
        "sandbox/matplotlibrc": "backend: Agg\n",
        "sandbox/soe_fonts.py": "FONTS = []\n",
        "sandbox/code_interpreter_entrypoint.sh": "#!/bin/sh\n",
        "web/package.json": '{"name": "web"}\n',
        "web/package-lock.json": '{"lockfileVersion": 3}\n',
        "web/index.html": "<div id='root'></div>\n",
        "web/vite.config.ts": "export default {};\n",
        "web/tsconfig.json": "{}\n",
        "web/src/main.tsx": "console.log('ok');\n",
        "web/public/brand.png": "png",
    }
    for rel, content in files.items():
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    if with_node_modules:
        marker = root / "web/node_modules/.package-lock.json"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text("{}", encoding="utf-8")
    if with_dist:
        dist_index = root / "web/dist/index.html"
        dist_index.parent.mkdir(parents=True, exist_ok=True)
        dist_index.write_text("<div id='root'></div>", encoding="utf-8")
        newer = max(p.stat().st_mtime_ns for p in (root / "web").rglob("*") if p.is_file()) + 1_000_000_000
        import os

        os.utime(dist_index, ns=(newer, newer))
        if with_node_modules:
            os.utime(root / "web/node_modules/.package-lock.json", ns=(newer, newer))


def test_local_deploy_skips_unchanged_builds_and_restarts_running_services(docker_probe, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls, config = docker_probe
    config["services"]["api"]["image"] = "y-point-server:local"
    config["services"]["web"]["image"] = "y-point-web:local"
    _prepare_fake_repo(tmp_path)
    labels = {
        "y-point-server:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SERVER_LOCAL_INPUTS),
        "y-point-web:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.WEB_LOCAL_INPUTS),
        "custom-script-sandbox:9": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SCRIPT_SANDBOX_INPUTS),
        "y-point-code-sandbox:1": deploy_all.dependency_fingerprint(tmp_path, deploy_all.CODE_SANDBOX_INPUTS),
    }

    def invoke(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        calls.append((list(command), kwargs))
        if command[-3:] == ["config", "--format", "json"]:
            output = json.dumps(config)
        elif command[:3] == ["docker", "image", "inspect"] and any("Config.Labels" in part for part in command):
            output = labels.get(command[3], "")
        elif command[:3] == ["docker", "image", "inspect"]:
            output = "sha256:" + "a" * 64
        elif command[-5:] == ["ps", "-q", "--status", "running", "api", "worker"][-5:]:
            output = "abc123456789\ndef123456789\n"
        else:
            output = ""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    monkeypatch.setattr(deploy_all.subprocess, "run", invoke)
    deploy_all.main(["--sandbox", "--no-prune-sandbox-images"], root=tmp_path)
    commands = [command for command, _ in calls]
    assert not any(command[:2] == ["docker", "build"] for command in commands)
    assert not any(command[-1] == "build" for command in commands)
    assert not any(command[0] == "npm" for command in commands)
    restart_indices = [idx for idx, command in enumerate(commands) if command[-3:] == ["restart", "api", "worker"]]
    up_indices = [idx for idx, command in enumerate(commands) if "up" in command and "--wait" in command]
    assert len(restart_indices) == 1
    assert len(up_indices) == 2
    assert up_indices[0] < restart_indices[0] < up_indices[1]


def test_local_deploy_rebuilds_only_server_when_uv_lock_changes(docker_probe, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls, config = docker_probe
    config["services"]["api"]["image"] = "y-point-server:local"
    config["services"]["web"]["image"] = "y-point-web:local"
    _prepare_fake_repo(tmp_path)
    server_hash = deploy_all.dependency_fingerprint(tmp_path, deploy_all.SERVER_LOCAL_INPUTS)
    web_hash = deploy_all.dependency_fingerprint(tmp_path, deploy_all.WEB_LOCAL_INPUTS)
    labels = {
        "y-point-server:local": "stale-hash",
        "y-point-web:local": web_hash,
        "custom-script-sandbox:9": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SCRIPT_SANDBOX_INPUTS),
        "y-point-code-sandbox:1": deploy_all.dependency_fingerprint(tmp_path, deploy_all.CODE_SANDBOX_INPUTS),
    }

    def invoke(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        calls.append((list(command), kwargs))
        if command[-3:] == ["config", "--format", "json"]:
            output = json.dumps(config)
        elif command[:3] == ["docker", "image", "inspect"] and any("Config.Labels" in part for part in command):
            output = labels.get(command[3], "")
        elif command[:3] == ["docker", "image", "inspect"]:
            output = "sha256:" + "a" * 64
        else:
            output = ""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    monkeypatch.setattr(deploy_all.subprocess, "run", invoke)
    deploy_all.main(["--sandbox", "--no-prune-sandbox-images"], root=tmp_path)
    commands = [command for command, _ in calls]
    assert not any(command[:2] == ["docker", "build"] for command in commands)
    assert not any(command[0] == "npm" for command in commands)
    build_calls = [(command, kwargs) for command, kwargs in calls if command[-1] == "build"]
    assert len(build_calls) == 1
    assert build_calls[0][1]["env"]["YPOINT_SERVER_DEPS_HASH"] == server_hash
    assert build_calls[0][1]["env"]["YPOINT_WEB_DEPS_HASH"] == web_hash
    assert not any(command[-3:] == ["restart", "api", "worker"] for command in commands)


def test_local_deploy_builds_missing_web_dist_on_host_unless_skip_build(docker_probe, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls, config = docker_probe
    config["services"]["api"]["image"] = "y-point-server:local"
    config["services"]["web"]["image"] = "y-point-web:local"
    _prepare_fake_repo(tmp_path, with_dist=False, with_node_modules=False)
    labels = {
        "y-point-server:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SERVER_LOCAL_INPUTS),
        "y-point-web:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.WEB_LOCAL_INPUTS),
    }

    def invoke(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        calls.append((list(command), kwargs))
        if command[-3:] == ["config", "--format", "json"]:
            output = json.dumps(config)
        elif command[:3] == ["docker", "image", "inspect"] and any("Config.Labels" in part for part in command):
            output = labels.get(command[3], "")
        elif command[:3] == ["docker", "image", "inspect"]:
            output = "sha256:" + "a" * 64
        else:
            output = ""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    monkeypatch.setattr(deploy_all.subprocess, "run", invoke)
    deploy_all.main([], root=tmp_path)
    commands = [command for command, _ in calls]
    assert ["npm", "--prefix", str(tmp_path / "web"), "ci", "--no-audit", "--no-fund"] in commands
    assert ["npm", "--prefix", str(tmp_path / "web"), "run", "build"] in commands
    assert not any("--env-file" in command and command[-1] == "build" for command in commands)

    calls.clear()
    deploy_all.main(["--skip-build"], root=tmp_path)
    assert not any(command[0] == "npm" for command, _ in calls)


def test_force_build_rebuilds_matching_images_and_rejects_skip_build_conflict(docker_probe, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls, config = docker_probe
    with pytest.raises(SystemExit) as error:
        deploy_all.main(["--skip-build", "--force-build"], root=tmp_path)
    assert error.value.code == 2
    assert not calls

    config["services"]["api"]["image"] = "y-point-server:local"
    config["services"]["web"]["image"] = "y-point-web:local"
    _prepare_fake_repo(tmp_path)
    labels = {
        "y-point-server:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SERVER_LOCAL_INPUTS),
        "y-point-web:local": deploy_all.dependency_fingerprint(tmp_path, deploy_all.WEB_LOCAL_INPUTS),
        "custom-script-sandbox:9": deploy_all.dependency_fingerprint(tmp_path, deploy_all.SCRIPT_SANDBOX_INPUTS),
        "y-point-code-sandbox:1": deploy_all.dependency_fingerprint(tmp_path, deploy_all.CODE_SANDBOX_INPUTS),
    }

    def invoke(command: list[str], **kwargs) -> subprocess.CompletedProcess:
        calls.append((list(command), kwargs))
        if command[-3:] == ["config", "--format", "json"]:
            output = json.dumps(config)
        elif command[:3] == ["docker", "image", "inspect"] and any("Config.Labels" in part for part in command):
            output = labels.get(command[3], "")
        elif command[:3] == ["docker", "image", "inspect"]:
            output = "sha256:" + "a" * 64
        else:
            output = ""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr="")

    monkeypatch.setattr(deploy_all.subprocess, "run", invoke)
    deploy_all.main(["--sandbox", "--no-prune-sandbox-images", "--force-build"], root=tmp_path)
    commands = [command for command, _ in calls]
    docker_builds = [command for command in commands if command[:2] == ["docker", "build"]]
    assert len(docker_builds) == 2
    assert ["npm", "--prefix", str(tmp_path / "web"), "run", "build"] in commands
    assert any("--env-file" in command and command[-1] == "build" for command in commands)
