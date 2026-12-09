# 统一命令行与项目配置

[文档总览](README.md) · [项目首页](../README.md) · [部署手册](deployment-guide.md)

CLI 入口、子命令与完整参数以源码 [ypoint_cli/main.py](../ypoint_cli/main.py)、[ypoint_cli/deploy.py](../ypoint_cli/deploy.py)、[ypoint_cli/deployment.py](../ypoint_cli/deployment.py) 及实时帮助输出为唯一真相源，项目元数据与 Ruff 配置见 [pyproject.toml](../pyproject.toml)。

## 安装与入口

三种等价调用方式共用同一实现：

- **仅需 Python 标准库（纯 Docker 宿主机）**：`python3 -m ypoint_cli <subcommand>`
- **uv 开发环境**：`uv run yp <subcommand>`
- **已激活项目虚拟环境（`uv sync --locked` 后）**：`yp <subcommand>`

## 查看命令帮助

所有子命令参数与默认值直接通过 `--help` 查询，本文不再复述参数表：

```bash
python3 -m ypoint_cli --help
python3 -m ypoint_cli dev --help
python3 -m ypoint_cli deploy --help
python3 -m ypoint_cli init --help
python3 -m ypoint_cli compose --help
python3 -m ypoint_cli sandbox-images --help
python3 -m ypoint_cli verify-deployment --help
```

## 初始化、Compose 与验证参数

- `yp init` 仅在指定部署目录（默认 `.deployment/<environment>`）生成私有配置与独立密钥，不会将 `--sandbox` 持久化为后续命令默认值；后续部署与运维命令仍需显式传入 `--sandbox` 以启用独立 OpenSandbox `sandbox` 服务容器（业务容器 `api`/`worker` 不挂载 `docker.sock`，详见 [独立沙箱架构规范](sandbox-architecture-spec-261209.md)）。
- `yp compose` 使用 `--` 分隔符向 Docker Compose 透传原生子命令；`down -v` 会删除数据卷，操作前须核对目标环境。
- `yp verify-deployment` 会请求运行中的目标部署服务，属于主动探活与烟雾校验，不要在未隔离的生产业务库随意附加 `--restart`。

## 沙箱镜像引用预览与清理

`yp sandbox-images` 默认只读预览可回收的历史受管沙箱镜像标签，确认后追加 `--apply` 执行删除。正在被历史 Tool 版本固定引用的内容标签（`y-point-script-sandbox-pinned:<sha256>`）以及存在未结束任务时会自动保留；实现见 [app/cli/sandbox_images.py](../app/cli/sandbox_images.py) 与 [ypoint_cli/deploy.py](../ypoint_cli/deploy.py)。
