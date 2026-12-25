# 沙箱与工作区

[文档总览](README.md) · [部署手册](deployment-guide.md) · [文件存储](artifacts.md)

让 Agent 跑 Python 和 Shell 命令时，如果直接把宿主机的 `docker.sock` 挂进业务容器，权限风险太大；但如果把工作区绑死在某一台 Worker 的磁盘上，下次任务换到另一台机器恢复时文件就全丢了。Loom 把计算后端和文件存储彻底分开：业务容器不碰 `docker.sock`，空闲工作区打包存入 S3，任意节点都能随时拉起恢复。

## 控制面与两种计算后端

```mermaid
flowchart TD
    W["独立 Worker (无 docker.sock, 无 docker-cli)"] --> B{"选择沙箱后端 (auto)"}
    B -->|"容器部署"| OS["OpenSandbox 控制面 (:8090)"]
    OS --> NET["隔离桥接网络 loom-sandbox (禁容器间直连)"]
    NET --> POOL["无持久卷预热容器池"]
    B -->|"Linux 本机无 Docker"| BW["bubblewrap (user / pid / ipc / net 隔离)"]
    W <-->|"空闲休眠与恢复 (tar.gz)"| S3["纯 S3 对象存储"]
```

- **默认自动选择**：配置 `SANDBOX_BACKEND=auto` 时优先连 OpenSandbox，连不上或本地开发时回退到 Linux `bubblewrap`。
- **网络隔离**：Docker Compose 启用 `sandbox` profile（在 `.env` 中设 `COMPOSE_PROFILES=sandbox` 或传 `--profile sandbox`）时会创建独立的 `loom-sandbox` 网络（`enable_icc=false`），沙箱之间以及沙箱到内部后端服务都不能直连。需要完全断网时设置 `SANDBOX_NETWORK_DENY_DEFAULT=True`。
- **无状态 Python**：每次 `execute_python` 都起独立进程，不残留上一次的全局变量；跨调用要留东西统一写进 `/workspace/`。

## 挂载目录与资源档位

```mermaid
flowchart LR
    SK["/skills/<name>/ (只读技能，不占配额)"] --> BOX["隔离沙箱实例"]
    IN["/input/ (附件与共享文件，默认上限 50 MiB)"] --> BOX
    WS["/workspace/ (可写目录，1 GiB / 5,000 文件)"] --> BOX
    BOX --> TIER{"输入 >= 5 MiB?"}
    TIER -->|"否"| STD["standard: 2C / 2 GiB"]
    TIER -->|"是"| HVY["heavy: 4C / 4 GiB"]
    STD --> PUB["present_files 或 /workspace/output/ 自动发布"]
    HVY --> PUB
    PUB --> OUT["子任务隔离路径: output/subagents/<id>/"]
```

- **策略变严就重建**：计算实例带有构建身份和资源规格记录。如果复用时发现租户配额或网络策略已经收紧，系统不会带着旧的高配实例继续跑，而是销毁后按新限制重建。
- **路径与模式约束**：所有虚拟路径都会拦截 `..` 穿越和符号链接逃逸。工作区支持 `readonly`（禁止写入）、`isolated`（隔离子代理默认）和 `shared`（同会话显式共享，协作空间禁止子代理使用 `shared`）。
- **无冲突文件交付**：隔离子代理产出的交付物会放到父工作区下的独立目录 `output/subagents/<child_run_id[:8]>/`，并同时登记为正式文件。

## 源码与配置速查

- 核心模块：[app/services/sandbox/](../app/services/sandbox/)（`compute.py`、`mounts.py`、`storage.py`、`workspace.py`、`lifecycle.py`、`backends/opensandbox.py`、`backends/bwrap.py`）
- 镜像与辅助脚本：[docker/Dockerfile.code-sandbox](../docker/Dockerfile.code-sandbox)、[sandbox/loom_fs.py](../sandbox/loom_fs.py)
- 主要表：`loom_sandbox_lease`
- 常用配置：`SANDBOX_BACKEND`（`auto`）、`CODE_SANDBOX_IMAGE`（`loom-code-sandbox:1`）、`CODE_SANDBOX_TIMEOUT_SECONDS`（`300`，上限 `1800`）、`SANDBOX_IDLE_TTL_SECONDS`（`1200`）、`CODE_SANDBOX_MAX_ACTIVE_CONTAINERS`（`8`）
