# 沙箱与工作区架构

[文档总览](README.md) · [总体架构](architecture.md) · [部署手册](deployment-guide.md) · [文件存储与附件](artifacts.md)

沙箱域（[app/services/sandbox/](../app/services/sandbox/)）采用**控制面/数据面分离**与**算存彻底解耦**设计，在隔离执行环境中运行 Python 与 Shell 命令，并通过流式 S3 工作区快照支撑跨 Worker 恢复。镜像定义见 [docker/Dockerfile.code-sandbox](../docker/Dockerfile.code-sandbox)，容器内安全文件助手见 [sandbox/yp_fs.py](../sandbox/yp_fs.py)。

## 控制面与双计算后端拓扑

```mermaid
flowchart TD
    WRK["独立 Worker (无 docker.sock, 无 docker-cli)"] --> CB["ComputeBackend 抽象 (compute.py)"]
    CB -->|"SANDBOX_BACKEND=opensandbox / auto"| OS["OpenSandboxBackend (backends/opensandbox.py)"]
    CB -->|"SANDBOX_BACKEND=bwrap / auto"| BW["LocalBwrapBackend (backends/bwrap.py)"]
    OS --> CTL["OpenSandbox 控制面 (:8090)"]
    CTL --> NET["隔离桥接网络 y-point-sandbox (enable_icc=false)"]
    NET --> POOL["无持久卷预热容器池 (y-point-code-sandbox:1)"]
    BW --> NS["Linux bubblewrap (user / pid / ipc / net 命名空间)"]
    WRK <-->|"流式 tar.gz 快照"| S3["纯 S3 对象存储 (sandbox_snapshots/)"]
    POOL -.->|"stdin/stdout 文件助手 yp_fs.py"| WRK
```

- **后端自动选择**：[app/services/sandbox/lifecycle.py](../app/services/sandbox/lifecycle.py) 支持 `opensandbox`（容器部署推荐）、`bwrap`（Linux 本地无 Docker 隔离）与 `auto`（优先 OpenSandbox，其次本地 `bwrap`）。业务容器 `api` 与 `worker` 全程不挂载宿主机 `docker.sock`、不安装 `docker-cli`。
- **网络隔离边界**：Compose `--profile sandbox` 创建自定义桥接网络 `y-point-sandbox`（`enable_icc=false`），隔离沙箱间横向直连与对内部 `backend` 服务的访问；启用 `SANDBOX_NETWORK_DENY_DEFAULT=True` 时可进一步切断默认出网。
- **预热池与无状态 Python**：每次 `execute_python` 以独立无状态进程执行，不跨调用泄漏全局变量；会话级连续性统一通过 `/workspace/` 文件持久化与 S3 休眠快照实现。

## 虚拟挂载层级与算力档位

```mermaid
flowchart LR
    SK["/skills/<name>/ (operator 只读, 不占配额)"] --> INST["沙箱实例 (MountPlan)"]
    IN["/input/ (附件 + 项目/群共享文件, 默认上限 50 MiB)"] --> INST
    WS["/workspace/ (可写工作区, 1 GiB / 5000 文件)"] --> INST
    INST --> TIER{"输入体量 >= 5 MiB?"}
    TIER -->|"否"| STD["standard: 2.0C / 2048 MiB"]
    TIER -->|"是"| HVY["heavy: 4.0C / 4096 MiB"]
    STD --> PROM["present_files 或 /workspace/output/ 自动发布"]
    HVY --> PROM
    PROM --> SUB["隔离子代理命名空间: output/subagents/<id[:8]>/"]
    SUB --> ART["正式交付物 (ArtifactState.READY)"]
```

- **安全构建身份与策略收窄重建**：[app/services/sandbox/mounts.py](../app/services/sandbox/mounts.py) 定义 `ProvisioningIdentity` 与 `MountPlan`。算力上限按 `平台上限 ∩ 租户配额 ∩ 主体/委托能力 ∩ narrow_code_sandbox_settings` 逐层收窄；当复用实例的资源规格或网络策略高于当前收窄契约时，强制销毁重建而非带病复用。
- **路径与配额守卫**：[app/services/sandbox/storage.py](../app/services/sandbox/storage.py) 与 [app/services/sandbox/workspace.py](../app/services/sandbox/workspace.py) 对虚拟路径严格执行越权与穿越拦截（`parse_sandbox_virtual_path`、`validate_sandbox_relpath`）；`WorkspaceBackend` 区分 `readonly`（禁止写入与命令修改）、`isolated`（隔离子代理默认模式）与 `shared`（仅同会话授权共享，协作空间禁用子代理 `shared`），并约束 `/workspace/` 容量上限（`1 GiB`）与文件数上限（`5,000`）。
- **并发与租约回收**：`CodeSandboxSettings` 默认控制 `max_active_containers=8`、`max_concurrent_creates=2`、`idle_ttl_seconds=1200` 与 `provisioning_stale_seconds=120`，超时或孤儿实例由生命周期回收机制释放并导出最终快照至 S3。
- **无冲突文件交付**：隔离子代理产出的正式交付物统一归档至父工作区无冲突路径 `output/subagents/<child_run_id[:8]>/` 并同步登记不可变 `Artifact`，支持父运行与前端直接读取或再次加工。
