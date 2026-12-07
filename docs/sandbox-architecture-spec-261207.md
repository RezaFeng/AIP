# Y-Point 独立沙箱服务与会话级有状态沙箱架构规范

本文档定义 Y-Point 基于上游 OpenSandbox（Apache-2.0）与 `LocalBwrapProvider` 双模驱动的统一沙箱架构契约、会话级租约与休眠状态机以及源码模块索引。具体实现以源码为准，本文档仅保留唯一设计契约与指针。

## 1. 安全边界与控制面/数据面分离

- **业务容器零 `docker.sock`**：`api` 与 `worker` 不再挂载 `/var/run/docker.sock`，不要求宿主机与业务容器路径一致，彻底消除业务进程逃逸获取宿主机 root 权限的攻击面（配置见 `docker-compose.sandbox.yml` 与 `ypoint_cli/deployment.py`）。
- **独立沙箱控制面**：由独立的 `sandbox` 服务容器运行 `opensandbox/server:release-1.3.0`（生产集群可平滑切换至 Kubernetes `agent-sandbox`），仅该服务持有容器运行时权限；`worker` 通过 `OPEN-SANDBOX-API-KEY` 与 `X-EXECD-ACCESS-TOKEN` 经 HTTP/SSE 访问控制面与沙箱内 `execd` 数据面。
- **双模隔离驱动**：
  - **主力模式（`OpenSandboxProvider`）**：`app/services/tools/opensandbox_driver.py`，基于 `opensandbox` 与 `opensandbox-code-interpreter` SDK，支持标准容器 `runc`、用户态内核 `gVisor (runsc)`（无 `/dev/kvm` 普通虚拟机可用）与默认拒绝外网的 `[egress]` 网络策略，并内置预热池（`SandboxPoolAsync`）。
  - **信创保底模式（`LocalBwrapProvider`）**：`app/services/tools/bwrap_driver.py`，面向无 Docker 守护进程或 64K 页 ARM64 / LoongArch64 客户虚拟机，通过 `bubblewrap (bwrap)` 命名空间隔离运行相同契约的 Python 内核、Bash 与工作区文件操作。

## 2. 会话级沙箱生命周期与真休眠快照状态机

普通无状态用户脚本工具（`UserTool`）继续按单次执行即焚；Agent 单人会话与多 Agent 协作主对话采用**会话级有状态沙箱**，持久化租约元数据存储于 `yp_sandbox_lease`（`app/models/tool.py` `SandboxLease`，迁移 `migrations/versions/101_sandbox_session_leases.py`）：

```mermaid
stateDiagram-v2
    [*] --> Active: 首次调用从预热池领用/创建沙箱
    Active --> Active: 跨轮追问与中断恢复复用同一沙箱并续期 TTL
    Active --> Hibernated: 空闲超时 -> 打包 /workspace 存入对象存储 -> kill 释放全部内存
    Hibernated --> Active: 用户续聊 -> 预热池领用新沙箱 -> 自动解压恢复 /workspace
    Active --> Destroyed: 会话删除/工作区清理 -> 销毁沙箱并清理快照
    Hibernated --> Destroyed: 会话删除/工作区清理 -> 删除休眠快照 Blob
    Destroyed --> [*]
```

- 作用域键：`u{owner_id}:session:{session_id}` 或 `u{owner_id}:workspace:{workspace_thread_id}`；无会话的独立一次性运行在 `close_run` 时立即销毁。
- 空闲休眠阈值由 `SANDBOX_IDLE_TTL_SECONDS`（默认 `1200` 秒）控制，由 Worker 后台清扫循环 `hibernate_expired_sandboxes`（`app/services/tools/sandbox_sessions.py`、`app/cli/run_worker.py`）触发，通过 `private_blob_store`（Local / S3）持久化 `/workspace` 的安全 `.tar.gz` 快照并彻底销毁计算容器释放物理内存。

## 3. 统一执行与文件工具面

所有沙箱能力经单一 `SandboxSessionManager`（`app/services/tools/sandbox_sessions.py`）和 `SandboxProvider` 契约（`app/services/tools/sandbox_provider.py`）对外提供：

| 工具 / 通路 | 职责 | 源码指针 |
| --- | --- | --- |
| `execute_python` | 在会话沙箱常驻 Jupyter IPython 内核中执行 Python（跨轮保留变量与导入），`/output/` 持久保留并按 `(size, mtime_ns, sha256)` 增量差量采集，支持 `publish_files`（含 `/output/<文件名>`） | `app/services/tools/code_execution.py` |
| `execute_bash` | 在同一会话沙箱的 `/workspace` 中执行受控无外网 Bash 命令链，与 `execute_python` 共享 `/output/` 持久化增量采集与 `publish_files` | `app/services/tools/bash_execution.py` |
| `write/edit/read/list_workspace_file` | 经沙箱 `execd` 文件接口读写与局部精确编辑 `/workspace` 中间文件，彻底摆脱 Worker 本地宿主机路径依赖 | `app/services/sessions/workspace_fs.py` |
| `run_script` | 用户自定义脚本与 Skill 包内脚本经 `SandboxProvider.run_ephemeral_command` 隔离运行 | `app/services/tools/script_sandbox.py` |
| 镜像构建与部署 | `Dockerfile.code-sandbox` 预装公文字体、办公库、Python Jupyter 内核（`--name python`）与 CLI 工具；`ypoint_cli/deploy.py` 统一构建与编排 | `Dockerfile.code-sandbox`, `sandbox/code_interpreter_entrypoint.sh`, `docker-compose.sandbox.yml` |
