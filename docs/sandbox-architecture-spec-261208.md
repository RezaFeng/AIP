# Y-Point 独立沙箱服务与会话级有状态沙箱架构规范

本文档定义 Y-Point 基于上游 OpenSandbox（Apache-2.0）与 `LocalBwrapBackend` 双模驱动的统一沙箱架构契约、会话级租约与休眠状态机以及源码模块索引。具体实现以源码为准，本文档仅保留唯一设计契约与指针。

## 1. 安全边界与控制面/数据面分离

- **业务容器零 `docker.sock` 与零 `docker-cli`**：`api` 与 `worker` 不再挂载 `/var/run/docker.sock`，`Dockerfile` 不安装 `docker-cli`，全面退役本地 Docker 子进程沙箱与宿主机 `pip` 构建器（`app/services/tools/sandbox/script_runner.py` 采用预构建受控镜像白名单策略，配置见 `docker-compose.sandbox.yml` 与 `ypoint_cli/deployment.py`）。
- **独立沙箱控制面**：由独立的 `sandbox` 服务容器运行上游 `opensandbox/server`（生产集群可平滑切换至 Kubernetes `agent-sandbox`），仅该服务持有容器运行时权限；`api` 与 `worker` 通过 `OPEN-SANDBOX-API-KEY` 与 `X-EXECD-ACCESS-TOKEN` 经 HTTP/SSE 访问控制面与沙箱内 Go `execd` 数据面。
- **双模隔离驱动**：
  - **主力模式（`OpenSandboxBackend`）**：`app/services/tools/sandbox/opensandbox.py`，基于 `opensandbox` 与 `opensandbox-code-interpreter` SDK：
    - 文件列举、目录创建、信息查询与批量读写直连原生 Go `execd` HTTP `Filesystem` API；`/workspace` 文本检索经单一标准库内核 `app/services/tools/sandbox/grep_kernel.py` 在容器本地单次执行。
    - `REDIS_ENABLED=True` 时预热池启用 `AsyncRedisPoolStateStore` 支持多 Worker 共享，严格区分 HTTP `404`（租约失效需重建）与临时 `5xx`/超时异常。
  - **信创保底模式（`LocalBwrapBackend`）**：`app/services/tools/sandbox/bwrap.py`，面向无 Docker 守护进程或 64K 页 ARM64 / LoongArch64 客户虚拟机，通过 `bubblewrap (bwrap)` 命名空间隔离运行相同契约的 Python 内核、Bash 与工作区文件及检索操作。

## 2. 会话级沙箱生命周期与真休眠快照状态机

普通无状态用户脚本工具（`UserTool`）经 `SandboxBackend.run_ephemeral_command` 按单次执行即焚；Agent 单人会话与多 Agent 协作主对话采用**会话级有状态沙箱**，持久化租约元数据存储于 `yp_sandbox_lease`（`app/models/tool.py` `SandboxLease`，迁移 `migrations/versions/101_sandbox_session_leases.py`）：

```mermaid
stateDiagram-v2
    [*] --> Active: 首次调用从预热池领用/创建沙箱
    Active --> Active: 运行内缓存句柄 + 60s 节流续期 TTL，跨轮与恢复复用同一沙箱
    Active --> Hibernated: 空闲超时且无活跃运行 -> 打包 /workspace 存入对象存储 -> kill 释放全部内存
    Hibernated --> Active: 用户续聊 -> 预热池领用新沙箱 -> 自动解压恢复 /workspace
    Active --> Destroyed: 会话删除/工作区清理 -> 销毁沙箱并清理快照
    Hibernated --> Destroyed: 会话删除/工作区清理 -> 删除休眠快照 Blob
    Destroyed --> [*]
```

- 作用域键：`u{owner_id}:session:{session_id}` 或 `u{owner_id}:workspace:{workspace_thread_id}`；无会话的独立一次性运行在 `close_run` 时立即销毁。
- `SandboxSessionManager`（`app/services/tools/sandbox/sessions.py`）在单次运行内缓存活跃句柄并按 `60s` 窗口节流续期与 `SandboxLease` 更新；`hibernate_expired_sandboxes` 同步核对单会话与工作区活跃子运行，避免休眠正在执行委派任务的协作沙箱；`app/services/workspace/cleanup.py` 与 `app/api/v1/workspace_chat.py` 闭环销毁工作区沙箱租约与休眠快照。

## 3. 统一执行与文件工具面

所有沙箱能力经单一 `SandboxSessionManager`（`app/services/tools/sandbox/sessions.py`）和 `SandboxBackend` / `SandboxInstance` 契约（`app/services/tools/sandbox/contract.py`）对外提供：

| 工具 / 通路 | 职责 | 源码指针 |
| --- | --- | --- |
| `execute_python` / `execute_bash` | 共用统一执行管线 `run_sandbox_execution`（经 `app/services/artifacts/session_scope.py` 解析外部只读 `/input` 作用域、由 `SandboxSessionManager` 声明式同步 `/input` 与按运行单次水合 `/workspace/skills/`，并基于 `SandboxFileEntry(byte_size, mtime_ns)` 统计 `/workspace` 差量变更），分别在会话沙箱常驻 Jupyter Python 内核与受控无外网 Bash 中执行 | `app/services/tools/builtin/code_execution.py`, `app/services/tools/sandbox/sessions.py`, `app/services/artifacts/session_scope.py` |
| `write/edit/read_workspace_file` 与 `glob/grep_workspace_files` | 统一经 `SandboxSessionManager`（首次获取自动水合只读 `/input` 与 `/workspace/skills/`）提供 1-based 行号分页读取、带上下文预览与 CRLF 兼容的局部精确编辑、按修改时间倒序的增强 Glob 匹配以及跨双模统一标准库内核的正则/字面量 Grep 检索，支持跨轮次与多成员共享 | `app/services/tools/builtin/workspace.py`, `app/services/tools/sandbox/grep_kernel.py` |
| `publish_workspace_file` / `read_session_file` | `publish_workspace_file` 为沙箱产物发布唯一入口，将 `/workspace` 中的文本/二进制文件发布为可下载会话产物（`PENDING -> READY`），支持同名原位更新与 `delete_session_file` 撤回；`read_session_file` 复用 `app/services/artifacts/session_scope.py` 基于本地 `lstat()` 校验的有界 LRU 文本提取缓存分页读取作用域内文件 | `app/services/tools/builtin/session_files.py`, `app/services/artifacts/session_scope.py` |
| `run_script` | 用户自定义脚本、工具试运行（`POST /api/v1/tools/{id}/test`）与 Skill 包内脚本统一经 `SandboxBackend.run_ephemeral_command` 隔离运行 | `app/services/tools/sandbox/script_runner.py` |
| 镜像构建与部署 | `Dockerfile.code-sandbox` 预装公文字体、办公库、Python Jupyter 内核（`--name python`）、`ripgrep` 与 CLI 工具；`ypoint_cli/deploy.py` 与 `app/cli/sandbox_images.py` 统一构建与校验 | `Dockerfile.code-sandbox`, `sandbox/code_interpreter_entrypoint.sh`, `docker-compose.sandbox.yml` |
