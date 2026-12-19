# 独立沙箱与工具架构规范

[文档总览](README.md) · [项目首页](../README.md) · [部署手册](deployment-guide.md)

本文定义 Y-Point 基于原生 `pydantic_ai.workspaces`、`pydantic_ai_harness`、上游 OpenSandbox（Apache-2.0）与 `LocalBwrapBackend` 双模驱动的沙箱隔离边界、会话休眠状态机、统一工具与 MCP 治理契约。具体实现以源码为唯一真相源。

## 1. 安全边界与双模隔离驱动

- **业务容器零 `docker.sock` 与零 `docker-cli`**：`api` 与 `worker` 容器始终不挂载宿主 `/var/run/docker.sock`，`docker/Dockerfile` 不安装 `docker-cli`；唯一的代码执行沙箱镜像为 `docker/Dockerfile.code-sandbox`（预装中文字体、办公/PDF 与联网 Python 库、`curl`/`wget`/`ping`/`dig`/`jq`/`7z`/`git`/`ripgrep`/`pandoc`/`ffmpeg`/`libreoffice-nogui` 等 CLI 工具与 `sandbox/yp_fs.py`），通过 `docker/docker-compose.yml` 中的 `profiles: ["sandbox"]` 与 `docker/opensandbox.toml.example` 独立部署。
- **独立沙箱控制面与网络策略**：由独立的 `sandbox` 服务容器运行上游 `opensandbox/server`；`api` 与 `worker` 仅凭 `SANDBOX_SERVICE_API_KEY` 与会话 Token 通过 HTTP/SSE 访问控制面与沙箱内 Go `execd` 数据面。默认遵循宿主机网络与 DNS 策略（`SANDBOX_NETWORK_DENY_DEFAULT=False`），沙箱容器接入独立的自定义 Docker 桥接网络 `y-point-sandbox`（`enable_icc=false`，经 Docker 内嵌 DNS `127.0.0.11` 继承宿主机 DNS，同时与 `backend` 内部服务及沙箱间横向通信隔离）；如需严格断网隔离，可设 `SANDBOX_NETWORK_DENY_DEFAULT=True` 并将 `opensandbox.toml` 的 `network_mode` 切回 `"bridge"`。
- **双模驱动（`SANDBOX_BACKEND=auto|opensandbox|bwrap`）**：
  - **主力模式（`OpenSandboxBackend`）**：[app/services/sandbox/backends/opensandbox.py](../app/services/sandbox/backends/opensandbox.py)，基于 `opensandbox` SDK 直连 Go `execd` 文件与命令接口；开启 `REDIS_ENABLED=True` 时支持多 Worker 共享预热池（`SANDBOX_WARM_POOL_MAX_IDLE`）。
  - **信创与无 Docker 保底模式（`LocalBwrapBackend`）**：[app/services/sandbox/backends/bwrap.py](../app/services/sandbox/backends/bwrap.py)，面向无 Docker 守护进程或国产化 Linux 环境，使用 `bubblewrap`（`bwrap`）命名空间与只读绑定提供一致的工作区隔离语义。

## 2. 原生 `pydantic_ai.workspaces` 权限分级与工作区工具

[app/services/sandbox/workspace.py](../app/services/sandbox/workspace.py) 将 `SandboxSessionManager` 适配为原生 `WorkspaceBackend`（`SandboxWorkspaceBackend`），并叠加原生权限包装：

- **三根域虚拟路径与内容权威分级（`AuthorityWorkspace`）**：
  - `/input`（`user` 级权威、只读）：本轮上传附件、项目/空间共享文件与额外指定的历史交付物，禁止写入；
  - `/skills`（按 Skill 来源分级：`operator` 或 `user` 级权威、只读）：本轮挂载的不可变 Skill 包水合目录，禁止写入；
  - `/workspace`（`none` 级权威、可写）：会话或空间话题持久化工作区，预创建 `/workspace/output/` 用于存放最终交付物。
- **只读工作区模式（`ReadOnlyWorkspace` + 物理只读挂载）**：当 Agent 或子代理处于 `workspace_mode=readonly` 时，在工具装配层经原生 `ReadOnlyWorkspace` 结构化剥离写/编辑/建目录/删文件/移文件/发布与 `Shell` 能力，同时保留只读文件检索及 `execute_python` 分析执行能力；底层通过独立临时只读作用域（`t<tenant_id>:ro:<run_id>`）实现物理隔离——`LocalBwrapBackend` 以 `--ro-bind` 只读挂载父 `/workspace`，`OpenSandboxBackend` 共享卷模式以 `Volume(read_only=True)` 只读挂载、非卷模式则在临时容器内克隆基线后 `chmod -R a-w /workspace` 封锁写入（临时计算中间文件仍可写入 `/tmp`，运行结束自动销毁且不影响父租约）。
- **原生 `pydantic_ai_harness` 工具能力**（装配于 [app/services/tools/execution.py](../app/services/tools/execution.py)）：
  - `FileSystem`（[app/services/tools/builtin/workspace.py](../app/services/tools/builtin/workspace.py)）：`read_file`（支持视觉模型看图）、`list_directory`、`grep`、`list_files`、`file_info`、`write_file`、`edit_file`、`create_directory`，配合 Y-Point 补齐的 `delete_workspace_file`、`move_workspace_file`、`present_files`；
  - `Shell` 与 `execute_python`（[app/services/tools/builtin/code_execution.py](../app/services/tools/builtin/code_execution.py)）：在隔离工作区执行受控 Shell 命令（`run_command`；仅在 `supports_background_commands=True` 的常驻容器后端如 `OpenSandbox` 暴露 `start_command`、`check_command`、`stop_command` 后台原语，`LocalBwrapBackend` 因每次命令使用独立 `--unshare-pid` 命名空间自动裁剪后台三件套）与 Python 数据分析/绘图/文档生成；`_SHELL_DENIED_COMMANDS` 仅作首词误操作护栏，真正安全边界由容器/bwrap 命名空间、非特权用户与只读挂载保障；`execute_python`（除 `readonly` 且启用无外网策略外）、`run_command`、`start_command`、`stop_command` 统一声明为 `ToolEffect.WRITE`（`staged=True`），`check_command` 声明为 `ToolEffect.READ`；
  - `Skills`（[app/services/skills/tool_source.py](../app/services/skills/tool_source.py)）：`load_capability`、`read_skill_file`；
  - `Planning`（`RunPlanStore`）、`AskUser`（`ask_user_question`）、`ToolOutputLimits`（超过 16,000 字符溢出至工作区或有界截断）与 `ToolSearch`（`search_tools` CJK 按需工具检索）。
- **`present_files` 显式发布与 `/workspace/output/` 自动交付发布**：[app/services/tools/builtin/workspace.py](../app/services/tools/builtin/workspace.py) 通过共享内核（`_publish_single_workspace_file`）同时支持运行中显式调用 `present_files` 即时发布 `/workspace/` 内指定文件，以及运行结束前（租约有效期内）由 `publish_workspace_output_deliverables` 自动扫描 `/workspace/output/` 兜底发布，统一持久化为 `READY` 正式产物并触发 `ARTIFACT_PUBLISHED` 与 SSE `y-point.resource` 通知（同轮自动幂等去重；未实际冷启动沙箱或 `readonly` 模式下自动跳过并剥离 `present_files` 工具）。

## 3. 会话级沙箱租约与休眠快照状态机

会话沙箱持久化租约元数据保存在 `yp_sandbox_lease`（[app/models/sandbox.py](../app/models/sandbox.py)，由基线迁移 `migrations/versions/001_initial.py` 创建）：

```mermaid
stateDiagram-v2
    [*] --> Active: 首次调用从预热池领用或创建沙箱
    Active --> Active: 运行内缓存句柄 + 节流续期 TTL，跨轮复用 /workspace
    Active --> Hibernated: 空闲超时且无活跃/挂起运行 -> 打包 /workspace 存纯 S3 对象存储 (sandbox_snapshots 命名空间) -> 销毁实例释放内存
    Hibernated --> Active: 用户续聊 -> 领用新沙箱 -> 从 S3 自动解压恢复 /workspace
    Active --> Destroyed: 会话删除 -> 销毁沙箱并清理 S3 快照
    Hibernated --> Destroyed: 会话删除 -> 删除 S3 休眠快照 Blob
    Destroyed --> [*]
```

- 作用域键为个人会话 `u{owner_id}:session:{session_id}` 或协作空间话题 `space:{space_id}:thread:{thread_id}`（子代理处于 `isolated` 模式时按独立子线程隔离）；所有 `persistent=True` 租约统一由 `hibernate_expired_sandboxes` 判定活跃运行并执行 S3 快照休眠恢复，无持久作用域的一次性运行在 `close_run` 时立即释放。休眠快照统一通过纯 S3 对象存储（默认 Compose RustFS 或外部企业 S3/Ceph RGW/OBS/OSS）跨 Worker 节点共享，`SANDBOX_STORAGE_DIR` 仅承载当前节点本地 `bwrap` 运行态临时目录。
- 独立 Worker 定时运行 `hibernate_expired_sandboxes` 回收空闲沙箱，并同步核对活跃主/子运行及中断状态，避免误休眠仍在等待审批或子代理的会话；删除会话时闭环销毁沙箱与休眠快照。

## 4. 原生 MCP 接入与单调用治理

平台内置能力目录可通过 `GET /api/v2/builtin-capabilities`（[app/api/v2/platform.py](../app/api/v2/platform.py)）查询；外部工具扩展统一走远端 Streamable HTTP MCP 协议（[app/services/mcp/](../app/services/mcp/)）：

- **原生 `MCPToolset` 适配**：[app/services/mcp/client.py](../app/services/mcp/client.py) 委托原生 `pydantic_ai.mcp.MCPToolset` 连接远端服务并管理连接池与凭据加密头，[app/services/mcp/connections.py](../app/services/mcp/connections.py) 与 [app/services/mcp/policy.py](../app/services/mcp/policy.py) 负责连接 CRUD、共享授权、目录同步与审批策略。共享 MCP 服务的通道鉴权、`v2` 调用者身份签名与个人绑定（`/bindings/*`）协议详见 [共享 MCP 鉴权与身份协议](mcp-authentication.md)。
- **并发、超时与写操作安全**：[app/services/tools/execution.py](../app/services/tools/execution.py) 经 [app/core/concurrency.py](../app/core/concurrency.py) `DistributedConcurrencyLimiter` 强制全局/用户/Run 三级并发限流；[app/services/tools/invocation.py](../app/services/tools/invocation.py) 透传可恢复的 `ModelRetry`，当写操作工具发生超时或传输中断导致执行结果不确定时，自动撤销该工具的会话免审批授权并上抛 `delivery_uncertain=True` 错误阻止盲目重试；所有人工审批统一经 [app/services/auth/approvals.py](../app/services/auth/approvals.py) 落库 `RunInterrupt` 校验 `call_id` 决议。
