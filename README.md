<p align="center">
  <img src="docs/logos.png" alt="Loom" width="96" height="96" />
</p>

<h1 align="center">Loom</h1>

<p align="center">
  可自行部署的 AI Agent 运行平台（FastAPI + 独立 Worker + 统一 Web 前端），基于 Pydantic AI 2.81.0 与 pydantic-ai-harness 0.81.0。
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="#系统总览">系统总览</a> ·
  <a href="docs/README.md">文档总览</a> ·
  <a href="docs/deployment-guide.md">部署手册</a> ·
  <a href="CONTRIBUTING.md">参与贡献</a> ·
  <a href="LICENSE">MIT 许可证</a>
</p>

## 为什么做 Loom

把一个 Demo 级聊天机器人搬进真实团队，很快就会撞上几件麻烦事：网页刷新或服务发版，跑了一半的长任务直接断掉；同时派出多个子 Agent 干活，它们要么共用一个目录互相改坏文件，要么父任务原地死等把并发槽占满；模型一旦接上外部写工具或用户上传的文件，还必须解决审批防篡改、多租户隔离和提示词注入。

Loom 专门处理这些后台运行问题。它把只负责收发请求的 API 和真正执行任务的独立 Worker 拆开，状态与检查点存在 PostgreSQL，文件与沙箱工作区快照放在 S3，实时输出经 Redis 推送。前端工作台位于本仓 `web/` 目录，通过统一 Compose 编排同源反代 `/api/` 与 `/loom/` 一键拉起；所有响应头、SSE 事件和 MCP 身份透传头仍采用通用的 `agent` / `x-agent-` 命名，不和具体产品名绑定。

## 能做什么

| 场景 | 文档 | 解决的问题 |
| --- | --- | --- |
| 持久化对话与断点恢复 | [运行内核与 Worker](docs/runtime-and-worker.md) | 刷新页面按序号补齐输出，服务重启后从检查点继续，等待审批或子任务时立即释放槽位。 |
| 上下文管理与防死循环 | [推理循环与上下文预算](docs/harness.md) | 按模型窗口动态切分预算、压缩旧输出、隔离外部文本，模型打转时自动提醒换路或暂停求助。 |
| 多 Agent 协作 | [会话与多 Agent 编排](docs/sessions-and-orchestration.md) | 默认给每个子任务独立工作区，通过收件箱批量唤醒父任务，支持同伴转交和对话原地回退。 |
| 权限、多租户与审批 | [认证、权限与治理](docs/auth-and-governance.md) | 支持多租户行级隔离、组织树 RBAC、4A/OIDC 登录，写操作审批绑定参数摘要防止恢复时被替换。 |
| 接入多家模型 | [模型网关与供应商韧性](docs/providers-and-models.md) | 管理对话、摘要、向量和重排模型，区分交互与后台车道，首包前重试切换，首包后不重复吐字。 |
| 工具、MCP 与技能包 | [工具装配与 MCP](docs/tools-and-mcp.md) · [共享 MCP 鉴权](docs/mcp-authentication.md) · [Skill 技能包](docs/skills.md) | 写操作先记账再执行，远端 MCP 按身份签名和读写档位管控，技能包以只读 ZIP 按需展开。 |
| 隔离代码沙箱 | [沙箱与工作区](docs/sandbox-and-workspace.md) | 业务容器不挂宿主 `docker.sock`；生产用 OpenSandbox，本地用 `bwrap`，工作区打包存 S3。 |
| 项目、协作空间与长期记忆 | [单人项目](docs/projects.md) · [多人协作空间](docs/spaces.md) · [长期记忆](docs/memory.md) · [文件存储](docs/artifacts.md) | 跨会话共享资料和黑板，群聊消息异步路由不堵写锁，五维记忆结合词法与向量双路召回。 |
| 定时任务与观测 | [Agent 自动化](docs/automations.md) · [配置与限额](docs/configuration.md) | 支持定时和 Webhook 幂等触发、常驻授权与失败暂停，可选接入本地 Arize Phoenix 查看追踪。 |

## 系统总览

![Loom 架构总览](docs/assets/loom-overview.svg)

后端分成入口进程（API、Worker、运维 CLI）和 16 个平铺的业务模块，由启动入口统一装配后锁定注册表，避免运行期被意外修改。依赖方向与表结构细节见 [架构总览](docs/architecture.md)。

## 快速开始

### 1. Docker 一键启动

需要 Docker Engine / Docker Desktop 和 Docker Compose v2.24+：

```bash
cp .env.example .env
docker compose --env-file .env -f docker/docker-compose.yml up -d
```

容器启动前，`docker/preflight.py` 会检查 `.env`：生产或预发布环境需要设置 `ENV=production`（或 `staging`）、`DEBUG=False`、至少 32 字符的 `SECRET_KEY`、合法 Fernet `CREDENTIAL_ENCRYPTION_KEY`，并替换示例 S3 凭据 `rustfsadmin`。首次启动会自动创建配置的 S3 桶；`migrate` 为一次性迁移任务，跑完 `alembic upgrade head` 后显示 `Exited (0)` 属于正常现象。

等服务就绪后，创建首位管理员：

```bash
docker compose --env-file .env -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
```

默认统一入口为 `http://127.0.0.1:5180`（Nginx 托管 `web/` 构建产物，并同源反代 `/api/` 与 `/loom/`）。后端 API 暴露在 `http://127.0.0.1:18080`（健康检查 `/health/live`、`/health/ready`，开启 `DOCS_ENABLE=True` 后可离线访问 `/docs`）；Arize Phoenix 追踪看板默认随栈启动在 `http://127.0.0.1:6006`；配套的 RustFS 对象存储监听 `127.0.0.1:9000`（S3 API）和 `127.0.0.1:9001`（控制台）。

### 2. 启用独立代码沙箱与日常重启

```bash
# 代码与 Shell 沙箱（先构建沙箱镜像）
docker build -f docker/Dockerfile.code-sandbox -t loom-code-sandbox:1 .
# 推荐在 .env 中配置 COMPOSE_PROFILES=sandbox（配合 SANDBOX_BACKEND=opensandbox），后续所有命令均自动包含沙箱，无需每次传 --profile sandbox
docker compose --env-file .env -f docker/docker-compose.yml up -d

# 本地全栈源码热挂载调试（后端源码只读挂载，前端 web 支持 Vite HMR）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
```

日常重启与更新注意区分场景（`up -d` 只会启动未运行或配置变更的容器，不会重启已在运行的 `api` / `worker`）：

```bash
# 1. 修改后端源码（app/ 等）：直接重启 api 与 worker 即可，无需 down
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker

# 2. 新增数据库迁移（migrations/）：先跑 migrate 再重启后端
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d migrate && \
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker

# 3. 依赖锁文件变更（pyproject.toml / uv.lock / web/package.json / web/pnpm-lock.yaml）：重建基础镜像并拉起
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d --build
```

前端在热挂载模式下改 `web/src` 会由 Vite HMR 自动热更新，一般无需重启容器；如修改了 `.env` 或编排配置，直接执行 `up -d`（或加 `--force-recreate` 强制重建全部服务），并用 `ps` 确认服务均为 `healthy`。

### 3. 本地开发与检查

需要 Python 3.12+ 与 `uv`：

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs
uv sync --locked --group dev
uv run alembic upgrade head
uv run python -m app.ops create-admin admin

# 终端 1：API 服务
uv run uvicorn app.main:app --host 0.0.0.0 --port 18080 --reload

# 终端 2：独立 Worker
uv run python -m app.worker

# 终端 3：前端开发服务（http://127.0.0.1:5180）
pnpm --dir web install --frozen-lockfile && pnpm --dir web dev
```

提交前常用检查（完整 CI 说明见 [数据库迁移与测试](docs/testing.md)）：

```bash
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
```

## 文档导航

完整目录见 [文档总览](docs/README.md)：

- **入门与运维**：[部署手册](docs/deployment-guide.md) · [本地开发](docs/local-development.md) · [配置与限额](docs/configuration.md) · [数据库迁移与测试](docs/testing.md)
- **核心设计**：[架构总览](docs/architecture.md) · [运行内核与 Worker](docs/runtime-and-worker.md) · [推理循环与上下文预算](docs/harness.md) · [会话与多 Agent 编排](docs/sessions-and-orchestration.md)
- **能力与扩展**：[认证、权限与治理](docs/auth-and-governance.md) · [模型网关与供应商韧性](docs/providers-and-models.md) · [工具装配与 MCP](docs/tools-and-mcp.md) · [共享 MCP 鉴权](docs/mcp-authentication.md) · [沙箱与工作区](docs/sandbox-and-workspace.md) · [Skill 技能包](docs/skills.md)
- **工作区与协作**：[文件存储](docs/artifacts.md) · [单人项目](docs/projects.md) · [多人协作空间](docs/spaces.md) · [长期记忆](docs/memory.md) · [Agent 自动化](docs/automations.md)
- **架构决策**：[ADR 决策记录](docs/README.md#架构决策记录)

## 使用边界

- 自行部署后端不代表模型离线运行；请求会按你配置的供应商发送并可能产生费用。
- 容器部署若要执行 Python 或 Shell，需在 `.env` 中设置 `COMPOSE_PROFILES=sandbox`（或启动时传 `--profile sandbox`）启用独立沙箱服务。`api` 和 `worker` 容器不挂载宿主 `docker.sock`。
- 正式上线前请确认模型连通性、数据库与对象存储备份策略以及密钥配置，详见 [部署手册](docs/deployment-guide.md)。

## 参与贡献

欢迎通过 [Issues](https://github.com/RezaFeng/Loom/issues) 反馈问题或提交 Pull Request。提交前请阅读 [贡献指南](CONTRIBUTING.md)，报告问题时记得脱敏密钥和私有数据。

## 许可证

本项目采用 [MIT License](LICENSE)。
