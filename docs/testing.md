# 数据库迁移与测试

执行数据库结构检查、定向回归和静态检查。

[文档总览](README.md) · [项目首页](../README.md)

## 数据库与测试

SQLAlchemy 模型在 `app/models` 注册，Alembic 以其元数据管理业务表。部署前以 `uv run alembic heads` 查看源码中的迁移头，以 `uv run alembic current` 查看目标库当前版本。备份后运行 `uv run alembic upgrade head` 和 `uv run alembic check`。应用启动时会检查业务模型需要的表和列。业务数据可选择 SQLite、MySQL 或 PostgreSQL，Checkpointer 独立配置。

常用验证命令：

```bash
uv run pytest -q
uv run alembic check
uvx ruff check app ypoint_cli migrations tests scripts sandbox local_run.py
uvx ruff format --check app ypoint_cli migrations tests scripts sandbox local_run.py
```

`ypoint_cli/` 是统一命令实现。部署测试通过 `python -m ypoint_cli` 验证真实命令入口，CLI 专项另覆盖安装后的 `yp` 和外部工作目录调用。开发环境可使用 `uv run yp`，已安装项目并激活虚拟环境后可直接使用 `yp`；参数与模块入口一致。以下只显示部署帮助，不启动服务、不构建镜像，适合核对本地入口：

```bash
uv run yp deploy --help
# 已安装项目并激活虚拟环境后的等价命令：yp deploy --help
# 源码根目录的标准库入口：python3 -m ypoint_cli deploy --help
```

开发服务启动使用 `uv run yp dev` 或激活环境后的 `yp dev`；配置和前端依赖按[本地开发](local-development.md)准备。已有部署检查使用 `uv run yp verify-deployment --sandbox`（或激活环境后的 `yp verify-deployment --sandbox`），需先有可访问的部署；该检查会请求部署服务，与上面的只读帮助命令不同。完整参数、入口条件及打包配置见[命令行说明](cli.md#安装与入口)。

代码与提交约定见[贡献指南](../CONTRIBUTING.md)。

## 按变更范围验证

先运行覆盖当前变更的测试目录或文件，例如部署与沙箱安全修改可运行：

```bash
uv run pytest -q tests/ops/ tests/sandbox/test_sandbox_safety.py
```

前端架构、类型与生产构建：

```bash
npm --prefix web ci
npm --prefix web run check:arch
npm --prefix web run typecheck
npm --prefix web run build
```

`web/package.json` 中的 `verify:*` 是按功能划分的浏览器脚本，需要可访问的前端地址与本机 Chrome/Playwright 环境。按脚本说明设置 `WEB_BASE_URL`，只运行与变更相关的项目。多数页面验证使用拦截 API，不代表真实模型或后端全流程联调通过。

沙箱镜像管理页面可运行 `WEB_BASE_URL=http://127.0.0.1:5173 npm --prefix web run verify:sandbox-images`，覆盖桌面/手机下 Python 与 Bash 的镜像展示和新版本准备；接口由浏览器拦截，不执行真实脚本。

工作台变更可按范围选择 `verify:navigation`、`verify:appearance`、`verify:agents`、`verify:overview` 或 `verify:run-trace`。Workflow 的发布与幂等串行派发由下表的后端测试验证。

数据库方言、真实模型、Docker 或对象存储相关测试需要对应依赖或显式启用；跳过项应与通过项分别记录。优先使用临时数据库和文件目录，不直接用个人业务数据执行破坏性场景。

纯文档变更核对相对路径、锚点、代码块和实际命令入口即可，无需为排版变更运行整个业务测试集。

## 专题回归入口

`tests/` 按业务域与 `app/services/` 一一对应组织（另设 `tests/db/`、`tests/ops/`、`tests/e2e/` 与共享基础设施 `tests/support/`），可直接按目录执行定向回归（如 `uv run pytest -q tests/skills/`）：

| 变更范围 | 主要测试目录 / 文件 |
| --- | --- |
| 服务域分层边界、配置 SSOT、文档指针 | `tests/test_architecture_imports.py` |
| 身份鉴权与 Agent 配置 | `tests/auth/`、`tests/agents/` |
| 附件、预览、清理与私有对象存储 | `tests/artifacts/` |
| Harness 图调度、上下文裁剪、TaskList 与 AskUser | `tests/harness/` |
| MCP 连接、协议、审批、会话、搜索与治理 | `tests/mcp/` |
| 供应商目录、能力探测、重试与生成选项 | `tests/providers/` |
| Run 生命周期、执行器、事件流与限流 | `tests/runs/` |
| 双模沙箱、镜像安全与工作区文件工具 | `tests/sandbox/` |
| 会话、AG-UI 协议、分支检查点与展示指标 | `tests/sessions/` |
| Skill 不可变包、标准兼容与动态加载 | `tests/skills/` |
| Tool 源、脚本执行、审批鉴权与内置会话文件 | `tests/tools/` |
| Worker 监控、日志与重启补偿 | `tests/worker/` |
| 多 Agent 编排、读路径与 Workflow | `tests/orchestration/`（Workflow 见 `tests/orchestration/test_workflows.py`） |
| 数据库迁移与表结构 | `tests/db/` |
| CLI、部署与基础运行冒烟 | `tests/ops/`、`tests/e2e/` |

数据库变更运行 `tests/db/`，用目标方言的临时数据库检查升级、旧数据读取、结构一致性与回退保护。涉及模型、MCP 或对象存储的部署检查应使用目标环境配置。
