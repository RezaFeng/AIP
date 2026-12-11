# 配置与运行限额

[文档总览](README.md) · [项目首页](../README.md)

全部环境变量名称、默认值、类型校验与分组以 [app/core/config.py](../app/core/config.py)（`BaseConfig`）、[app/core/settings.py](../app/core/settings.py)（不可变冻结领域配置 `AppSettings`）及 [.env.example](../.env.example) 为唯一真相源，本文仅说明配置分层边界与生效规则。

## 配置来源、覆盖顺序与生效时间

- **配置加载链**：由 `FAST_API_ENV` 决定加载 `.env.<env>` 与可选 `.env.<env>.local`（实现见 [app/core/config.py](../app/core/config.py) 的 `resolve_env_files`），操作系统环境变量优先级高于文件。
- **单一真相源与注入约束**：`BaseConfig` 映射到不可变 `AppSettings` 各子域快照（默认值一致性由 [test_architecture_imports.py](../tests/test_architecture_imports.py) 强制校验）；`app/services/` 内禁止直接导入或调用 `get_config()`，须由 `app/api/`、`app/worker.py` 或 `app/ops.py` 装配注入。
- **运行快照固定**：新建 Run 时会把当时的模型、超时、输出额度、工具与预算快照固化到 `yp_agent_run`；后续修改环境变量或 Agent 配置只影响新提交的 Run，不回溯改写进行中或历史 Run。
- **前端运行限额读取**：工作台通过 `GET /api/v1/runtime-limits`（见 [app/api/v2/agents.py](../app/api/v2/agents.py)）获取服务端暴露的实时限额约束，避免前后端硬编码漂移。

## 模型与 Agent 配置对照及长任务实践

- **可空单次模型超时**：`max_model_timeout_seconds` / `AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS` 为 `null` 时表示不启用平台单次模型倒计时，继续受供应商 SDK 与网络超时限制；显式整数不得超过部署上限。
- **可空最大输出额度**：Agent `max_output_tokens=null` 时请求不强制发送固定输出上限，上下文引擎仍会按模型窗口预留生成空间，触发两级上下文裁剪（详见 [Agent Harness 规范](agent-harness-spec-261209.md)）。
- **独立数据库与检查点**：业务数据库（SQLite / MySQL / PostgreSQL）与 LangGraph Checkpointer（`CHECKPOINT_BACKEND=sqlite|postgres`）独立配置，不共享同一事务，切换后端前须处理未完成 Run 与在途线程。
- **部署与沙箱参数**：Docker 私有环境文件、沙箱镜像与资源限额见 [部署参考](deployment.md) 与 [独立沙箱架构规范](sandbox-architecture-spec-261209.md)。
