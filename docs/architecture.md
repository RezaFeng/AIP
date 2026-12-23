# 架构总览

[文档总览](README.md) · [项目首页](../README.md) · [架构守卫](../tests/test_architecture_imports.py)

如果在 Web 进程里直接跑长对话，发版重启会切断任务，卡在审批的会话会占死并发槽，多个子 Agent 同时写文件还会互相覆盖。Loom 把请求入口和后台执行拆成两个进程，用数据库保存每一步的恢复点，用 S3 保存文件和沙箱工作区，用 Redis 传实时通知。

![Loom 架构总览](assets/loom-overview.svg)

## 一条请求怎么走完

```mermaid
flowchart LR
    C["客户端提交请求 (带幂等键)"] --> A["API 校验权限并写入数据库"]
    A --> N["提交成功后发唤醒信号"]
    N --> W["Worker 带租约领走任务"]
    W --> L["推理循环调用模型与工具"]
    L -->|"需要等待审批或子任务"| P["保存进度并释放槽位"]
    P -->|"收到审批或完成信号"| W
    L -->|"本步结束"| S["追加消息块与检查点快照"]
    S -->|"还要继续"| L
    S -->|"任务完成"| D["发布交付文件并标记完成"]
```

API 只做参数校验、权限检查和事件转发，不直接执行模型推理。业务事务提交后再通过通知机制唤醒 Worker，就算通知偶发丢失，Worker 也会定期扫描数据库兜底领取。运行途中每个关键步骤都会写入检查点，遇到需要等待人的地方立刻挂起让出执行槽位。

## 模块分层与启动装配

```mermaid
flowchart TD
    E["入口进程: API / Worker / 运维 CLI"] --> ASM["统一装配入口 (启动后锁定注册表)"]
    ASM --> D["16 个业务域服务"]
    D --> RT["运行内核与 Worker 调度"]
    RT --> H["纯推理层 (不碰数据库)"]
    D --> AUTH["认证与授权层 (不依赖其他服务)"]
    D --> CORE["配置、限流、追踪与抽象端口"]
    D --> INFRA["PostgreSQL 16 / Redis 7.4 / S3"]
```

全仓依赖严格保持单向无环。启动时，API 和 Worker 都经由同一个装配函数按固定顺序注册所有插件，随后立刻冻结注册表，防止运行期意外增删钩子；测试环境默认保持可写，方便用例替换桩实现。

## 16 个业务域速查

| 服务域 | 文档 | 主要职责 |
| --- | --- | --- |
| [auth](../app/services/auth/) | [认证、权限与治理](auth-and-governance.md) | 登录会话、多租户、组织 RBAC、4A/OIDC、授权收紧与审批工单（零跨服务依赖） |
| [agents](../app/services/agents/) | [认证、权限与治理](auth-and-governance.md) | 个人主控与专职 Agent 配置、绑定巡检与鉴权后分页 |
| [providers](../app/services/providers/) | [模型网关与供应商韧性](providers-and-models.md) | 供应商连接、模型目录、默认槽位、三车道并发、连接池与故障转移 |
| [runtime](../app/services/runtime/) | [运行内核与 Worker](runtime-and-worker.md) | 任务状态机、租约、检查点、恢复决策、中断处理与 SSE 事件回放 |
| [worker](../app/services/worker/) | [运行内核与 Worker](runtime-and-worker.md) | 公平队列、租约续期、四个后台作业池、心跳探针与定期清理 |
| [harness](../app/services/harness/) | [推理循环与上下文预算](harness.md) | 提示词组装、状态编解码、上下文分层预算与停滞判断（零 DB/ORM） |
| [sessions](../app/services/sessions/) | [会话与多 Agent 编排](sessions-and-orchestration.md) | 对话历史、弹性子代理委派、收件箱、黑板、同伴转交与回退 |
| [tools](../app/services/tools/) | [工具装配与 MCP](tools-and-mcp.md) | 工具挂载、中文检索、三级并发锁、写操作台账与内置文件/代码工具 |
| [mcp](../app/services/mcp/) | [工具装配与 MCP](tools-and-mcp.md) | Streamable HTTP 远端连接、个人绑定、签名透传与读写档位管控 |
| [sandbox](../app/services/sandbox/) | [沙箱与工作区](sandbox-and-workspace.md) | 双计算后端（OpenSandbox / bwrap）、挂载规划、S3 快照与安全交付 |
| [skills](../app/services/skills/) | [Skill 技能包](skills.md) | 不可变 ZIP 技能包校验、版本回滚与按需渐进加载 |
| [artifacts](../app/services/artifacts/) | [文件存储](artifacts.md) | S3 预签名两阶段直传、配额锁定、文档提取与授权流式下载 |
| [projects](../app/services/projects/) | [单人项目](projects.md) | 个人项目指令、跨会话黑板、`v1..vN` 共享文件与任务看板 |
| [spaces](../app/services/spaces/) | [多人协作空间](spaces.md) | 共享时间线、异步路由、群黑板、群助手与入驻专职权限 |
| [automations](../app/services/automations/) | [Agent 自动化](automations.md) | 定时与 Webhook 触发、幂等派发、失败熔断与无人值守审批 |
| [memory](../app/services/memory/) | [长期记忆](memory.md) | 五维长期记忆、`pgvector` + `pg_trgm` 混合召回、提炼与审批遗忘 |

## 数据放在哪里

- **PostgreSQL 16（主库，53 张 `loom_*` 表）**：保存用户、租户、会话、运行、检查点、工具操作账单和记忆条目。租户表启用了行级安全策略（RLS），运行账号不带超级权限，靠事务内的租户 ID 变量隔离数据。离线快速单测支持通过 SQLite 夹具运行。
- **S3 对象存储**：存放上传附件、交付文件、技能 ZIP 包和沙箱休眠快照。业务容器以只读根文件系统运行，`/tmp` 用本地磁盘卷做临时校验与解包。
- **Redis 7.4**：保存实时逐字输出流、跨实例唤醒频道、黑板版本号和并发租约锁。
- **可选 OTLP 追踪**：配置 `OTEL_EXPORTER_OTLP_ENDPOINT` 后发送追踪数据到 Arize Phoenix 等后端，留空时完全关闭。

## 关键限额与默认策略

所有上限都遵循“越往下游只能收紧、不能放宽；配置缺失或非法时宁可拒绝也不放行”：

| 项目 | 默认值 | 说明 |
| --- | --- | --- |
| 未知模型上下文窗口 | `32,768` tokens | 优先取目录声明、上游探测、内置标准目录，都没有时才回退到这个值。 |
| 单条输入 / 命令输出上限 | `256,000` 字符 | 单次工具返回超过 `10,000` tokens 会自动转存成文件，避免塞满上下文。 |
| 上下文压缩与分区比例 | 触发 `80%`，目标 `55%`，保留 `20%` | 注入区占比：记忆 `5%`、黑板 `8%`、群时间线 `12%`；单段夹断上限 `45%`（顶 `50,000` tokens）。 |
| 工具结果清理 / 主动压缩 | 保留 `4` 轮 / 门限 `30%` | 历史工具结果超过 `4` 轮且达到阈值时折叠；主动压缩低于门限时直接拒绝。 |
| 根任务累计预算 | 默认不限 | 可选配置总动作、模型调用和 Token 上限，非法值直接拒止；计数写在 `loom_agent_run` 整型列。 |
| 子代理深度与调度 | 最大深度 `2`（可设 `1..5`） | 并发数、每轮与窗口派生量默认留空交给公平队列调度；显式设为 `0` 时禁止派生。 |
| 工具三级并发锁 | 全局 `32` / 用户 `8` / 运行 `4` | 等待超时 `30` 秒；Redis 不可用时拒绝执行。 |
| 代码沙箱资源档位 | 标准 `2C / 2 GiB`，高配 `4C / 4 GiB` | 输入满 `5 MiB` 自动升档；默认超时 `300s`（上限 `1800s`），工作区上限 `1 GiB / 5,000` 文件。 |
| 文件上传与交付配额 | 单文件 `100 MiB`，图片 `20 MiB` | 每位用户上限 `10 GiB / 5,000` 文件；单批最多 `20` 个，子代理超 `16,000` 字自动存文件。 |

## 前后端协作约定

所有 `/api/v2` 接口只用 `GET` 和 `POST`（不使用 `PUT` / `PATCH` / `DELETE`），JSON 响应都带显式 Schema，并发更新使用 `ETag` / `If-Match`。跨仓库协议全部采用通用命名：响应头 `X-Agent-Run-ID` / `X-Agent-After`、SSE 命名事件 `agent.*`、工具活动类型 `agent.tool_activity` 以及 MCP 保留头前缀 `x-agent-`。客户端可通过 `GET /api/v2/platform/runtime-limits` 读取实时限额。

## 源码与配置速查

- 启动与装配：[app/main.py](../app/main.py)、[app/worker.py](../app/worker.py)、[app/ops.py](../app/ops.py)、[app/composition.py](../app/composition.py)、[app/core/registry.py](../app/core/registry.py)、[app/core/execution.py](../app/core/execution.py)
- 数据库基线：`migrations/versions/001_initial.py`（53 张 `loom_*` 表）、[app/models/](../app/models/)、[app/db/session.py](../app/db/session.py)
- 核心配置与预算：[app/core/config.py](../app/core/config.py)、[app/core/settings.py](../app/core/settings.py)、[app/core/context_budget.py](../app/core/context_budget.py)、[app/core/concurrency.py](../app/core/concurrency.py)
- 架构与零遗留守卫：[tests/test_architecture_imports.py](../tests/test_architecture_imports.py)
