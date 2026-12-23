# 多租户五维长期记忆（Memory）

[文档总览](README.md) · [系统边界](architecture.md) · [配置与运行限额](configuration.md)

记忆域（`app/services/memory/`）以**强租户隔离、五维授权边界、可拔插检索/提炼/重排、回表核验出站**为核心原则，服务个人对话、单人项目、多人协作空间以及受限只读子代理与自动化。

```mermaid
flowchart LR
    SRC["RunSourceRecord (对话/引导/回答/群消息)"] --> EXT["memory_extract 后台池 (P2_BACKGROUND)"]
    EXT --> POL["WritePolicyPlugin (低风险生效 / 冲突待审)"]
    POL --> ITEM["loom_memory_item (search_text + vector 单表强一致)"]
    ITEM --> IDX["memory_index 后台池 (pgvector HNSW + pg_trgm GIN)"]
    IDX --> RRF["CTE 双路 RRF 检索 (仅返回引用元组)"]
    RRF --> VER["回表核验 (租户/范围/active/revision/证据)"]
    VER --> ENR["MemoryWireRequestEnricher (5% 出站副本注入)"]
```

## 1. 模块边界与可拔插协议

- [app/models/memory.py](../app/models/memory.py)：4 张严格租户隔离表（均启用 PostgreSQL `ENABLE/FORCE ROW LEVEL SECURITY` 与 `*_tenant_isolation` 策略）：`loom_memory_scope`、`loom_memory_item`、`loom_memory_evidence`、`loom_memory_job`（仅 `app/services/memory/` 与 `app/models/` 可访问）。`loom_memory_item` 单表内置强一致 `search_text` 与原生 `embedding vector` 列（含 `embedding_key`、`embedding_dim`、`embedding_revision`）。
- [app/services/memory/protocols.py](../app/services/memory/protocols.py)：纯叶子协议模块（零 `sqlalchemy`、`app.models`、`app.services` 依赖），定义 `MemoryIndexBackend`、`MemoryStoreBackend`、`MemoryJobQueueBackend`、`ScopeContainerAdapter`、`WritePolicyPlugin`、`MemoryExtractorBackend`（含主提炼器/索引/重排注册表与 Shadow Extractor 影子评测）、`MemoryRerankerBackend`（默认 `NoopReranker` + 硬超时回退）与 `MemoryModelResolver`。检索插件严禁返回正文，只返回 `(scope_id, item_id, revision, lexical_score, semantic_score, fused_score)` 引用元组。
- [app/services/memory/index_pg.py](../app/services/memory/index_pg.py)：默认同库检索插件。PostgreSQL 下通过 CTE 双路 RRF 直查 `loom_memory_item`（`pg_trgm` GIN 索引词法匹配 + `pgvector` HNSW 表达式余弦距离，语义路校验 `embedding_revision = revision`，`1 / (60 + rank)` 融合，仅回传 Top-K 引用）；未安装 `vector` 扩展或未配置嵌入模型时自动降级纯词法；非 PG 测试方言仅保留精简 `search_item_lexical_sqlite`。
- [app/services/memory/store_pg.py](../app/services/memory/store_pg.py)：主表读写、同事务同步维护 `search_text`（文本变更清空旧向量，遗忘/驳回/撤源清空 `search_text` 与向量列）、服务端 `kind`/`q` 过滤分页、幂等唯一写入入口、群审批成员行锁（`for_update=True`）+ 原子 CAS 乐观锁（412 / 409）与遗忘抑制墓碑。
- [app/services/memory/policy.py](../app/services/memory/policy.py)：五维容器适配器与可插拔 `WritePolicyPlugin` 链，负责范围授权计算、子代理只读继承与写入策略门禁。
- [app/services/memory/recall.py](../app/services/memory/recall.py)：基于 [app/core/context_budget.py](../app/core/context_budget.py) 估算预算的在线召回、回表二次核验（租户、范围、`active`、修订号、有效期、未抑制有效证据）与 `embedding_key` 漂移异步自愈补建。
- [app/services/memory/jobs.py](../app/services/memory/jobs.py)：后台提炼与索引作业认领执行（`claim_memory_extract_job`/`execute_memory_extract_job`、`claim_memory_index_job`/`execute_memory_index_job`），采用带版本/状态/有效证据守卫的条件 `UPDATE` 与 `rebuild_memory_index` 游标回填。
- [app/services/memory/service.py](../app/services/memory/service.py)：记忆域对外薄门面，汇总暴露 `store_pg.py`、`policy.py`、`recall.py`、`jobs.py` 的稳定业务接口与跨范围总览聚合。
- [app/services/memory/extractor.py](../app/services/memory/extractor.py)：基于平台模型目录默认槽位（`EMBEDDING`、`SUMMARY` 回退 `CHAT`、可选 `RERANK`）的生产模型解析器与主提炼器/重排解析；后台提炼与向量化统一走 `QoSLane.P2_BACKGROUND`。
- [app/services/memory/tool_source.py](../app/services/memory/tool_source.py) 与 [app/services/memory/hooks.py](../app/services/memory/hooks.py)：装配 `search_memory`（只读）与 `save_memory`（受策略门禁约束）工具、`build_memory_runtime_settings` 统一配置装配、`MemoryWireRequestEnricher`（仅向压缩后的出站请求副本注入记忆参考，绝不污染快照与历史）、强类型 `RunSourceRecord` 单次提炼监听、来源解析器（`space_message`、`run_message`、`run_steering`、`ask_user_answer`）以及消息撤回、项目/空间归档删除级联失效监听器。
- [app/api/v2/memories.py](../app/api/v2/memories.py) 与 [app/schemas/memory.py](../app/schemas/memory.py)：纯 `GET`/`POST` 薄路由与全中文 Schema 契约。`GET /api/v2/memories` 支持 `kind` 与 `q` 服务端过滤分页；`GET /api/v2/memories/overview` 以单批 SQL 零 N+1 聚合当前用户在当前租户下跨四维（个人、专职 Agent、未归档自有项目含项目内 Agent、未归档已加入协作空间）授权可见记忆范围的生效数、待审数、置顶数与四类分布（非零项排前；非管理员空间成员不暴露 `pending_review_count`）。

## 2. 五维权限与子代理只读继承

| 场景 | 可读范围 | 写入与审核规则 |
| --- | --- | --- |
| 个人会话 | `personal(U) + agent(U, A)` | 低风险偏好即时生效；业务事实或冲突修订进入 `pending_review`。 |
| 单人项目（默认） | `project(P) + project_agent(P, A) + personal(U) + agent(U, A)` | 写入严格留在 `project(P)` / `project_agent(P, A)`，绝不反向污染个人。 |
| 单人项目（`project_isolated`） | 仅 `project(P) + project_agent(P, A)` | 同上，阻断个人记忆流入。 |
| 多人协作空间 | 仅 `space(S)` 已发布 `active` | 提炼与显式保存均进 `pending_review`，由群主或管理员带 `If-Match` 审批发布。 |
| 子代理与自动化 | 按父运行授权容器维度 + 子代理自身专职 `agent_id` 计算（`A=1 -> A=12` 召回 `agent(U, 12)` / `project_agent(P, 12)`；隔离项目阻断个人） | 严格只读，禁止自动提炼与写入。 |

## 3. 在线预算与运维

- 召回预算经 [app/core/context_budget.py](../app/core/context_budget.py) 按模型上下文窗口动态比例计算（`MEMORY_RECALL_BUDGET_RATIO=0.05`，未知窗口回退 `MEMORY_DEFAULT_CONTEXT_WINDOW=32768`）。
- API（[app/main.py](../app/main.py)）与 Worker（[app/worker.py](../app/worker.py)）对称调用 `register_memory_plugins`，默认 `MEMORY_ENABLED=True`；Worker 挂载独立的 `memory_extract` 与 `memory_index` 作业池，与主对话 Run 池彻底隔离。
