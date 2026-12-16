# 多租户五维长期记忆（Memory）

[文档总览](README.md) · [系统边界](architecture.md) · [配置与运行限额](configuration.md)

记忆域（`app/services/memory/`）以**强租户隔离、五维授权边界、可拔插检索/提炼/重排、回表核验出站**为核心原则，服务个人对话、单人项目、多人协作空间以及受限只读子代理与自动化。

## 1. 模块边界与可拔插协议

- [app/models/memory.py](../app/models/memory.py)：5 张严格租户隔离表（均启用 PostgreSQL `ENABLE/FORCE ROW LEVEL SECURITY` 与 `*_tenant_isolation` 策略）：`yp_memory_scope`、`yp_memory_item`、`yp_memory_evidence`、`yp_memory_job`、`yp_memory_projection`（仅 `app/services/memory/` 与 `app/models/` 可访问）。
- [app/services/memory/protocols.py](../app/services/memory/protocols.py)：纯叶子协议模块（零 `sqlalchemy`、`app.models`、`app.services` 依赖），定义 `MemoryIndexBackend`、`MemoryExtractorBackend`（含 Shadow Extractor 影子评测）、`MemoryRerankerBackend`（默认 `NoopReranker` + 硬超时回退）与 `MemoryModelResolver`。检索插件严禁返回正文，只返回 `(scope_id, item_id, revision, lexical_score, semantic_score, fused_score)` 引用元组。
- [app/services/memory/index_pg.py](../app/services/memory/index_pg.py)：默认同库检索插件。PostgreSQL 下采用真 SQL CTE 双路 RRF（`pg_trgm` `word_similarity` + 中文二元组/子串命中 + `pgvector` 余弦距离，`1 / (60 + rank)` 融合，仅回传 Top-K 引用，无 `MAX_SCAN_ROWS` 硬截断）；未安装 `vector` 扩展或未配置嵌入模型时自动降级纯词法；SQLite 下提供 `SqliteLexicalMemoryIndex`。
- [app/services/memory/service.py](../app/services/memory/service.py)：五维权限矩阵、回表二次核验（租户、范围、`active`、修订号、有效期、未抑制有效证据）、唯一写入入口（幂等键与摘要校验、策略门禁、冲突转待审修订行）、群审批成员行锁（`for_update=True`）+ 原子 CAS 乐观锁（412 / 409）、遗忘抑制墓碑与后台作业（`claim_memory_extract_job`/`execute_memory_extract_job`、`claim_memory_index_job`/`execute_memory_index_job`）。
- [app/services/memory/extractor.py](../app/services/memory/extractor.py)：基于平台模型目录默认槽位（`EMBEDDING`、`SUMMARY` 回退 `CHAT`、可选 `RERANK`）的生产模型解析器；后台提炼与向量化统一走 `QoSLane.P2_BACKGROUND`。
- [app/services/memory/tool_source.py](../app/services/memory/tool_source.py) 与 [app/services/memory/hooks.py](../app/services/memory/hooks.py)：装配 `search_memory`（只读）与 `save_memory`（受策略门禁约束）工具、`MemoryWireRequestEnricher`（仅向压缩后的出站请求副本注入记忆参考，绝不污染快照与历史）、`RunSourceExtractionListener`、来源解析器（`space_message`、`session_message`）以及消息撤回、项目/空间归档删除级联失效监听器。
- [app/api/v2/memories.py](../app/api/v2/memories.py) 与 [app/schemas/memory.py](../app/schemas/memory.py)：纯 `GET`/`POST` 薄路由与全中文 Schema 契约。`GET /api/v2/memories/overview` 以单批 SQL 零 N+1 聚合当前用户在当前租户下跨四维（个人、专职 Agent、未归档自有项目含项目内 Agent、未归档已加入协作空间）授权可见记忆范围的生效数、待审数、置顶数与四类分布（非零项排前；非管理员空间成员不暴露 `pending_review_count`）。

## 2. 五维权限与子代理只读继承

| 场景 | 可读范围 | 写入与审核规则 |
| --- | --- | --- |
| 个人会话 | `personal(U) + agent(U, A)` | 低风险偏好即时生效；业务事实或冲突修订进入 `pending_review`。 |
| 单人项目（默认） | `project(P) + project_agent(P, A) + personal(U) + agent(U, A)` | 写入严格留在 `project(P)` / `project_agent(P, A)`，绝不反向污染个人。 |
| 单人项目（`project_isolated`） | 仅 `project(P) + project_agent(P, A)` | 同上，阻断个人记忆流入。 |
| 多人协作空间 | 仅 `space(S)` 已发布 `active` | 提炼与显式保存均进 `pending_review`，由群主或管理员带 `If-Match` 审批发布。 |
| 子代理与自动化 | 按父运行授权容器维度 + 子代理自身专职 `agent_id` 计算（`A=1 -> A=12` 召回 `agent(U, 12)` / `project_agent(P, 12)`；隔离项目阻断个人） | 严格只读，禁止自动提炼与写入。 |

## 3. 在线预算与运维

- 召回预算经 [app/core/context_budget.py](../app/core/context_budget.py) 按模型上下文窗口动态比例计算（`MEMORY_RECALL_BUDGET_RATIO=0.05`，未知窗口回退 `MEMORY_DEFAULT_CONTEXT_WINDOW=8192`），无固定 800 Token 硬截断上限。
- API（[app/main.py](../app/main.py)）与 Worker（[app/worker.py](../app/worker.py)）对称调用 `register_memory_plugins`，默认 `MEMORY_ENABLED=True`；Worker 挂载独立的 `memory_extract` 与 `memory_index` 作业池，与主对话 Run 池彻底隔离。
