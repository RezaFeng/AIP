# 长期记忆

[文档总览](README.md) · [架构总览](architecture.md) · [配置与限额](configuration.md)

让 Agent 记住用户偏好和团队事实，最常见的翻车点有两个：一是群聊里的结论、私人项目的背景和个人习惯混在一起串味；二是检索出来的内容已经过期、被驳回甚至被用户遗忘，却因为索引延迟又被塞进模型上下文。Loom 按五维范围强隔离记忆，并在真正交给模型前回表复核每一条状态和证据。

```mermaid
flowchart LR
    SRC["对话 / 引导 / 提问回答 / 群消息"] --> EXT["后台提炼池 (低优车道)"]
    EXT --> POL["写入策略: 低风险生效 / 冲突待审"]
    POL --> TBL["loom_memory_item (文本与向量同表)"]
    TBL --> IDX["后台向量化 (pg_trgm + pgvector HNSW)"]
    IDX --> RRF["双路 RRF 检索 (只返引用 ID)"]
    RRF --> VER["回表核验: 租户 / 状态 / 修订号 / 证据"]
    VER --> INJ["仅注入本次请求副本 (预算 5%)"]
```

## 五维范围与读写规则

| 场景 | 能读哪些记忆 | 写入与审批 |
| --- | --- | --- |
| 个人会话 | 个人 + 当前专职 Agent | 低风险偏好直接生效；业务事实或冲突修订进待审 |
| 单人项目（默认） | 项目 + 项目内 Agent + 个人 + Agent | 写入只进项目，不反写个人 |
| 单人项目（隔离模式） | 仅项目 + 项目内 Agent | 同上，阻断个人记忆流入 |
| 多人协作空间 | 仅群内已发布的生效记忆 | 提炼和显式保存都进待审，由群主/管理员带 `If-Match` 审批 |
| 子代理与自动化 | 按父运行容器和子代理自身身份计算 | 只读，不自动提炼也不写入 |

## 检索与一致性怎么保证

- **单表强一致存储**：`loom_memory_item` 同时存 `search_text` 和原生 `embedding vector` 列（带 `embedding_key`、`embedding_dim`、`embedding_revision`）。修改正文会清空旧向量；遗忘、驳回或撤回来源时会立刻清空文本和向量，并写抑制墓碑防止重复提炼回来。
- **双路混合召回**：PostgreSQL 下用 CTE 把词法匹配（`pg_trgm` GIN）和向量余弦距离（`pgvector` HNSW）做 RRF 融合（要求 `embedding_revision = revision`）。没装 `vector` 扩展或没配嵌入模型时自动降级纯词法。
- **只返引用、回表核验**：检索插件严禁直接返回正文，拿到候选引用后回表复核租户、范围、`active` 状态、修订号、有效期和未撤销证据，再按上下文窗口的 `5%` 预算（未知窗口默认 `32,768`）装进本次出站副本。
- **后台独立隔离**：提炼和向量化跑在独立的 Worker 作业池上，模型调用走 `P2_BACKGROUND` 车道，不会影响在线聊天。

## 源码与配置速查

- 路由：[app/api/v2/memories.py](../app/api/v2/memories.py)（含列表 `kind`/`q` 过滤分页与单批 SQL `/overview` 总览）
- 领域服务：[app/services/memory/](../app/services/memory/)（`protocols.py`、`store_pg.py`、`index_pg.py`、`policy.py`、`recall.py`、`jobs.py`、`extractor.py`、`tool_source.py`、`hooks.py`、`service.py`）
- 主要表：`loom_memory_scope`、`loom_memory_item`、`loom_memory_evidence`、`loom_memory_job`（均启用 PG 行级隔离）
- 常用配置：`MEMORY_ENABLED`（`True`）、`MEMORY_RECALL_BUDGET_RATIO`（`0.05`）、`MEMORY_DEFAULT_CONTEXT_WINDOW`（`32768`）、`MEMORY_RERANK_ENABLED`（`False`）、`MEMORY_EXTRACT_CONCURRENCY`（`2`）、`MEMORY_INDEX_CONCURRENCY`（`2`）
