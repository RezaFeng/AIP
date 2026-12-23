# 模型网关与供应商韧性

[文档总览](README.md) · [总体架构](architecture.md) · [纯推理 Harness](harness.md)

模型网关域（[app/services/providers/](../app/services/providers/)）统一托管供应商连接、逻辑模型目录、多槽位默认绑定、能力解析、三车道 QoS 自适应背压、连接池引用计数与故障转移。HTTP 入口见 [app/api/v2/providers.py](../app/api/v2/providers.py) 与 [app/api/v2/models.py](../app/api/v2/models.py)。

## 模型解析与出站网关流水线

```mermaid
flowchart LR
    REQ["Run / 记忆 / 路由请求"] --> SLOT["默认槽位与目标链 (resolve_model_targets)"]
    SLOT --> CAP["能力与窗口解析 (DECLARED > PROBED > STANDARD_CATALOG > UNKNOWN_FALLBACK)"]
    CAP --> QOS["三车道 QoS (P0_INTERACTIVE / P1_AUTOMATION / P2_BACKGROUND)"]
    QOS --> LIM["Redis 分布式并发限流 (concurrency.py)"]
    LIM --> RES["健康熔断状态 (ModelResilienceRegistry)"]
    RES --> POOL["引用计数连接池 (ProviderClientPool + ProviderHttpxAuth)"]
    POOL --> UP["OpenAI Chat / Responses / Embedding / Rerank"]
```

- **四类逻辑槽位与引用安全停用**：[app/services/providers/catalog.py](../app/services/providers/catalog.py) 与 [app/services/providers/availability.py](../app/services/providers/availability.py) 维护对话（`CHAT`）、摘要（`SUMMARY`）、向量（`EMBEDDING`）与重排（`RERANK`）默认槽位。停用或删除供应商/模型前可经 `/references` 盘点引用并支持原子迁移替换。
- **能力与上下文窗口解析**：[app/services/providers/dialects.py](../app/services/providers/dialects.py) 按目录显式声明、上游探针探测、内置标准目录与未知基线（`32,768` tokens）四级优先级确定 `effective_context_window` 与 `max_output_tokens`，并统一适配 OpenAI Chat Completions、Responses、Embedding 与 Rerank 协议方言。
- **三车道 QoS 隔离**：[app/core/concurrency.py](../app/core/concurrency.py) 定义 `P0_INTERACTIVE`、`P1_AUTOMATION` 与 `P2_BACKGROUND` 车道，确保后台记忆提炼、向量化或自动化并发高峰不会挤占在线交互对话配额。
- **轻量探活与凭据签名**：[app/services/providers/probe.py](../app/services/providers/probe.py) 与 [app/services/providers/auth.py](../app/services/providers/auth.py) 提供供应商连通性测试、远端模型发现及可插拔 `ProviderHttpxAuth` 出站鉴权（支持自定义 HMAC 签名钩子）。

## 首包前重试与连接池生命周期

```mermaid
stateDiagram-v2
    [*] --> AcquiringSlot: "申请 TargetSlotGuard"
    AcquiringSlot --> PreFirstChunk: "建立请求 / 流连接 (loom.model.attempt)"
    PreFirstChunk --> RetryBackoff: "首包前连接/5xx/429 错误"
    RetryBackoff --> PreFirstChunk: "未超重试次数与窗口"
    RetryBackoff --> FailoverTarget: "当前目标耗尽或熔断打开"
    FailoverTarget --> AcquiringSlot: "切换备用 ModelTarget"
    PreFirstChunk --> Streaming: "收到首包 (TTFT 记录)"
    Streaming --> Done: "正常完成并结算分项 Token"
    Streaming --> FailClosed: "首包后中断 (禁止静默重放)"
    Done --> [*]
    FailClosed --> [*]
```

- **严格首包边界**：[app/services/providers/resilience.py](../app/services/providers/resilience.py) 的 `invoke_with_provider_retry` 与 [app/services/providers/gateway.py](../app/services/providers/gateway.py) 的 `GatewayStreamedResponse` 仅在收到首个有效响应块前执行退避重试或备用模型故障转移；一旦首包已下发给调用方，流中断一律显式失败（fail-closed），避免重复吐字或语义拼接错乱。
- **引用计数排空与密钥撤销即断**：[app/services/providers/client_pool.py](../app/services/providers/client_pool.py) 按 `(TransportProfile, credential_fingerprint, version)` 复用底层 `httpx.AsyncClient` 并跟踪活跃引用计数。普通配置更新排空在途流后再关闭旧连接；密钥轮换、撤销或供应商停用通过 Redis 广播 `notify_provider_invalidation` 立即中止受影响连接上的在途调用。
- **可观测性**：网关单次尝试通过 `loom.model.attempt` Span 与原生 `chat <model>` 属性输出 TTFT（`gen_ai.response.time_to_first_chunk`）与 `reported_detailed_usage` 分项 Token 用量。
