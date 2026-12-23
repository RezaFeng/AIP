# 模型网关与供应商韧性

[文档总览](README.md) · [架构总览](architecture.md) · [推理循环与上下文预算](harness.md)

接了多家模型供应商之后，常见问题有三个：后台批量提炼记忆把在线对话的并发额度吃光了；上游偶发抖动时流式输出重试到一半把同一句话吐了两遍；管理员换掉泄露的 API Key 后，旧连接池还在继续发请求。Loom 把供应商管理、流量分级、连接池复用和故障转移收口在同一个网关层里。

## 一次模型请求怎么发出去

```mermaid
flowchart LR
    REQ["业务请求 (对话 / 记忆 / 路由)"] --> SLOT["选模型槽位与备用目标"]
    SLOT --> WIN["确定实际窗口与能力"]
    WIN --> LANE["划分车道: 交互 / 自动化 / 后台"]
    LANE --> LIMIT["Redis 跨实例并发限流"]
    LIMIT --> HEALTH["检查熔断健康状态"]
    HEALTH --> POOL["借用引用计数连接池"]
    POOL --> UP["上游模型接口"]
```

- **四类逻辑槽位**：平台区分对话（`CHAT`）、摘要（`SUMMARY`）、向量（`EMBEDDING`）和重排（`RERANK`）四个默认槽位。停用或删除供应商、模型前，可以先查引用清单并把关联配置原子迁到新模型。
- **窗口与能力判定**：按“目录显式声明 → 上游探测结果 → 内置标准目录 → 未知基线 `32,768` tokens”的顺序确定上下文窗口和最大输出，统一适配 OpenAI Chat Completions、Responses、Embedding 与 Rerank 协议。
- **快慢车道隔离**：在线交互走 `P0_INTERACTIVE`，自动化任务走 `P1_AUTOMATION`，记忆提炼和向量化走 `P2_BACKGROUND`，避免后台任务高峰拖慢真人对话。

## 首包前重试，首包后不重放

```mermaid
stateDiagram-v2
    [*] --> 申请并发槽位
    申请并发槽位 --> 发起请求: "记录单次尝试耗时"
    发起请求 --> 退避重试: "首包前遇网络错 / 429 / 5xx"
    退避重试 --> 发起请求: "未超重试次数"
    退避重试 --> 切换备用模型: "当前目标耗尽或熔断"
    切换备用模型 --> 申请并发槽位
    发起请求 --> 流式输出: "收到首个响应块 (记录 TTFT)"
    流式输出 --> 完成: "正常结束并统计 Token"
    流式输出 --> 显式报错: "首包后连接中断 (不静默重放)"
```

在收到第一个有效响应块之前，遇到网络波动或上游临时错误会退避重试，甚至切到备用目标；一旦已经开始往外吐字，中途断流会直接报错，不会偷偷重放造成重复拼接。

底层 HTTP 客户端按传输配置、凭据指纹和版本号做引用计数复用。普通参数修改会等在途流跑完再关闭旧连接；遇到密钥轮换、撤销或供应商停用，则通过 Redis 广播立即中止受影响的在途请求。

## 源码与配置速查

- 路由：[app/api/v2/providers.py](../app/api/v2/providers.py)、[app/api/v2/models.py](../app/api/v2/models.py)
- 网关模块：[app/services/providers/](../app/services/providers/)（`catalog.py`、`availability.py`、`dialects.py`、`gateway.py`、`client_pool.py`、`resilience.py`、`probe.py`、`auth.py`）
- 并发限流与车道：[app/core/concurrency.py](../app/core/concurrency.py)
- 主要表：`loom_provider_connection`、`loom_model_catalog`、`loom_model_default_slot`
- 常用配置：`MODEL_RETRY_MAX_ATTEMPTS`、`MODEL_RETRY_DELAY_SECONDS`、`AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS`、`AGENT_MAX_MODEL_TIMEOUT_SECONDS`（`3600`）
