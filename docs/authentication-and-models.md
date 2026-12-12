# 认证、授权与模型配置

[文档总览](README.md) · [项目首页](../README.md)

认证、用户、供应商与逻辑模型接口及 Schema 以 [app/api/v2/auth.py](../app/api/v2/auth.py)、[app/api/v2/users.py](../app/api/v2/users.py)、[app/api/v2/providers.py](../app/api/v2/providers.py)、[app/api/v2/models.py](../app/api/v2/models.py) 及 [app/schemas/](../app/schemas/)（在线 OpenAPI `/docs`）为唯一真相源；核心实现位于 [app/core/security.py](../app/core/security.py)、[app/services/auth/](../app/services/auth/) 与 [app/services/providers/](../app/services/providers/)。

## 1. 认证与权限隔离边界

- **双通道认证解耦**：
  - **浏览器同源会话**：`POST /api/v2/auth/sessions`（登录建立 HttpOnly + `SameSite=Strict` 刷新 Cookie，路径限定 `/api/v2/auth/sessions`，强制同源 `Origin` / `Sec-Fetch-Site` 校验）、`POST /api/v2/auth/sessions/current/refresh`（换发短期内存 Access Token）、`POST /api/v2/auth/sessions/current/logout`。
  - **程序化 API 令牌**：`POST /api/v2/auth/tokens`、`POST /api/v2/auth/tokens/refresh`（刷新令牌原子轮换）、`POST /api/v2/auth/tokens/current/revoke`。
  - **流式鉴权**：V2 原生 SSE 端点（`POST /api/v2/sessions/{session_id}/runs` 与 `GET /api/v2/runs/{run_id}/stream`）统一采用标准 `Authorization: Bearer <access_token>` 鉴权，并校验当前用户与会话未撤销。
- **角色与所有权隔离**：
  - 管理员负责用户管理（`/api/v2/users*`）、供应商连接、逻辑模型目录、多槽位默认模型、平台审计日志（`GET /api/v2/platform/audit-events`）与系统默认助手更新（`POST /api/v2/platform/default-agent/update`）。
  - 普通用户通过 `GET /api/v2/models?available_only=true` 获取已启用可用模型列表，并仅能读写本人拥有的 Agent、会话、Run、产物、自动化及本人或获显式共享的 MCP 连接 / 公开 Skill。所有读/写/下载接口均在服务端逐次复核当前所有权与启停状态。

## 2. 供应商网关与模型目录

- **原生 Pydantic AI 协议网关**：
  - 供应商连接名称唯一，支持 `openai_chat` 与 `openai_responses` 两种开放协议通道（兼容 OpenAI、DeepSeek、vLLM、SGLang、MindIE、TEI 等云端与内网服务），支持 `none` / `bearer` / `api_key_header` / `static_headers` / `oauth2_client_credentials` / `hmac_ak_sk` 认证方式；密钥与敏感请求头经 Fernet 加密落库（[app/core/credentials.py](../app/core/credentials.py)），响应与日志永不回传明文。
  - [app/services/providers/gateway.py](../app/services/providers/gateway.py) 中的 `GatewayModel` 直接委托原生 `OpenAIChatModel` / `OpenAIResponsesModel` 与 `OpenAIEmbeddingModel`（并统一封装 Rerank 调用），配合 [app/core/concurrency.py](../app/core/concurrency.py) 的 `DistributedConcurrencyLimiter`、三段超时（建连/首字/流空闲）、跨实例半开熔断与 `fallback_model_ids` 自动故障转移。
- **模型模态与直接能力配置**：
  - 逻辑模型按 `chat`、`embedding`、`rerank` 模态组织，并支持通过 `GET /api/v2/models/defaults` 与 `POST /api/v2/models/defaults/update` 维护多槽位系统默认绑定。
  - 模型能力（如 `text`、`streaming`、`tools`、`structured_output`、`vision`、`reasoning`、`embedding`、`rerank`）在创建（`POST /api/v2/models`）、批量导入（`POST /api/v2/models/batch-import`）或更新（`POST /api/v2/models/{model_id}/update`）时通过 `capabilities` 字段直接配置（未显式传入时按模态赋予合理默认值）。
- **轻量连通性探活**：
  - [app/services/providers/probe.py](../app/services/providers/probe.py) 采用零后台队列、零合成能力矩阵的轻量探活设计：
    - `POST /api/v2/providers/{provider_id}/test` 与 `POST /api/v2/providers/{provider_id}/discover-models` 通过 `GET /models` 校验供应商连通性与拉取模型列表；
    - `POST /api/v2/models/{model_id}/probes` 执行单次最小连通性测试（Chat 发送 `"Hi"` ping、Embedding 发送单条文本、Rerank 发送单条文档）并直接返回 `ModelTestOut`，同步更新模型探活状态与嵌入维度。
