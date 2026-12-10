# 认证、授权与模型配置

[文档总览](README.md) · [项目首页](../README.md)

认证、用户、供应商与模型接口及请求/响应模型以 [app/api/v2/auth.py](../app/api/v2/auth.py)、[app/api/v2/users.py](../app/api/v2/users.py)、[app/api/v2/providers.py](../app/api/v2/providers.py)、[app/api/v2/models.py](../app/api/v2/models.py) 及 [app/schemas/](../app/schemas/)（在线 OpenAPI `/docs`）为唯一真相源；核心安全与供应商适配实现位于 [app/core/security.py](../app/core/security.py)、[app/services/auth/](../app/services/auth/) 与 [app/services/providers/](../app/services/providers/)。

## 认证与会话边界

- **同源认证模型**：浏览器工作台通过 HttpOnly Refresh Cookie 续期，短期 Access Token 仅保存在前端内存中（不落 `localStorage`）；SSE 观察流使用短期 HttpOnly、`SameSite=Strict`、限定 Run 路径的流式 Cookie，不通过 URL 查询串传递长期令牌。
- **角色与资源隔离**：管理员负责用户、供应商连接、模型目录与平台级监控；普通用户仅可访问 `GET /api/v1/models/available` 获取已启用模型候选，并管理本人资源或获显式共享的 Agent / MCP 连接。所有写操作与下载均在服务端逐次复核当前所有权与启停状态。

## 供应商与模型能力边界

- **内网推理网关与凭据加密**：供应商名称唯一，支持 `openai_compatible`、`vllm`、`sglang`、`mindie`、`tei`、`paddleocr` 等内网推理通道与 `none`/`bearer`/`api_key_header`/`static_headers`/`oauth2_client_credentials`/`hmac_ak_sk` 认证，密钥与敏感头经 Fernet 加密存储（原语见 [app/core/credentials.py](../app/core/credentials.py)），接口响应与日志永不回传明文；核心网关、方言与目录服务位于 [app/services/providers/gateway.py](../app/services/providers/gateway.py)、[app/services/providers/dialects.py](../app/services/providers/dialects.py) 与 [app/services/providers/catalog.py](../app/services/providers/catalog.py)。
- **模型模态、节点副本池与能力探测**：逻辑模型按 `chat`、`embedding`、`rerank`、`ocr` 模态组织并可挂载多个物理副本节点（`yp_model_endpoint`）参与一致性哈希与优先级故障转移；模型声明的 `text`、`streaming`、`tools`、`structured_output`、`vision` 能力需经 [app/services/providers/probe.py](../app/services/providers/probe.py) 真实探测验证后记录至 `verified_capabilities`，前端页面与校验入口见 [模型目录页面约定](web-model-catalog-page.md#一键验证已声明能力)。
