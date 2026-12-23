# 文件存储与附件

[文档总览](README.md) · [项目首页](../README.md)

私有文件上传、元数据查询、流式下载与删除接口以 [app/api/v2/artifacts.py](../app/api/v2/artifacts.py) 和 [app/schemas/artifact.py](../app/schemas/artifact.py) 为唯一真相源；6 个平铺领域模块位于 [app/services/artifacts/](../app/services/artifacts/)（`blob.py`、`codecs.py`、`derived.py`、`access.py`、`store.py`、`context.py`），存储参数定义见 [app/core/config.py](../app/core/config.py)。

```mermaid
sequenceDiagram
    participant C as "客户端 (nashu-aip / API)"
    participant A as "FastAPI (app/api/v2/artifacts.py)"
    participant DB as "PostgreSQL (配额锁与元数据)"
    participant S3 as "纯 S3 对象存储"
    participant W as "Worker / 沙箱"

    C->>A: "POST /api/v2/artifacts/uploads/init"
    A->>DB: "advisory lock 占位配额并写入 PENDING"
    A-->>C: "201 upload_url (SigV4 PUT 预签名)"
    C->>S3: "HTTP PUT 字节流直传"
    C->>A: "POST /api/v2/artifacts/uploads/{id}/complete"
    A->>S3: "HeadObject + 64 KiB 流式下载至 /tmp"
    A->>DB: "校验 SHA-256 与魔数通过后原子转正 READY"
    W->>S3: "按需只读水合至 /input/ 或读取 BinaryContent"
    W->>S3: "present_files / /workspace/output/ 幂等发布交付物"
    W->>DB: "写入 READY 记录与 ARTIFACT_PUBLISHED 事件"
```

## 1. 纯 S3 私有对象存储、预签名两阶段直传与配额契约

- **100% 纯 S3 对象存储（零本地持久化盘）**：[app/services/artifacts/blob.py](../app/services/artifacts/blob.py) 统一基于进程级池化 `boto3` 客户端（显式启用 SigV4 与 path-style 寻址）直连 S3 兼容对象存储（`docker/docker-compose.yml` 默认内置 Apache 2.0 协议的 **RustFS** `rustfs/rustfs:latest`，提供 `9000` S3 API 与 `9001` Web 控制台；生产可直接通过 `.env` 切换为企业外部 Ceph RGW / 华为云 OBS / 阿里云 OSS 等 S3 兼容服务）。所有文件正文按命名空间（`artifacts`、`sandbox_snapshots`）与随机 32 位十六进制 `storage_key` 存放，绝不按用户文件名建目录，也不把二进制正文写入消息表或 SSE。
- **S3 预签名两阶段直传（`init` → `PUT` → `complete`）**：
  1. `POST /api/v2/artifacts/uploads/init`（`201`）：校验文件名/扩展名、单文件大小上限与所有者配额（PostgreSQL `pg_advisory_xact_lock` 串行扣减占位），写入 `UPLOAD/PENDING` 占位记录并返回短期 SigV4 预签名直传地址（`upload_url`、`method: "PUT"`、`headers`、`expires_at`、`max_bytes`）。预签名有效期由 `ARTIFACT_UPLOAD_PRESIGN_TTL_SECONDS` 控制（默认 900 秒），对外域名由 `ARTIFACT_S3_PUBLIC_ENDPOINT_URL` 控制（留空时回退当前请求 origin 或内部 endpoint）。
  2. 客户端携带返回 `headers` 直接向 `upload_url` 发起 `PUT` 直传字节流至对象存储，彻底绕开 API 进程内存与反向代理请求体瓶颈，天然适配多实例水平扩容。
  3. `POST /api/v2/artifacts/uploads/{artifact_id}/complete`（`200`）：执行 `HeadObject` 检查并按 64 KiB 流式下载至容器 `/tmp` 磁盘卷计算 SHA-256 与魔数/格式深度校验（完成后在 `finally` 中立即删除临时文件）。校验通过后原子转正为 `READY`（幂等重复调用直接返回已就绪元数据）；若校验失败（坏魔数、空文件、实际大小越限或配额不足），自动标记记录为 `DELETED` 并删除 S3 未提交对象。
  4. 项目工作区与协作空间均复用上述私有上传链路，上传就绪后再通过 `POST /api/v2/projects/{project_id}/files` 或 `POST /api/v2/spaces/{space_id}/files` 批量绑定 `artifact_ids`（单次上限 `MAX_UPLOAD_FILES = 20`）。
- **自动建桶与 Bucket CORS 自动配置**：`ensure_s3_bucket` 与 `ensure_s3_bucket_cors` 在容器启动预检（`docker/preflight.py`）时幂等检查并自动创建配置的 `ARTIFACT_S3_BUCKET`，同时按 `ALLOW_ORIGINS` 幂等下发桶级 CORS 规则（允许 `PUT` / `GET` / `HEAD`、放行全部请求头并暴露 `ETag` 响应头，缓存 3600 秒；若外部托管 S3 不支持或无权配置 CORS 则记录告警不阻断启动）。
- **L1 派生缓存与单次流式读取**：[app/services/artifacts/derived.py](../app/services/artifacts/derived.py) 维护进程内字节预算 LRU（L1）：未命中时经单次流式 `read_blob`（256 KiB 分块边读边校验大小与 SHA-256 并缓存 ETag）读取，命中前经 `verify_blob_integrity`（S3 `HeadObject` ETag 快路径）检出同长篡改。
- **配额与过期回收（SSOT）**：单次附件/绑定文件数上限统一由 `MAX_UPLOAD_FILES = 20` 定义并通过 `GET /api/v2/platform/runtime-limits` 下发；按所有者强校验普通文档单文件上限（`ARTIFACT_UPLOAD_MAX_BYTES`，默认 100 MiB）、图片单文件上限（`ARTIFACT_IMAGE_UPLOAD_MAX_BYTES`，默认 20 MiB）、累计容量配额（`ARTIFACT_OWNER_MAX_BYTES`，默认 10 GiB）、文件数配额（`ARTIFACT_OWNER_MAX_FILES`，默认 5000）与保留期（`ARTIFACT_RETENTION_DAYS`，默认 30 天）。独立 Worker 定时运维任务 `prune_artifacts` 既回收到期正式文件与各命名空间孤儿对象，也自动清理超时未完成的 `UPLOAD/PENDING` 占位记录及其 S3 残留对象。
- **授权流式读取**：
  - `GET /api/v2/artifacts/{artifact_id}/content` 逐次复核所有权、状态与有效期，支持 `Range`（`206 Partial Content`）、`ETag`（`304 Not Modified`）与 `disposition=attachment|inline`，响应设置 `X-Content-Type-Options: nosniff` 与 `Cache-Control: private, no-cache`；仅 `SAFE_INLINE_MEDIA_TYPES`（PDF/安全图片/纯文本/JSON/YAML/CSV）允许 `inline`，`.html`/`.svg`/压缩包与未知二进制一律强制降级为 `attachment` 防止存储型 XSS。
  - **格式准入与分层校验**：上传采用“高危可执行黑名单（`BLOCKED_FILE_EXTENSIONS`）+ 分层校验”策略，放行 `.zip`、`.tar.gz`、`.7z`、老版 Office（`.doc`/`.xls`/`.ppt`/`.wps`）、代码（`.py`/`.sql`/`.html`/`.js`/`.ts`）与数据文件（`.parquet`/`.sqlite`/`.log`）；其中 `.zip` 执行零解压中央目录安全校验（防 Zip Bomb 与 `..` 路径穿越），非纯文本/压缩包文件自动跳过宿主机内联解析并只读挂载至沙箱 `/input/` 供工具按需处理。
  - 后端专注原始字节流分发，办公文档等可视化预览由独立前端 `nashu-aip` 基于原始字节流在客户端渲染。

## 2. 多模态上下文与办公文档解析

- **原生 `BinaryContent` 图片输入**：支持视觉的模型对话中，上传图片经 [app/services/artifacts/derived.py](../app/services/artifacts/derived.py) 与 [app/services/artifacts/context.py](../app/services/artifacts/context.py) 规范化后，直接作为 Pydantic AI 原生 `BinaryContent` 块注入模型消息。
- **Office 与 PDF 文本提取**：[app/services/artifacts/codecs.py](../app/services/artifacts/codecs.py) 支持对 TXT、Markdown、CSV、JSON、PDF、DOCX、XLSX 与 PPTX 附件提取结构化文本进入模型上下文（受 `ATTACHMENT_CONTEXT_MAX_BYTES` 预算控制）；其中 `.pptx` 会提取页码、正文、表格与演讲者备注，自动跳过隐藏幻灯片，无文本层扫描版 PDF 会给出明确提示以便结合代码沙箱或视觉能力处理。
- **沙箱只读挂载**：本轮附件与授权历史文件在需要时自动按内容只读水合至沙箱 `/input/` 目录，供 `FileSystem`、`execute_python` 与 `run_command` 直接读取分析。

## 3. 交付物自动发布与关联查询

- **`present_files` 显式发布与 `/workspace/output/` 自动发布**：当启用了可写会话沙箱时，[app/services/tools/builtin/workspace.py](../app/services/tools/builtin/workspace.py) 提供同一套幂等发布内核（`_publish_single_workspace_file` -> `stage_generated_artifact_from_path`）的两种互补触发方式：模型可随时调用 `present_files` 立即发布 `/workspace/` 内任意路径的最终交付物（即时反馈校验错误供自愈），也可直接将报告、表格、图表或源码写入 `/workspace/output/`，由运行完成前的 `publish_workspace_output_deliverables` 兜底扫描发布为 `ArtifactState.READY` 正式交付物（写入 `ARTIFACT_PUBLISHED` 事件，触发 SSE `y-point.resource` / `y-point.subagent-resource` 通知前端刷新文件列表；同一轮内已发布文件按 `(run_id, publication_key, sha256)` 自动幂等去重）。
- **子代理超长输出无损落盘**：委派子代理产出超过 16,000 字符的最终回答时，[app/services/sessions/delegation.py](../app/services/sessions/delegation.py) 通过 `save_deliverable_text` 自动将其无损持久化为 `READY` 正式交付物。
- **消息关联与统一查询**：上传附件通过 `yp_agent_message_attachment` 关联用户消息并标记 `included_in_context`；交付物关联助手消息并附带同轮 `context_artifact_ids`，可通过 `GET /api/v2/runs/{run_id}/artifacts`（支持 `include_children=true`）与 `GET /api/v2/sessions/{session_id}/files` 统一查询。
