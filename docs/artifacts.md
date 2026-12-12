# 文件存储与附件

[文档总览](README.md) · [项目首页](../README.md)

私有文件上传、元数据查询、流式下载、分段切片读取与删除接口以 [app/api/v2/artifacts.py](../app/api/v2/artifacts.py) 和 [app/schemas/artifact.py](../app/schemas/artifact.py) 为唯一真相源；6 个平铺领域模块位于 [app/services/artifacts/](../app/services/artifacts/)（`blob.py`、`codecs.py`、`derived.py`、`access.py`、`store.py`、`context.py`），存储参数定义见 [app/core/config.py](../app/core/config.py)。

## 1. 纯 S3 私有对象存储、配额与下载契约

- **100% 纯 S3 对象存储（零本地持久化盘）**：[app/services/artifacts/blob.py](../app/services/artifacts/blob.py) 统一基于进程级池化 `boto3` 客户端直连 S3 兼容对象存储（`docker/docker-compose.yml` 默认内置 Apache 2.0 协议的 **RustFS** `rustfs/rustfs:latest`，提供 `9000` S3 API 与 `9001` Web 控制台；生产可直接通过 `.env` 切换为企业外部 Ceph RGW / 华为云 OBS / 阿里云 OSS 等 S3 兼容服务）。所有文件正文按命名空间（`artifacts`、`sandbox_snapshots`、`derived`）与随机 32 位十六进制 `storage_key` 存放，绝不按用户文件名建目录，也不把二进制正文写入消息表或 SSE；流式上传仅在 `/tmp` 短期暂存校验，上传 S3 后在 `finally` 中立即清理。
- **自动建桶与跨实例共享**：`ensure_s3_bucket` 在容器启动预检（`docker/preflight.py`）时幂等检查并自动创建配置的 `ARTIFACT_S3_BUCKET`，确保全新 RustFS 容器开箱即用，同时消除 API 与多 Worker 节点间的本地卷同步难题，彻底支持水平扩容。
- **L1/L2 派生缓存**：[app/services/artifacts/derived.py](../app/services/artifacts/derived.py) 维护进程内字节预算 LRU（L1）与 S3 `derived/` 命名空间内容寻址缓存（L2 CAS），并在每次命中前基于 S3 `HeadObject` ETag 缓存快路径执行完整性防篡改核验。
- **配额与过期回收**：按所有者强校验单文件上传上限（`ARTIFACT_UPLOAD_MAX_BYTES`，默认 20 MiB）、累计容量配额（`ARTIFACT_OWNER_MAX_BYTES`，默认 1 GiB）、文件数配额（`ARTIFACT_OWNER_MAX_FILES`，默认 1000）与保留期（`ARTIFACT_RETENTION_DAYS`，默认 30 天）；PostgreSQL 侧使用事务级咨询锁（`pg_advisory_xact_lock`）序列化同用户配额扣减，独立 Worker 定时运维任务分页扫描 S3 清理到期文件与各命名空间孤儿对象。
- **授权流式读取与文本切片**：
  - `GET /api/v2/artifacts/{artifact_id}/content` 逐次复核所有权、状态与有效期，支持 `Range`（`206 Partial Content`）、`ETag`（`304 Not Modified`）与 `disposition=attachment|inline`，响应设置 `X-Content-Type-Options: nosniff` 与 `Cache-Control: private, no-cache`。
  - `GET /api/v2/artifacts/{artifact_id}/slices` 提供 UTF-8 文本与 JSON 文件的分段切片读取（`Cache-Control: private, no-store`）。
  - 后端专注原始字节流分发与文本切片，办公文档等可视化预览由独立前端 `nashu-aip` 基于原始字节流在客户端渲染。

## 2. 多模态上下文与办公文档解析

- **原生 `BinaryContent` 图片输入**：支持视觉的模型对话中，上传图片经 [app/services/artifacts/derived.py](../app/services/artifacts/derived.py) 与 [app/services/artifacts/context.py](../app/services/artifacts/context.py) 规范化后，直接作为 Pydantic AI 原生 `BinaryContent` 块注入模型消息。
- **Office 与 PDF 文本提取**：[app/services/artifacts/codecs.py](../app/services/artifacts/codecs.py) 支持对 TXT、Markdown、CSV、JSON、PDF、DOCX、XLSX 与 PPTX 附件提取结构化文本进入模型上下文（受 `ATTACHMENT_CONTEXT_MAX_BYTES` 预算控制）；其中 `.pptx` 会提取页码、正文、表格与演讲者备注，自动跳过隐藏幻灯片，无文本层扫描版 PDF 会给出明确提示以便结合代码沙箱或视觉能力处理。
- **沙箱只读挂载**：本轮附件与授权历史文件在需要时自动按内容只读水合至沙箱 `/input/` 目录，供 `FileSystem`、`execute_python` 与 `run_command` 直接读取分析。

## 3. 交付物自动发布与关联查询

- **`/workspace/output/` 自动发布**：当启用了可写会话沙箱时，模型只需将最终报告、表格、图表或源码写入 `/workspace/output/`；运行完成前由 [app/services/tools/builtin/workspace.py](../app/services/tools/builtin/workspace.py) 的 `publish_workspace_output_deliverables` 自动扫描合规文件并提交为 `ArtifactState.READY` 正式交付物（写入 `ARTIFACT_PUBLISHED` 事件，触发 SSE `y-point.resource` / `y-point.subagent-resource` 通知前端刷新文件列表）。
- **子代理超长输出无损落盘**：委派子代理产出超过 16,000 字符的最终回答时，[app/services/sessions/delegation.py](../app/services/sessions/delegation.py) 通过 `save_deliverable_text` 自动将其无损持久化为 `READY` 正式交付物。
- **消息关联与统一查询**：上传附件通过 `yp_agent_message_attachment` 关联用户消息并标记 `included_in_context`；交付物关联助手消息并附带同轮 `context_artifact_ids`，可通过 `GET /api/v2/runs/{run_id}/artifacts`（支持 `include_children=true`）与 `GET /api/v2/sessions/{session_id}/files` 统一查询。
