# 文件存储

[文档总览](README.md) · [沙箱与工作区](sandbox-and-workspace.md) · [部署手册](deployment-guide.md)

用户上传几十 MB 的表格或视频时，如果字节流先穿过 API 进程内存，很容易把接口拖慢甚至 OOM。Loom 让浏览器直接把文件 PUT 到 S3 兼容对象存储，API 只负责鉴权、占配额和校验入库。

```mermaid
sequenceDiagram
    participant C as "前端 / 客户端"
    participant A as "API 服务"
    participant DB as "PostgreSQL (配额与元数据)"
    participant S3 as "S3 对象存储 (RustFS / 云端)"
    participant W as "Worker 与沙箱"

    C->>A: "1. 申请上传 (init)"
    A->>DB: "加锁预占配额并建 pending 记录"
    A-->>C: "返回短期 PUT 预签名地址"
    C->>S3: "2. 字节流直传 S3"
    C->>A: "3. 通知完成 (complete)"
    A->>S3: "流式下载到 /tmp 校验大小、魔数与 SHA-256"
    A->>DB: "校验通过后转为 ready (失败则清理)"
    W->>S3: "运行时挂载到 /input/ 或转成图片块"
    W->>S3: "present_files 或 /workspace/output/ 发布交付物"
```

## 上传、配额与安全下载

- **纯 S3 存储**：Compose 默认内置 Apache 2.0 协议的 **RustFS**（`9000` API / `9001` 控制台），生产可直接切换 Ceph RGW、OBS 或 OSS。对象统一按命名空间和随机 32 位 Key 存放，不用用户文件名做路径。
- **启动自动建桶**：启动预检会自动创建配置的桶，并按 `ALLOW_ORIGINS` 下发 CORS（允许 `PUT` / `GET` / `HEAD` 并暴露 `ETag`）。
- **配额与清理**：单次最多绑定 `20` 个文件；普通文件上限 `100 MiB`，图片上限 `20 MiB`，每用户总上限 `10 GiB / 5,000` 文件，默认保留 `30` 天。维护任务会定期清理到期文件、孤儿对象和超时未完成的上传占位记录。
- **安全下载与预览隔离**：下载逐次校验所有权与有效期，支持 `Range`（206）、`ETag`（304）和 `nosniff`。只有 PDF、安全图片、纯文本、JSON、YAML、CSV 允许 `inline`，HTML、SVG 和压缩包一律强制 `attachment` 下载，防止存储型 XSS。
- **格式准入**：黑名单拦截高危可执行后缀；放行压缩包、老版 Office、代码和数据文件。ZIP 会做零解压中央目录检查（防炸弹与穿越），非纯文本文件跳过宿主解析，直接只读挂载进沙箱 `/input/`。

## 进模型上下文与发布交付物

- **多模态与文档提取**：支持视觉的模型直接以原生 `BinaryContent` 块接收图片；TXT、Markdown、CSV、JSON、PDF、DOCX、XLSX、PPTX 会按上下文预算提取文本（PPTX 包含备注并跳过隐藏页，扫描版 PDF 会给出明确提示）。
- **显式与自动发布**：模型可以主动调用 `present_files` 立刻发布 `/workspace/` 中的文件（校验失败会即时返回供修正）；如果直接写入 `/workspace/output/`，运行收尾时也会兜底扫描并按 `(run_id, publication_key, sha256)` 去重发布。
- **子代理长文落盘**：子代理回复超过 `16,000` 字符时自动存为正式文件。

## 源码与配置速查

- 路由：[app/api/v2/artifacts.py](../app/api/v2/artifacts.py)（`/uploads/init`、`/uploads/{id}/complete`、`/{id}/content`）
- 领域服务：[app/services/artifacts/](../app/services/artifacts/)（`blob.py`、`codecs.py`、`derived.py`、`access.py`、`store.py`、`context.py`）
- 主要表：`loom_artifact`、`loom_agent_message_attachment`
- 常用配置：`ARTIFACT_S3_BUCKET`（`loom`）、`ARTIFACT_S3_PREFIX`（`loom/artifacts/`）、`ARTIFACT_S3_PUBLIC_ENDPOINT_URL`、`ARTIFACT_UPLOAD_MAX_BYTES`（`100 MiB`）、`ARTIFACT_OWNER_MAX_BYTES`（`10 GiB`）、`ARTIFACT_OWNER_MAX_FILES`（`5000`）、`ARTIFACT_RETENTION_DAYS`（`30`）
