# 文件存储与附件

[文档总览](README.md) · [项目首页](../README.md)

文件上传、下载、预览、清理接口与 Schema 以 [app/api/v2/artifacts.py](../app/api/v2/artifacts.py) 和 [app/schemas/artifact_cleanup.py](../app/schemas/artifact_cleanup.py) 为唯一真相源；存储与文本提取实现位于 [app/services/artifacts/](../app/services/artifacts/)，存储配置项见 [app/core/config.py](../app/core/config.py)。

## 文件存储与授权边界

- **私有正文与随机存储键**：本地目录与 S3 后端均只使用随机 `storage_key` 存放文件正文，不按用户文件名建目录、不将正文写入消息表或 SSE。预览与下载逐次校验所有权、状态、有效期与内容摘要，且响应禁止公共缓存。
- **附件与交付物分离**：用户上传附件通过 `yp_agent_message_attachment` 关联用户消息并按 `included_in_context` 决定是否进入模型上下文；运行生成的交付物仅通过 `publish_workspace_file`（`PENDING -> READY`）发布到助手消息 `artifacts`，并记录 `context_artifact_ids` 与 `read_source_artifact_ids` 来源关系。
- **开发环境清理**：仅开发环境管理员可盘点并按名称批量清理本人本地产物正文，清理操作受 `ARTIFACT_STORAGE_DIR` 路径约束且不影响历史血缘元数据。

## 对话中的 PowerPoint 演示文稿

支持上传 `.pptx` 附件并提取页码、正文、表格与演讲者备注进入模型上下文（隐藏幻灯片与隐藏内容不提取、不预览）；生成的 `.pptx` 交付物通过统一文件卡片提供按页文本预览与原件授权下载，复杂版式、图表与动画以原件为准。实现见 [app/services/artifacts/codecs.py](../app/services/artifacts/codecs.py)（与 `blob.py` / `derived.py` / `access.py` / `store.py` / `context.py` 共同构成 6 个平铺领域模块）。
