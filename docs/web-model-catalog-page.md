# 模型与供应商接口交接

[文档总览](README.md) · [组件约定](web-component-guidelines.md)

前端页面与接口封装位于 [web/src/features/models/](../web/src/features/models/)，后端路由与 Schema 见 [app/api/v2/providers.py](../app/api/v2/providers.py) 与 [app/api/v2/models.py](../app/api/v2/models.py)。

## 自动合并能力探测与覆写

- 模型在创建或批量导入后可自动加入所属通道后台串行探测队列（`probe_status` 实时展示 `queued` / `probing` / `verified` / `failed`）；`chat` 模型的 `text`、`streaming`、`reasoning` 合并为单次流式探测并回写 `verified_capabilities`，叠加可选 `capability_overrides` 计算最终生效能力。
- 管理员在配置页管理供应商凭据（只写不回显明文），普通用户仅能通过 `GET /api/v2/models?available_only=true` 读取已启用可用模型。

## 标签配色

能力标签与验证状态在 [web/src/styles/design-tokens.css](../web/src/styles/design-tokens.css) 中使用独立 `--yp-color-capability-*` 与状态语义 token 分别表达，禁止仅凭颜色替代文字/图标验证状态标记。
