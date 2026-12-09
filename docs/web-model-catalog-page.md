# 模型与供应商接口交接

[文档总览](README.md) · [组件约定](web-component-guidelines.md)

前端页面与接口封装位于 [web/src/features/models/](../web/src/features/models/)，后端路由与 Schema 见 [app/api/v1/providers.py](../app/api/v1/providers.py) 与 [app/api/v1/models.py](../app/api/v1/models.py)。

## 一键验证已声明能力

- 模型可声明 `text`、`streaming`、`tools`、`structured_output`、`vision` 能力，点击验证触发后端真实探活并回写 `verified_capabilities` 与失败诊断，不以配置声明替代实际验证结果。
- 管理员在配置页管理供应商凭据（只写不回显明文），普通用户仅能通过 `GET /api/v1/models/available` 读取已启用模型。

## 标签配色

能力标签与验证状态在 [web/src/styles/design-tokens.css](../web/src/styles/design-tokens.css) 中使用独立 `--yp-color-capability-*` 与状态语义 token 分别表达，禁止仅凭颜色替代文字/图标验证状态标记。
