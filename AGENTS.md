# AGENTS.md

南枢：南方电网内部智能体平台的前端，后端为 [y-point](https://github.com/ExileLine/y-point)（本地在 `../y-point`）。本文件写给参与开发的编码代理：先读必读文档，再遵守下列规则。

## 必读

| 文档                                                | 用途                                                                                                     |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| [docs/handoff.md](./docs/handoff.md)                | **从第〇节开始**：当前进度、下一步、运行环境、用户偏好                                                   |
| [GLOSSARY.md](./GLOSSARY.md)                        | 业务术语与面向用户时的禁用词（如不说 Agent、Tool、MCP、会话）                                            |
| [docs/adr/](./docs/adr)                             | 架构决策：0001 普通对话挂在私有“南枢助手”，0003 连接器 = y-point MCP 连接（取代 0002 按 `mcp_url` 聚合） |
| [docs/backlog.md](./docs/backlog.md)                | 已知待办与等待后端支持的事项                                                                             |
| [docs/backend-proposals/](./docs/backend-proposals) | 已向 y-point 提交的后端缺口方案（issue 的本地副本）                                                      |
| y-point 接口                                        | 运行中实例 `http://127.0.0.1:7769/api/v1/openapi.json`；响应 schema 多为空，返回字段以 y-point 源码为准  |
| 原型                                                | Pencil 文件《电网智能体.pen》（经 Pencil MCP 读取，不要直接读 .pen 文件）                                |

## 重要规则

1. **y-point 只读**：不修改 `../y-point` 的代码。接口不满足实际业务需求时，先确认上游最新代码是否已支持，再向 `ExileLine/y-point` 提交详细 issue（业务场景、现状限制及代码位置、建议的接口与数据结构、兼容与安全考虑），副本放在 `docs/backend-proposals/`。没有推送权限，不提 PR、不 fork。
2. **后端缺失的能力如实呈现**：原型有而后端没有的元素做静态占位并标注“暂未开放”；整块功能缺失时先问用户；接口参数与需求对不上时，先与用户确认再改。不做假装可用的前端绕行方案。
3. **工程规范优先于原型**：原型只用作信息结构与内容参考。页面结构复用已有同类页面（如模型管理页：页头 → Tabs → 筛选行 → 内容），使用 antd 默认尺寸与主题 token，不照搬原型的像素和自绘控件。
4. **优先成熟组件**：antd 6 与 Ant Design X 2.x。通过语义化 `classNames` / `styles` 插槽和外层组合定制；替换后外观与交互不得比原实现差，做不到就保留原实现或先问用户。
5. **代码洁癖**：无冗余、无废弃代码；禁止深层覆盖组件内部样式（`:global(.ant-…)` 下钻）、`!important`、`eslint-disable`；可读性优先，嵌套过深的 JSX 抽成组件。
6. **从根上解决问题**：遇到根本性问题时做架构层面的修复，并参考成熟开源项目（用户点名 dsh-desktop、Octop）的做法，不打补丁。
7. **每完成一个功能就提交**：提交前运行 `pnpm exec prettier --write`、`pnpm typecheck`、`pnpm lint`、`pnpm build`，并在浏览器实测；中文 conventional commit，末尾带 `Co-Authored-By`。完成后告诉用户改了哪里，由用户自查验收。

## 代码约定

- **目录**：`src/api` 接口与类型；`src/features/<模块>` 页面与业务组件；`src/components` 通用组件；`src/hooks` 通用 hooks；`src/layouts` 外壳与导航；`src/styles` 全局与公共样式；`src/utils` 纯函数工具。
- **数据**：服务端状态用 TanStack Query，query key 在各模块 `queries.ts` 中集中定义；UI 状态用 zustand（`src/layouts/uiStore.ts`）。写操作用 `src/hooks/useAction.ts` 或 `useMutation`，**回调不要返回 `message.xxx()` 的返回值**（它是提示关闭时才完成的 thenable，会让 React Query 推迟约 3 秒才刷新数据）。
- **样式**：CSS Modules + antd 主题 token（`var(--ant-…)`），主题集中在 `src/app/antdConfig.tsx`。公共样式片段：`src/styles/shared.module.css`（`ellipsis`、`reveal`、`spin`、`surface`、`drawerFooter`、`infoPanel`），列表页框架 `src/styles/page.module.css`；新增前先查这两处，不要复制已有规则。
- **间距**：按 antd 的 4px 阶梯，用 token 变量而不是写死像素：4 `--ant-margin-xxs`、8 `--ant-margin-xs`（紧邻元素）、12 `--ant-margin-sm`（同组控件、列表项）、16 `--ant-margin` / `--ant-padding`（区块之间、卡片内边距）、24 `--ant-margin-lg` / `--ant-padding-lg`（分区之间、抽屉内边距、标签栏到内容）、32 `--ant-padding-xl`（页面内边距）。antd 组件的 `gap` 等属性用 `small` / `middle` / `large`。抽屉内容与底部按钮栏左右同为 24px（主题中配置）。
- **格式化**：时间、数量缩写、文件大小统一用 `src/utils/format.ts`。
- **文案**：中文；术语按 GLOSSARY；后端未支持的项统一标“暂未开放”。让界面自己说明问题：不加大段说明小字（如表单项下方的 `extra`），用控件状态（禁用、标签）、占位符、按需出现的校验提示和图标悬停提示来传达。
- **动效**：不要加全局 `prefers-reduced-motion` 覆盖（用户系统开启了减少动效，曾导致闪烁）。

## 运行与验证

- 前端：`pnpm dev` → http://127.0.0.1:5180（`/api` 代理到 127.0.0.1:7769）。账号 `admin` / `Admin123456!`。
- 后端：在 `../y-point` 以 `DEBUG=False` 启动 API（`uv run python local_run.py`）与 worker（`uv run python -m app.cli.run_worker`）。结束进程时不要用 `pkill -f`，它会匹配到当前 shell，先用 `ps` 找到 pid。
- 浏览器实测：用 `/tmp/pw` 下的 Playwright 脚本（`/tmp` 重启后会丢失，需重建）；输入框为 contenteditable，用 `.ant-sender [contenteditable=true]` 定位。
- MCP 联调用公开免鉴权的 `https://mcp.deepwiki.com/mcp`。y-point 只允许公网 HTTPS，本机代理的 fake-ip（198.18.x.x）会被拒绝，需在 WSL `/etc/hosts` 写入真实 IP。
- GitHub：WSL 的 `gh` 通过包装脚本复用 Windows Git Credential Manager 的凭据，见 handoff 的“环境要点”。
