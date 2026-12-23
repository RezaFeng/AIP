# AGENTS.md

南枢是南方电网内部智能体平台的前端，后端为 [RezaFeng/AIP](https://github.com/RezaFeng/AIP)（基于 y-point，本地在 `../y-point`）。

## 按任务查阅

只查阅与当前任务相关的章节。优先用 `rg` 在对应模块定位符号和调用方，再读必要代码。默认跳过依赖目录、构建产物和锁文件，生成类型仅按名称检索。复用本轮已读且未变化的内容。

- 接续开发时从 [交接记录](./docs/handoff.md) 第〇节确认进度和下一步。排查环境问题时直接查对应小节。
- 修改用户可见文案时核对 [术语表](./GLOSSARY.md) 中的用词和禁用词。修改界面、交互或动效时查 [前端规范](./docs/ui-standards.md) 对应章节。
- 涉及架构决策时查相关 [ADR](./docs/adr/)。普通对话参考 0001，连接器参考已取代 0002 的 0003。
- 联调 API 或 SSE 时先查 `src/api/` 封装和调用方。需要核实契约时查 `http://127.0.0.1:7769/api/v2/openapi.json` 中的对应端点，未覆盖的行为只读核对后端源码。
- 确认后端能力缺口时检索 [待办](./docs/backlog.md) 和 [已有提案](./docs/backend-proposals/)，避免重复提交。
- 对照原型时通过 Pencil MCP 读取《电网智能体.pen》相关页面，不直接读取 `.pen` 文件。

## 重要规则

1. **y-point 只读**：不修改 `../y-point` 的代码。接口不满足实际业务需求时，先确认后端最新代码是否已支持，再向 `RezaFeng/AIP` 提交详细 issue（业务场景、现状限制及代码位置、建议的接口与数据结构、兼容与安全考虑），副本放在 `docs/backend-proposals/`。不直接修改后端仓库代码、不提 PR。
2. **后端缺失的能力如实呈现**：原型有而后端没有的元素做静态占位并标注“暂未开放”；整块功能缺失时先问用户；接口参数与需求对不上时，先与用户确认再改。不做假装可用的前端绕行方案。
3. **工程规范优先于原型**：原型只用作信息结构与内容参考。页面结构复用已有同类页面（如模型管理页：`PageShell` 页头 → `Tabs` → 筛选行 → 内容），使用 shadcn/ui 默认尺寸与 Tailwind CSS v4 语义 token，不照搬原型的像素和自绘控件。
4. **优先成熟组件**：shadcn/ui（Base UI / `base-nova`）、Animate UI v2、Tailwind CSS v4、assistant-ui、Streamdown、TanStack Table、React Hook Form + Zod、Sonner 与 Lucide Icons。通过 `className` 与语义插槽外层组合定制；替换后外观与交互不得比原实现差，做不到就保留原实现或先问用户。组件选型详见 [docs/ui-standards.md](./docs/ui-standards.md)。
5. **代码洁癖**：无冗余、无废弃代码；禁止深层覆盖组件内部样式、!important、`eslint-disable`；可读性优先，嵌套过深的 JSX 抽成组件。
6. **从根上解决问题**：遇到根本性问题时做架构层面的修复，并参考成熟开源项目（用户点名 dsh-desktop、Octop）的做法，不打补丁。
7. **每完成一个功能就提交**：提交前运行 `pnpm exec prettier --write`、`pnpm typecheck`、`pnpm lint`、`pnpm build`，并在浏览器实测；中文 conventional commit，末尾带 `Co-Authored-By`。完成后告诉用户改了哪里，由用户自查验收。

## 代码约定

- **目录**：`src/api` 接口与类型；`src/features/<模块>` 页面与业务组件；`src/components` 通用组件（含 `ui/` 与 `animate-ui/`）；`src/hooks` 通用 hooks；`src/layouts` 外壳与导航；`src/styles` 全局样式与主题变量；`src/utils` 纯函数工具。
- **数据**：服务端状态用 TanStack Query，query key 在各模块 `queries.ts` 中集中定义；UI 状态用 zustand（`src/layouts/uiStore.ts`）。写操作用 `src/hooks/useAction.ts`（基于 Sonner `toast`）或 `useMutation`。
- **样式**：Tailwind CSS v4 + 语义 CSS 变量（`src/styles/global.css`，含 shadcn/ui 变量与平台扩展变量 `--nw-*`），不使用 CSS Modules；完整组件选型、字体排版、色彩、圆角与 HTTP 兼容规范见 [docs/ui-standards.md](./docs/ui-standards.md)。列表页、信息块、确认弹窗、表格、搜索框、分段器、分页与空状态优先复用 `PageShell`、`InfoPanel`、`ConfirmDialog`、`ResponsiveTable`、`SearchInput`、`SegmentedControl`、`PaginationBar`、`EmptyState`。
- **静态校验**：`eslint.config.js`（及 `eslint-rules/ui-standards.js`）已自动强制拦截 `@radix-ui/*` / 业务直导 `@base-ui/*`、`framer-motion`、非白名单 `motion/react`、`ShimmeringText`/`SlidingNumber`/`Highlight`、重复 `TooltipProvider`、`crypto.randomUUID`、`navigator.clipboard`、`eslint-disable`、`transition-all`、`!important`、`dark:`、原始调色板色、像素任意圆角、`backdrop-blur*` 与常驻 `will-change-*`。
- **间距**：遵循 4px 阶梯的 Tailwind 间距类与对应视觉层级：4 `gap-1`/`p-1`、8 `gap-2`/`p-2`（紧邻元素）、12 `gap-3`/`p-3`（同组控件、列表项）、16 `gap-4`/`p-4`（区块之间、卡片内边距）、24 `gap-6`/`p-6`（分区之间、抽屉内边距）、32 `p-8`（页面内边距）。
- **格式化**：时间、数量缩写、文件大小统一用 `src/utils/format.ts`。
- **文案**：中文；术语按 GLOSSARY；后端未支持的项统一标“暂未开放”。让界面自己说明问题：不加大段说明小字（如表单项下方的注释说明），用控件状态（禁用、标签）、占位符、按需出现的校验提示和图标悬停提示来传达。
- **动效与云桌面性能**：面向低配办公电脑与无 GPU 直通云桌面，优先原生 CSS / Tailwind 与 Animate UI `toCssTiming` 过渡或 WAAPI `element.animate()`（推拉双栏复用 `Sidebar.Gap` 原生 CSS `width` 过渡），非白名单禁止直导 `motion/react`；禁用 `backdrop-blur`、常驻 `will-change`（会导致非高分屏字体发虚）与 60fps 常驻循环 JS 动效；严禁加全局 `prefers-reduced-motion` CSS 覆盖（曾导致闪烁），CSS 循环动画须配局部 `motion-reduce:` 降级；长列表用 `.nw-cv-turn` / `.nw-cv-step`（`content-visibility: auto`）+ `memo` 保持自然滚动，高频流式增量做 50ms 节流与订阅隔离，终态历史回放仅拉取主运行流（`include_children=false`）。详见 [docs/ui-standards.md](./docs/ui-standards.md) 第 6 节。

## 运行与验证

- 前端：`pnpm dev` → http://127.0.0.1:5180（`/api` 代理到 127.0.0.1:7769）。账号 `admin` / `Admin123456!`。
- 需要启动后端时，在 `../y-point` 按 `docs/local-development.md` 的指引以 `DEBUG=False` 启动 API 和 worker。结束进程时不要用 `pkill -f`，它会匹配到当前 shell，先用 `ps` 找到 pid。
- 浏览器实测：用 `/tmp/pw` 下的 Playwright 脚本（`/tmp` 重启后会丢失，需重建）；对话输入框用 `textarea[aria-label="输入消息"]`（或 `getByLabel("输入消息")`）定位。
- MCP 联调用公开免鉴权的 `https://mcp.deepwiki.com/mcp`。y-point 只允许公网 HTTPS，本机代理的 fake-ip（198.18.x.x）会被拒绝，需在 WSL `/etc/hosts` 写入真实 IP。
- GitHub：WSL 的 `gh` 通过包装脚本复用 Windows Git Credential Manager 的凭据，见 handoff 的“环境要点”。
