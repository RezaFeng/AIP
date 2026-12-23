# 前端 UI 与代码规范

本规范沉淀了元贝平台的前端组件选型、字体排版、冷蓝白语义色、4px 间距阶梯、圆角阶梯、共享头像与权限规范、Animate UI v2 动效、局域网 HTTP 兼容及 assistant-ui 对话实践。所有页面与组件均须优先复用现有设计资产，严禁单页私建样式体系。

---

## 1. 核心原则

1. **工程规范优先于原型**：Pencil 原型仅作信息结构与内容参考；页面骨架、控件尺寸、圆角、阴影与色值均以本规范和仓库既有组件为准。
2. **成熟组件优先于自绘**：交互组件统一基于 `shadcn/ui（Base UI / base-nova）` + `Animate UI v2` + `assistant-ui` + `Streamdown`；业务层仅通过 `className` 与语义插槽在外部组合，禁止深层覆盖内部样式、`!important` 与 `eslint-disable`。
3. **语义 token 优先于字面量**：全站仅冷蓝白浅色主题，颜色、表面、边框、阴影统一从 `src/styles/global.css` 取值，禁止原始调色板色与硬编码色值。
4. **非安全上下文（局域网 HTTP）默认兼容**：生成随机 ID 与剪贴板复制必须使用平台封装工具，禁止直接调用仅 HTTPS 可用的浏览器 API。
5. **术语一致**：面向用户的文案严格遵守 [GLOSSARY.md](../GLOSSARY.md)（用“AI员工”“连接器”“对话”“对话工作区”“会话文件”，不用 Agent、Tool、MCP、会话等禁用词）。

---

## 2. 组件选型地图（什么场景用什么组件）

### 2.1 基础 UI 原语（`src/components/ui/*`）

基于 `components.json`（`style: "base-nova"`，Base UI + Animate UI v2）生成与维护。**业务代码（`src/components/ui/**` 之外）禁止直接导入 `@base-ui/*` 或 `@radix-ui/*`**。

| 场景                 | 选用模块 (`@/components/ui/...`)                                                    | 说明                                                                  |
| -------------------- | ----------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| 按钮 / 图标按钮      | `button`                                                                            | 原生 `<button>` + Tailwind `0.97` 按压缩放与变体，优先于裸 `<button>` |
| 输入框 / 多行 / 标签 | `input`、`textarea`、`label`                                                        | 表单基础输入，配合 `react-hook-form` + `zod`                          |
| 选择 / 切换 / 勾选   | `select`、`combobox`、`checkbox`、`switch`、`radio-group`、`toggle`、`toggle-group` | 单选下拉、可搜索多选、复选、开关与切换组                              |
| 弹窗 / 确认 / 抽屉   | `dialog`、`alert-dialog`、`sheet`                                                   | 破坏性确认优先用平台 `ConfirmDialog`；侧栏详情或编辑抽屉用 `sheet`    |
| 菜单 / 右键 / 提示   | `dropdown-menu`、`context-menu`、`tooltip`                                          | `TooltipProvider` 已在 `src/app/App.tsx` 全局挂载，**禁止重复引入**   |
| 分栏 / 折叠 / 分隔   | `tabs`、`collapsible`、`separator`、`sidebar`                                       | 标准标签页、折叠面板与双栏侧栏布局                                    |
| 反馈 / 占位 / 徽章   | `alert`、`badge`、`avatar`、`skeleton`、`sonner`                                    | 提示条、状态徽章、头像、骨架屏与全局 Toast                            |
| 数据表格 / 分页      | `table`、`pagination`                                                               | 业务列表页优先用上层封装 `ResponsiveTable` 与 `PaginationBar`         |

> 对话工具栏图标按钮请直接复用 `@/components/assistant-ui/elements/tooltip-icon-button`，不必手写 `Button + Tooltip` 组合。

### 2.2 平台通用业务组件（`src/components/*`）

| 场景                   | 组件 / 文件 (`@/components/...`)                                           | 职责与说明                                                                               |
| ---------------------- | -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| 页面外框、页头、筛选行 | `PageShell`、`PageHeader`、`PageFilters` (`PageShell.tsx`)                 | 管理页统一外壳：页头标题+操作区 → 标签 → 筛选行 → 内容                                   |
| 键值对信息展示块       | `InfoPanel` (`InfoPanel.tsx`)                                              | 详情页与抽屉中的结构化只读信息展示                                                       |
| 确认弹窗 / 输入弹窗    | `ConfirmDialogHost`、`confirmDialog`、`promptDialog` (`ConfirmDialog.tsx`) | 危险操作确认与单字段输入弹窗（已在 `App.tsx` 挂载全局 Host）                             |
| 响应式数据表           | `ResponsiveTable` (`ResponsiveTable.tsx`)                                  | 基于 `@tanstack/react-table`，自动兼顾桌面表格与窄屏卡片布局                             |
| 搜索框                 | `SearchInput` (`SearchInput.tsx`)                                          | 带搜索图标与一键清空的防抖/受控搜索框                                                    |
| 分段控制器             | `SegmentedControl` (`SegmentedControl.tsx`)                                | 状态/视图快速切换，替代自绘 pill tab                                                     |
| 分页条                 | `PaginationBar` (`PaginationBar.tsx`)                                      | 配合 `usePagination` 使用，单页且无摘要时自动隐藏                                        |
| 空状态                 | `EmptyState` (`EmptyState.tsx`)                                            | 列表空数据、无搜索结果或未选中状态的统一样式                                             |
| 分组多选器             | `MultiSelect` (`MultiSelect.tsx`)                                          | 支持分组、标签展示与清空的多选下拉                                                       |
| 复制按钮               | `CopyActionButton` (`CopyActionButton.tsx`)                                | 内置 `useCopyState` 3s 成功勾选态与 HTTP 安全复制                                        |
| 平台标志 / 加载动画    | `BrandMark`、`LoadingDots`                                                 | 品牌标识与轻量静态点阵加载指示器（无常驻 JS rAF 循环）                                   |
| 成员与协作群头像       | `MemberAvatar`、`GroupAvatar` (`EntityAvatar.tsx`)                         | 全站唯一头像原语（语义色板 + 2×2 合成群头像）；AI 右上角角标仅在 AI 群聊人机混排场景开启 |
| 文件类型图标与色彩映射 | `FileTypeIcon`、`fileType` (`fileType.tsx`)                                | 唯一允许维护扩展名→颜色映射表的位置，禁止在其他业务文件散落文件配色                      |

### 2.3 对话与 assistant-ui 规范（`src/components/assistant-ui/elements/*` 与 `src/features/chat/*`）

1. **精简 Elements 目录**：`src/components/assistant-ui/elements/` 仅保留当前实际使用的元素（`thread.aui.tsx`、`attachment.aui.tsx`、`attachment-state.ts`、`tooltip-icon-button.tsx`）；严禁将未使用的 registry 模板组件或依赖（如 `tw-shimmer`）留在仓库。
2. **对话核心业务组件映射**：

| 场景                   | 选用组件 (`src/features/chat/...`)         | 关键设计约束                                                                                                      |
| ---------------------- | ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| 审批 / 授权卡片        | `ApprovalCard` (`ApprovalCard.tsx`)        | 对齐 assistant-ui Approval Card：左图标徽章+标题、`bg-muted/60` 详情/可勾选清单区、右对齐 `rounded-full` 药丸按钮 |
| Markdown 与表格渲染    | `Markdown` / `MarkdownTable`               | 基于 Streamdown；代码块用 Shiki，表格复制与全屏查看由 `MarkdownTable` 通过 `TableCopyMenu` 走 HTTP 安全剪贴板     |
| 执行过程 / 思考提示    | `RunProcess`、`ThinkingIndicator`          | 纯文本 `tabular-nums` 计时与 `.nw-cv-step`（`content-visibility: auto`）长步骤自然展开滚动，无常驻 JS 动效        |
| 文件标签 / 预览 / 栏   | `FileChip`、`FilePreview`、`SessionFiles`  | 预览基于 `@file-viewer/react`；工作区统称“对话工作区”与“会话文件”                                                 |
| 模型切换 / 导航 / 回底 | `ModelPicker`、`TurnNav`、`ScrollToBottom` | 与 `ChatHeader`、`Composer`、侧栏协调排版                                                                         |

3. **对话架构约束（防闪烁 / 防抖动）**：
   - `/chat` 与 `/chat/:sessionId` 共用持续挂载的 `ChatWorkspace` / `ChatConversation`，确保新建对话发送首条消息时输入框可做平滑合成层下沉过渡（WAAPI FLIP），避免路由切换卸载重挂导致的骨架屏闪烁。
   - 传给 `Thread` 的 `components`（`THREAD_COMPONENTS`）必须在模块级声明，保持引用稳定，避免父组件重渲染导致消息树重挂载。
   - 空态不渲染占高度的空建议槽（`ThreadSuggestions` 等空节点须 `return null` 或不参与 `flex` gap 计算），避免输入首字符时输入框上下跳动。
   - 多文件附件条通过 `data-slot="composer-attachments"` 配合 `max-h-40 overflow-y-auto`，保证超出 3 个文件可滚动查看；发送后适配器需清理内部附件状态。

### 2.4 通用 Hooks 与纯函数工具

- **Hooks（`src/hooks/*`）**：
  - `useAction(refresh)`：列表/菜单异步写操作封装（成功/失败 Toast + `onSettled` 刷新）。
  - `useCopyState(resetMs?)`：管理复制按钮短暂成功反馈态与失败提示。
  - `useMinWidth(px)`（`useMediaQuery.ts`）：响应式断点判断。
  - `usePagination`：分页状态与页码计算；`useShake`：校验失败轻微抖动；`useAttachmentSrc`：附件预览 URL 生成。
- **Utils（`src/utils/*`）**：
  - `format.ts`：`formatTime`、`formatListTime`、`formatCompact`、`formatBytes`（时间、列表分层时间、数量缩写、文件大小唯一入口）。
  - `clipboard.ts`：`copyText`、`copyTableContent`（含弹窗焦点陷阱感知的选区降级复制）。
  - `id.ts`：`randomUuid`（局域网 HTTP 兼容的 UUID v4 生成）。
  - `search.ts`（`matchesKeyword`）、`set.ts`（`toggled`）。

---

## 3. 字体与排版

1. **字体族**：全局已自托管加载 `@fontsource-variable/inter` 与 `@fontsource-variable/noto-sans-sc`，`src/styles/global.css` 定义 `--font-sans: 'Inter Variable', 'Inter', -apple-system, BlinkMacSystemFont, 'Noto Sans SC Variable', 'Noto Sans SC', 'PingFang SC', 'Microsoft YaHei', sans-serif`（拉丁字符与数字由 Inter 渲染，中文无缝回退 Noto Sans SC Variable），`body` 默认 `14px`、开启 `font-feature-settings: 'cv02', 'cv03', 'cv04', 'cv11'` 与 `-webkit-font-smoothing: antialiased`。代码、ID、路径等技术标识统一使用 `font-mono`。
2. **标准字号与行高阶梯**（使用 Tailwind 标准类及全局语义类 `text-ui`，避免随意编写 `text-[13px]`、`leading-[1.7]` 等任意值）：
   - `text-xs`（12px）：辅助信息、时间戳、表格表头、角标、芯片文字（仅极少数悬浮数字红点等高密度徽标可用 `text-[10px]`/`text-[11px]`，新增组件优先用 `text-xs`）。
   - `text-ui`（13px / 1.45）：高密度列表标题、对话气泡、卡片摘要与抽屉内嵌项。
   - `text-sm`（14px）：卡片标题、表单输入、按钮、标准正文（输入框默认 `text-sm leading-6`）。
   - `text-base`（16px）：分组标题、区块小标题。
   - `text-lg` / `text-xl` / `text-2xl`（18px / 20px / 24px）：抽屉标题、页面主标题（`PageHeader` 使用 `text-xl`）、对话欢迎标题。
3. **Markdown 正文**：对话回复与文档展示容器统一挂 `.nw-markdown` 类（13.5px、`line-height: 1.7`、`letter-spacing: 0.005em`，以及内置引用块、行内代码、表格、链接样式）。

---

## 4. 颜色、表面与阴影（冷蓝白浅色主题）

全站仅提供**冷蓝白浅色主题**，禁止使用 `dark:` 变体、禁止使用 Tailwind 原始调色板色类（如 `bg-red-500`、`text-amber-600`、`border-blue-300`）、禁止在 `className` 中硬编码 `#hex` / `rgb(...)` / `hsl(...)` / `oklch(...)`（`var(--nw-*)` 与基于变量的 `color-mix(...)` 除外）。如需新语义色，必须先在 `src/styles/global.css` 新增 `--nw-*` 变量。

### 4.1 语义色与表面变量表（定义于 `src/styles/global.css`）

| 类别       | 变量 / Tailwind 类                                                                                           | 色值 / 含义                                          |
| ---------- | ------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------- |
| 画布表面   | `--background` (`bg-background`)、`--card` (`bg-card`)、`--popover` (`bg-popover`)                           | `#ffffff` 主画布、卡片、浮层背景                     |
| 次级表面   | `--muted` (`bg-muted`)、`--secondary`、`--accent` (`bg-accent`)、`--nw-surface-muted`、`--nw-canvas-bg`      | `#f5f7fb`、`#ebf0f8`、`#f7f9fd`、`#eef1f6`           |
| 文字层级   | `--foreground` (`text-foreground`)、`--muted-foreground` (`text-muted-foreground`)、`--nw-text-tertiary`     | `#192a42` 主字、`#56667d` 次字、`#65758c` 弱文字     |
| 品牌主色   | `--primary` (`bg-primary`/`text-primary`)、`--nw-type-accent`、`--nw-primary-subtle`、`--nw-primary-border`  | `#2264e5` 主蓝、`#1b56cc` 深蓝、`#eaf1ff`、`#b9cdf7` |
| 边框分隔   | `--border` (`border-border`)、`--input`、`--ring` (`ring-ring`)                                              | `#e3eaf3` 冷灰蓝边框、`#2264e5` 聚焦环               |
| 侧栏专属   | `--sidebar`、`--sidebar-foreground`、`--sidebar-accent`、`--sidebar-accent-foreground`、`--sidebar-border`   | 浅灰蓝侧栏 `#f5f7fb` 与选中态 `#e6eefe`/`#1b56cc`    |
| 状态三元组 | `--nw-success` / `-bg` / `-border`；`--nw-warning` / `-bg` / `-border`；`--nw-error` / `-bg` / `-border`     | 成功绿 / 警告琥珀 / 错误红（前景色+浅底+浅边）       |
| 特殊功能   | `--destructive`（`#dc2626`）、`--nw-inline-code`（`#c2410c`）、`--nw-folder`（`#8c9bb0`）                    | 危险操作、行内代码、文件夹图标                       |
| 阴影与宽度 | `--nw-composer-shadow`、`--nw-composer-focus-shadow`、`--nw-floating-shadow`、`--nw-content-width` (`760px`) | 输入框常态/聚焦阴影、回底按钮浮层阴影、对话阅读宽度  |

---

## 5. 间距、圆角与页面骨架

1. **4px 间距阶梯**：
   - `4px`（`gap-1` / `p-1`）：极紧凑微元素间距。
   - `8px`（`gap-2` / `p-2`）：紧邻元素、图标与文字、行内按钮组。
   - `12px`（`gap-3` / `p-3`）：同组表单控件、列表项内边距、工具栏。
   - `16px`（`gap-4` / `p-4`）：区块之间、卡片内边距、栅格间距。
   - `24px`（`gap-6` / `p-6`）：大分区之间、弹窗/抽屉内边距。
   - `32px`（`p-8`）：整页外边距。
2. **圆角阶梯**：基础 `--radius: 0.375rem`（`6px`），统一使用 Tailwind 标准圆角类：微徽标/思考标签 `rounded-sm`（4px）、菜单项/分段激活项 `rounded-md`（6px）、按钮/输入框/搜索框/分段器外框/文件卡片 `rounded-lg`（8px）、内容卡片/表格外框/大头像 `rounded-xl`（12px）、对话主输入框 `rounded-2xl`（`16px` / `--composer-radius`）、状态胶囊 `rounded-full`；**禁止编写 `rounded-[14px]` 等像素任意圆角**。
3. **权限与术语统一**：全站工具执行权限三档统一为 `只读`（`read_only`）、`人工审批`（`controlled_write`）、`自动审批`（`auto_approve`），子层支持继承（`inherit`）；“凭据委托”统一改称“权限来源”。
4. **管理页标准结构**：复用 `PageShell` → `PageHeader` → `Tabs`（按需）→ `PageFilters`（`SearchInput` + `Select` + `SegmentedControl`）→ 内容（`ResponsiveTable` / 卡片网格 / `EmptyState`）→ `PaginationBar`。
5. **右侧详情抽屉与双栏分工**：
   - 列表页/管理页（连接器、自动任务、模型、成员等）点击卡片或列表行查看/编辑详情，桌面与移动端统一复用右侧 `Sheet`（`sm:max-w-[640px]`，参考 `ConnectorDrawer` 与 `AutomationsPage`），关闭滑出期间保留上一条内容快照防闪烁；
   - 个人对话与协作群的工作区保持桌面端并排双栏推拉布局（`WorkspaceSplitLayout`），窄屏回落为右侧 `Sheet`。

---

## 6. 动效与低配 / 云桌面（VDI）性能规范

平台面向低配办公电脑与无 GPU 直通的国企云桌面（VDI），所有动效与渲染设计须优先满足“低 CPU、低重排、低帧编码脏矩形、原生清晰字体”。

1. **统一入口与动效分级优先级**：
   - 根组件 `src/app/App.tsx` 已挂载 `AnimateUIProvider`。**禁止直接导入 `framer-motion`**；业务代码默认禁止直接导入 `motion/react`（仅白名单场景例外，由 ESLint 强制拦截）。
   - **优先级 1（常规交互）**：悬停、按压、配色、边框、展开收起一律用原生 CSS / Tailwind 过渡（如 `enabled:active:scale-[0.97]`、`hover:-translate-y-0.5`、`transition-[transform,border-color,box-shadow]`），**禁止 `transition-all`**，禁止在卡片列表/按钮中批量实例化 `motion.*`。
   - **优先级 2（推拉抽屉与轨道切换）**：桌面端并排推拉抽屉与横向列表轨道统一复用 Animate UI `Sidebar.Gap` 同源模式——从 `@animate-ui/react/utils/motion` 取 `toCssTiming(useTempoTransition(motionTransition.collapse))` 驱动原生 CSS `width` / `transform` 过渡，严禁用 JS `motion.div` 逐帧驱动宽度。
   - **优先级 3（一次性位移 / 淡入 / 抖动）**：如输入框下沉 FLIP、主区淡入、表单校验抖动，采用 Animate UI 节奏令牌（`toCssTiming`）+ 浏览器原生 Web Animations API（`element.animate`）；禁止对 `sticky` 定位容器使用 `fill: 'forwards'`（避免残留 `transform` 创建多余包含块）。
   - **优先级 4（白名单 `motion/react`）**：仅不等宽选项 `layoutId` 滑块（`SegmentedControl`）、带退场卸载的 `AnimatePresence`（`ApprovalDock`、`LoginPage` 轮播）及 Animate UI 生成图标使用 `motion/react`。
2. **云桌面与字体清晰度红线**：
   - **禁止 `backdrop-blur-*`**：无 GPU 直通环境下会退化为 CPU 软件高斯模糊，遮罩与浮层改用半透明纯色（`bg-black/20`、`bg-background/95`）。
   - **禁止常驻 `will-change-*`**：长期把容器留在 GPU 纹理合成层会关闭 Windows 100%/125% 缩放与云桌面的 ClearType 次像素抗锯齿，导致整栏文字发虚；让元素在动画结束后自然回归 `transform: none` 与 `will-change: auto`。
   - **禁止 60fps 常驻循环 JS 动效**：禁用 `ShimmeringText`、`SlidingNumber`、列表 `Highlight` 测量容器及循环 `motion` 加载点，计时与状态统一使用 `tabular-nums` 纯文本。
3. **减少动效（Reduced Motion）**：
   - JS/WAAPI 侧通过 `useShouldReduceMotion()` 跳过位移或置 `duration: 0`；CSS 循环加载图标（如 `animate-spin`）须配局部 `motion-reduce:animate-pulse` / `motion-reduce:animate-none`。
   - **严禁**在全局 CSS 中添加 `@media (prefers-reduced-motion: reduce)` 覆盖规则（在开启系统减少动效时曾导致页面闪烁）。
4. **高频流式渲染与长列表性能**：
   - **流式节流与订阅隔离**：SSE 增量统一经 `createRafBatcher` 节流合批（默认 `50ms` / ~20fps，状态切换与终态立即 `flush()`）；高频流式状态通过 `SessionRuntimeProvider` 或窄选择器（如只取 `reply.approval`）隔离，避免带动顶栏、侧栏、任务清单与输入框整页重渲染。
   - **历史回放最小化**：已终态运行展开回放仅拉取主运行自身事件流（`include_children=false`），子代理列表由轻量 JSON 接口补齐，并配备静默排空重置、空闲超时与提前断流校验。
   - **长列表自然滚动**：消息轮次（`.nw-cv-turn`）与超长运行过程步骤/子代理卡片（`.nw-cv-step`）使用原生 CSS `content-visibility: auto` 配合 `memo` 跳过视口外布局与绘制，保持自然展开滚动浏览（不强加“点击展开更早步骤”按钮）；并排双栏主对话区加 `contain-layout contain-style` 隔离重排范围。

---

## 7. 局域网 HTTP 兼容规范

内部测试与部分部署环境通过局域网 HTTP（非安全上下文）访问，浏览器会禁用 `crypto.randomUUID` 与 `navigator.clipboard`。因此规定：

1. **UUID 生成**：禁止直接调用 `crypto.randomUUID()`，一律导入并使用 `@/utils/id` 的 `randomUuid()`。
2. **剪贴板复制**：禁止直接调用 `navigator.clipboard`，一律使用 `@/utils/clipboard` 的 `copyText()` / `copyTableContent()`，或在按钮层使用 `useCopyState` / `<CopyActionButton />`（内部已支持在弹窗 `Dialog` 焦点陷阱内的 `execCommand('copy')` 降级）。

---

## 8. ESLint 自动校验清单

[eslint.config.js](../eslint.config.js) 与 [eslint-rules/ui-standards.js](../eslint-rules/ui-standards.js) 已将下列高确定性约束设为报错级规则（`pnpm lint` 时自动阻断）：

| 规则                                         | 拦截内容                                                                                                                                               | 正确替代方案                                                                                    |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| `no-restricted-imports`                      | `@radix-ui/*`、`radix-ui`、`framer-motion`、非白名单直导 `motion/react`、`ShimmeringText`/`SlidingNumber`/`Highlight`                                  | `@/components/ui/*`、Animate UI `toCssTiming` 原生 CSS / WAAPI、静态 `tabular-nums` 与 `hover:` |
| `ui-standards/no-direct-base-ui`             | 业务代码中直接导入 `@base-ui/*`                                                                                                                        | 复用 `src/components/ui/*`（仅 `ui/` 内部可引用 `@base-ui/*`）                                  |
| `ui-standards/no-duplicate-tooltip-provider` | 在 `App.tsx` / `tooltip.tsx` 之外导入 `TooltipProvider`                                                                                                | `App.tsx` 已全局包裹，直接使用 `Tooltip` / `TooltipTrigger` 即可                                |
| `ui-standards/no-crypto-random-uuid`         | `src/utils/id.ts` 之外调用 `crypto.randomUUID()`                                                                                                       | `randomUuid()`（`@/utils/id`）                                                                  |
| `ui-standards/no-navigator-clipboard`        | `src/utils/clipboard.ts` 之外访问 `navigator.clipboard`                                                                                                | `copyText()` / `copyTableContent()` / `<CopyActionButton />`                                    |
| `ui-standards/no-eslint-disable`             | 任何 `eslint-disable*` 注释（含未使用的 disable 指令检查）                                                                                             | 从根源修复问题，不屏蔽校验                                                                      |
| `ui-standards/no-forbidden-tailwind`         | `transition-all`、`!important`/`!` 修饰符、`dark:`、原始调色板色、硬编码色/阴影、`rounded-[Npx]`、`active:scale-90`、`backdrop-blur*`、`will-change-*` | 使用具体过渡属性、半透明纯色背景、`src/styles/global.css` 语义变量与标准阶梯类名                |
