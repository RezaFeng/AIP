# 参与贡献

感谢你参与 Y-Point。请先阅读 [项目首页](README.md) 和 [文档总览](docs/README.md)，了解功能、运行方式及当前边界。

## 提交问题与需求

通过仓库的 [Issues](https://github.com/ExileLine/y-point/issues) 描述问题或建议。报告问题时尽量提供：

- 使用的提交或版本、操作系统、Python / Node / Docker 版本及部署方式。
- 最小复现步骤、预期行为和实际结果。
- 脱敏后的错误类别、HTTP 状态、请求 ID 或 Run ID，以及必要的日志片段。

不要提交 API Key、访问令牌、Cookie、完整环境配置、私有文件或用户数据。安全问题只提供足以说明风险的最小描述，避免公开可利用细节和真实凭据。

## 准备开发环境

按 [本地开发](docs/local-development.md) 安装依赖、准备私有配置、升级数据库并创建首位管理员，再在项目根目录统一启动 API、worker 和前端：

```bash
uv run yp dev
```

已通过 `uv sync --locked` 安装项目并激活虚拟环境时，可直接使用 `yp dev`；`make dev` 是同一命令的快捷入口。部署使用 `uv run yp deploy --sandbox` 或激活环境后的 `yp deploy --sandbox`，纯 Docker 宿主机使用 `python3 -m ypoint_cli deploy --sandbox`，无需安装应用依赖。三种入口的条件与参数对照见 [统一 CLI](docs/cli.md#安装与入口)。

推荐 Linux/macOS 环境；现有开发启动器使用 POSIX 进程与文件锁接口。

主要目录：

| 目录 | 内容 |
| --- | --- |
| `app/api/v1`、`app/schemas` | HTTP 路由、认证授权和接口契约（单层按资源划分，禁止子包）。 |
| `app/services/<domain>` | 按 12 个核心业务域分包的业务逻辑层（`agents`、`artifacts`、`auth`、`knowledge`、`mcp`、`memory`、`providers`、`runtime`、`sessions`、`skills`、`tools`、`workspace`）。 |
| `app/models`、`app/db` | 按领域聚合根合并的业务模型（单层扁平）和数据库连接。 |
| `migrations` | Alembic 迁移与结构比较。 |
| `web/src` | Feature-First 两层结构：根目录仅留启动入口、`features/<domain>` 按 12 个业务域聚合页面与私有组件、`components/` 放跨业务域共享组件、`lib/` 与 `hooks/` 放基础设施与复用 Hook。 |
| `tests`、`web/scripts` | 服务端回归和浏览器验证脚本。 |
| `deploy`、`scripts`、`sandbox` | 容器配置、开发/部署入口和脚本运行环境。 |
| `docs` | 当前使用指南、接口契约、配置与设计参考。 |

## 代码约定

沿用目标模块现有风格，避免把无关重构、格式调整和功能变更混在一起。

Python：

- 使用 Python 3.12+；新文件保留仓库使用的 UTF-8、时间、作者及文件名头，作者填写实际贡献者。
- 新函数和公开路由写中文说明；路由使用既有成功响应、异常、权限与错误码约定。
- 单行最多 160 字符；结构需要换行时，同层参数或元素逐项独占一行，语法允许时保留尾逗号。非空字典字面量使用多行。
- 跨模块的有限业务取值按领域拆分为 `app/core/enums/<domain>.py`（保持 `app/core/enums/__init__.py` 为空并由调用方直接按子模块导入）；新增配置按参数前缀追加到 `app/core/config.py` 对应分组并映射进 `app/core/settings.py` 冻结领域配置对象，由 `app/api/` 或 `app/cli/` 装配注入 `app/services/`（服务层禁止导入或调用 `get_config()`）。
- Schema 字段提供中文 `description` 和有效 `examples`；模型字段和表提供中文注释。
- 持久化模型沿用 `CustomBaseModel` 与显式表名/表配置布局；按领域聚合根收拢在 `app/models/<domain>.py`（单层扁平，除 `base.py` 外禁止模型模块间互相导入，并在 `app/models/__init__.py` 登记），新增或变更结构提供对应 Alembic 迁移。关联采用现有 ID/关联表及业务校验约定。
- 服务层按业务域拆分为 `app/services/<domain>/<module>.py`，禁止在 `app/services/` 根目录平铺新业务文件，且 `app/services/__init__.py` 与所有 `<domain>/__init__.py` 必须保持空白禁止桶式重导出；外部模块禁止跨包导入内部解析器或底层适配器（具体边界守卫见 `tests/test_architecture_imports.py`）。

前端：

- 保持 Feature-First 两层目录结构：`web/src/` 根目录只保留 `main.tsx`、`App.tsx`、`ThemeProvider.tsx`，业务页面、域专属子组件与接口模块收拢在 `web/src/features/<domain>/`（`agents`、`auth`、`knowledge`、`memories`、`models`、`overview`、`runs`、`sessions`、`skills`、`tools`、`workflows`、`workspace`），禁止根目录平铺业务文件或域内深层嵌套；
- 跨目录导入统一使用 `@/*`（指向 `./src/*`），同目录使用 `./`，禁止添加桶式 `index.ts` / `index.tsx` 重导出；基础层 `lib/` 与 `hooks/` 禁止反向依赖 `features/`、`layout/` 或 `components/`，通过 `npm run check:arch` 静态检查。
- 复用现有 TypeScript 类型、接口封装、组件与设计变量；遵循 [组件约定](docs/web-component-guidelines.md)。
- 保留加载、空、错误、权限失效和版本冲突反馈，核对桌面与手机布局。
- 页面展示和 API 契约一起更新；模拟接口的浏览器验证与真实后端联调分别记录。

## 验证变更

先运行能覆盖变更风险的定向检查，命令与集成环境要求见 [数据库与测试](docs/testing.md)。不要把跳过的集成测试记为通过，也不要用模拟模型结果代表真实供应商效果。

涉及数据库时验证迁移和结构差异；涉及前端时运行生产构建，必要时运行相关浏览器脚本；涉及部署时验证 Compose 与实际启动路径。静态检查、前端构建和定向测试的常用命令已集中在测试文档。

避免对开发业务库、真实用户文件或收费供应商执行未隔离的测试。模型调用、外部写入及部署更新的验证范围应在 PR 中说明。

## 文档约定

- README 保留项目定位、主要能力、快速开始和文档入口。
- 接口、配置、使用步骤和限制更新对应 `docs` 专题；新增专题同步 [文档总览](docs/README.md)。
- 使用仓库相对链接，检查标题锚点、图片和源文件链接。示例使用读者可以自行配置的路径和参数。

## 提交 Pull Request

一个 PR 尽量解决一个明确问题。描述触发条件、修改后的行为、关键兼容性或迁移影响，以及实际运行的验证和未覆盖事项。

提交信息可使用 `feat(scope): 描述`、`fix(scope): 描述`、`docs(scope): 描述` 等形式。提交前检查差异，确保没有将 .env、.deployment、数据库、日志、依赖目录或私有测试材料加入版本管理。

项目许可证见 [MIT License](LICENSE)。
