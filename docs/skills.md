# Skill 文件包与受管脚本

[文档总览](README.md) · [项目首页](../README.md)

Skill 接口契约与字段校验以 [app/api/v1/skills.py](../app/api/v1/skills.py)、[app/api/v1/skill_packages.py](../app/api/v1/skill_packages.py) 及 [app/schemas/skill_package.py](../app/schemas/skill_package.py)（在线 OpenAPI `/docs`）为唯一真相源；运行时打包、发布、授权与工具加载实现位于 [app/services/skills/](../app/services/skills/)。

## 文件包结构与编辑发布边界

- **入口与目录**：每个 Skill 必须包含根目录 `SKILL.md`（YAML frontmatter 含 `name`、`description` 及可选 `allowed-tools`），按需附加 `references/`（文本参考）、`scripts/`（Python/Bash 受管脚本）、`assets/`（静态资源）与可选 `y-point.yaml`（声明 `scripts` 入参/依赖与 `required_tools`）。原固定 DOCX 报告模板功能已下线（见迁移 [103_drop_skill_templates_and_answer_artifacts.py](../migrations/versions/103_drop_skill_templates_and_answer_artifacts.py)）。
- **草稿与不可变版本**：所有编辑与 ZIP 导入先写入私有草稿，每次写入均按 `expected_revision` 做乐观并发比较（冲突返回 HTTP 409）。未发布草稿不可关联 Agent；发布在同一事务中固化全部文件清单与脚本摘要生成不可变版本，历史 Agent/Run 绑定固定版本不随草稿漂移。
- **私有存储与校验**：文件内容存储在私有本地目录或 S3，经 `yp_artifact`（`source=skill_resource`）以随机 `storage_key` 索引，下载和预览逐次复核授权与 SHA-256；ZIP 导入拒绝加密压缩、符号链接、目录逃逸与大小写冲突。

## 运行时渐进加载、沙箱资产同步与权限约束

- **统一加载工具**：[app/services/skills/tool_sources.py](../app/services/skills/tool_sources.py) 注册 `SkillToolSource` 与 `SkillScriptRunnerToolSource`，提供 `load_skill`（按名称或 ID 分页读取 `SKILL.md` 及包内文本参考）与 `search_skills`（存在未挂载可见 Skill 时暴露的目录检索）。
- **静态资产水合**：已挂载 Skill 的 `assets/`、`references/`、`scripts/` 在运行期自动同步挂载至会话沙箱 `/workspace/skills/<skill_name>/`，由模型通过代码执行工具（`execute_python` / `execute_bash`）按需读取并生成交付产物，再经 `publish_workspace_file` 显式发布。
- **权限只缩不扩**：`required_tools` 与 `allowed-tools` 仅与 Agent 已显式授权的工具取交集，Skill 本身绝不授予新工具或宿主机权限；每次加载、资源读取与受管脚本执行均实时复核当前可见性与启停状态，停用或转私有立即拦截。
- **受管脚本验证**：配置在 `y-point.yaml` 中的受管脚本须先完成依赖准备与试运行验证方可发布，验证结果绑定整个文件包摘要；包内任意文件变动后须重新验证。脚本通过 stdin/stdout 交换有界 JSON，不自动把临时文件发布为会话产物。
