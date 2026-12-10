# Skill 不可变包与渐进披露

[文档总览](README.md) · [项目首页](../README.md)

Skill 接口契约与字段校验以 [app/api/v1/skills.py](../app/api/v1/skills.py) 及 [app/schemas/skill.py](../app/schemas/skill.py)（在线 OpenAPI `/docs`）为唯一真相源；运行时不可变包解析、缓存、授权、沙箱水合与工具源实现位于 [app/services/skills/](../app/services/skills/)（`package.py`、`registry.py`、`bindings.py`、`tool_source.py`）。

## 不可变标准包规范

- **标准目录结构**：严格对齐开放 Agent Skills 规范，每个 Skill 包必须包含根目录 `SKILL.md`（YAML frontmatter 含 kebab-case `name`、`description` 及可选 `allowed-tools`，禁止 YAML 锚点/别名），按需附加 `references/`（参考资料）、`scripts/`（Python/Bash 脚本）与 `assets/`（静态资源）。
- **单规范 ZIP 不可变发布**：平台采用只读包仓库模式（不提供在线文件编辑与草稿保存）。通过 `POST /api/v1/skills/import` 首次导入 ZIP 或 `POST /api/v1/skills/{id}/versions` 上传新版 ZIP 直接生成不可变版本；每个版本仅以单个规范 ZIP 存入 `yp_artifact`（`source=skill_resource`）并落库轻量元数据与目录清单 `manifest`，支持 `PATCH /api/v1/skills/{id}` 对 `current_version` 进行 O(1) 无复制回滚。
- **纵深安全校验**：ZIP 解析在流式读取过程中累计真实解压字节数（防范伪造头部 ZIP 炸弹），拒绝加密归档、符号链接、绝对路径/目录逃逸、隐藏路径段、大小写与文件/目录前缀冲突；下载与预览逐次复核可见性授权与包 SHA-256，本地内容寻址缓存目录通过临时目录原子重命名保证完整性。

## 三层渐进披露与运行时解耦

- **L1 轻量元数据目录**：运行启动时零包体与零文件 I/O，单条标量 JOIN 查询已挂载 Skill 摘要，经 `SkillToolSource`（[app/services/skills/tool_source.py](../app/services/skills/tool_source.py)）的 `ToolSpec.prompt_fragment` 注入确定性排序、预算封顶的 `<available_skills>` 目录索引；若用户存在未挂载的可见 Skill，同时暴露支持多词加权检索的 `search_skills`。
- **L2 按需指令加载与抗压缩保护**：模型调用控制面工具 `load_skill` 按需读取剥离 frontmatter 后的 `SKILL.md` 正文与分组资源清单（`references/`、`scripts/`、`assets/`），或按路径分页读取任意文本资源；首次激活技能时持久化标记 `yp_run_skill.activated = true`（若为动态发现的可见 Skill 同时幂等固定其当前版本）并通知沙箱按需增量水合。`load_skill` 返回通用高优先级保护标记与重载提示，在长上下文第一级观测遮蔽中优先保留，避免技能规范被过早折叠。
- **L3 激活态只读沙箱挂载与脚本执行**：仅在技能经 `load_skill` 激活且会话沙箱启用时，通过 `SandboxSessionManager` 将对应版本的静态资产与脚本按内容哈希差量水合至独立顶层只读目录 `/skills/<skill_name>/`（与 `/input` 并列，bwrap 内核 `--ro-bind` 只读挂载，不占 `/workspace` 配额，休眠快照与工作区变更追踪天然隔离）；包内 `scripts/` 可在会话沙箱中由 `execute_python` / `execute_bash` 直接调用，或经无状态断网只读工具 `run_skill_script` 执行。
- **权限只缩不扩与实时撤权**：`allowed-tools` 对已挂载与动态激活的 Skill 统一生效，且仅与 Agent 已显式授权的工具取交集，绝不授予额外工具权限；每次 `load_skill`、`run_skill_script` 及沙箱/文件访问均实时复核 Skill 启停与可见性，停用或转私有立即拦截。
