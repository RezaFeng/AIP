# Skill 不可变包与原生加载

[文档总览](README.md) · [项目首页](../README.md)

Skill 接口契约与字段校验以 [app/api/v2/skills.py](../app/api/v2/skills.py) 及 [app/schemas/skill.py](../app/schemas/skill.py)（在线 OpenAPI `/docs`）为唯一真相源；4 个平铺领域模块位于 [app/services/skills/](../app/services/skills/)（`package.py`、`registry.py`、`bindings.py`、`tool_source.py`）。

```mermaid
flowchart LR
    ZIP["标准 Skill ZIP (SKILL.md + references/scripts/assets)"] --> SEC["parse_skill_zip 纵深安全校验 (防炸弹/符号链接/穿越)"]
    SEC --> S3["S3 不可变版本存储 (v1..vN) + SHA-256 本地缓存"]
    S3 --> VER["O(1) current_version 回滚与 Agent 绑定升级"]
    VER -->|"启用沙箱 (主路径)"| MNT["只读水合 /skills/<name>/ (operator 级)"]
    VER -->|"无沙箱回退"| MEM["_MountedSkillPackagesBackend 只读视图"]
    MNT --> HAR["pydantic_ai_harness.Skills 渐进披露"]
    MEM --> HAR
```

## 1. 不可变标准 ZIP 包仓库

- **标准目录结构**：严格对齐开放 Agent Skills 规范，每个 Skill 包须包含根目录 `SKILL.md`（YAML frontmatter 含 kebab-case `name`、`description` 与可选 `allowed-tools`，禁止 YAML 锚点/别名），按需附带 `references/`、`scripts/` 与 `assets/`。导入解包支持最多 5 层单一外层包裹目录自动剥离直至命中 `SKILL.md`，并自动忽略 `__MACOSX`、`__pycache__`、`*.pyc`、`*.pyo`、`.DS_Store`、`._*`、`Thumbs.db`、`desktop.ini` 等系统与编译缓存杂项；落盘后统一重打包为单根 `<skill-name>/SKILL.md`。可通过 `GET /api/v2/skills/template` 下载入门模板 ZIP。
- **单规范 ZIP 不可变发布与 O(1) 回滚**：平台采用只读包仓库模式（不提供在线文件编辑与草稿）：
  - `POST /api/v2/skills` 批量导入标准 ZIP（`files` 字段，单批 1~10 个，单包最大 32 MiB）并逐包独立原子发布 `v1`，返回 `SkillBatchImportOut(items, failed)`（有成功项时返回 `201`，整批均失败时返回 `200` 及逐文件失败明细）；
  - `POST /api/v2/skills/{skill_id}/versions` 上传新版 ZIP 发布不可变新版本；
  - `POST /api/v2/skills/{skill_id}/update` 更新元数据或 O(1) 无复制回滚 `current_version`；
  - `GET /api/v2/skills/{skill_id}/versions/{version}/archive` 导出单根 ZIP，`GET /api/v2/skills/{skill_id}/versions/{version}/files` 只读查看或下载包内单文件；
  - `GET /api/v2/agents/{agent_id}/bindings/health` 与 `POST /api/v2/agents/{agent_id}/bindings/upgrade` 巡检并批量升级 Agent 绑定的过期 Skill 版本。
- **纵深安全校验**：[app/services/skills/package.py](../app/services/skills/package.py) 在流式解压时累计真实解压字节数防范 ZIP 炸弹，拒绝加密归档、符号链接、绝对路径/目录逃逸、隐藏路径段与前缀冲突；导出与读取逐次复核可见性、启停状态与包 SHA-256，本地内容寻址缓存目录采用原子重命名保证完整性。

## 2. 基于 `pydantic_ai_harness.Skills` 的原生渐进披露

[app/services/skills/tool_source.py](../app/services/skills/tool_source.py) 直接将运行期挂载的技能包委托给原生 **`pydantic_ai_harness.Skills`** 能力：

- **零冷启动按需装配**：若当前运行未挂载任何 Skill，直接跳过注册（不触发任何沙箱启动或文件水合）。
- **沙箱运行（主路径）**：[app/services/skills/bindings.py](../app/services/skills/bindings.py) 的 `load_sandbox_skill_manifest` 将本轮挂载的全部 `RunSkill` 不可变版本按内容哈希只读水合至独立顶层目录 `/skills/<skill_name>/`（与 `/input`、`/workspace` 并列，在 `AuthorityWorkspace` 中标记为 `operator` 级只读内容，不占用 `/workspace` 配额且不进入休眠快照）。由原生 `Skills(directories=("/skills",), read_files=True)` 向模型提供轻量索引及 `load_capability`、`read_skill_file` 工具，实现 `SKILL.md` 与 `references/` 按需渐进读取。
- **无沙箱回退路径**：当运行未启用沙箱但挂载了 Skill 时，通过轻量只读 `_MountedSkillPackagesBackend`（实现 `WorkspaceBackend` / `SupportsFilesystem`）为原生 `Skills` 提供本地包目录的只读视图。
- **包内脚本执行与权限边界**：技能包内的 `scripts/` 在启用代码沙箱的会话中可直接经 `execute_python` 或 `run_command` 在无外网隔离工作区执行；每次挂载与读取均实时复核 Skill 启停与可见性，停用或转私有立即生效。
