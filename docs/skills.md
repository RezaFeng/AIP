# Skill 技能包

[文档总览](README.md) · [沙箱与工作区](sandbox-and-workspace.md)

如果把几十份操作手册和脚本一股脑塞进系统提示词，既浪费 token 又容易干扰模型。Loom 把技能管成只读、不可变的 ZIP 版本包：平时只给模型看轻量目录，等它真要用到某项技能时，再按需读取对应的 `SKILL.md` 和参考文件。

```mermaid
flowchart LR
    ZIP["上传标准 Skill ZIP"] --> CHK["安全解压校验 (防炸弹 / 符号链接 / 越界)"]
    CHK --> S3["存入 S3 不可变版本 (v1..vN)"]
    S3 --> VER["切换 current_version 秒级回滚或批量升级"]
    VER -->|"有沙箱"| MNT["只读挂载到 /skills/<name>/"]
    VER -->|"无沙箱"| VIEW["提供只读本地包视图"]
    MNT --> HAR["按需读取 SKILL.md 与 references/"]
    VIEW --> HAR
```

## 规范与发布流程

- **标准目录**：遵循开放 Agent Skills 规范，包内包含根目录 `SKILL.md`（YAML 头里写 kebab-case `name`、`description` 和可选 `allowed-tools`，禁止 YAML 锚点），按需带 `references/`、`scripts/` 和 `assets/`。导入时会自动剥离最多 5 层单一外层目录，忽略 `__MACOSX`、`__pycache__`、`.DS_Store` 等杂项，统一重打包为 `<skill-name>/SKILL.md`。可通过 `GET /api/v2/skills/template` 下载模板。
- **不可变版本仓库**：不提供在线改包和草稿。支持单批上传 1~10 个 ZIP（单包上限 `32 MiB`）原子发布 `v1`，上传新版追加不可变版本，修改 `current_version` 直接回滚；也能巡检并批量升级 Agent 绑定的过期技能版本。
- **解压与读取安全**：流式解压时累计真实解压字节数防范 ZIP 炸弹，拒绝加密包、符号链接、绝对路径和隐藏路径段；导出与读取每次都复核可见性、启停状态和 SHA-256。

## 运行期按需加载

- 本轮没有挂载技能时跳过注册，不会白白启动沙箱。
- 启用沙箱时，挂载的技能包按内容哈希只读铺到 `/skills/<skill_name>/`（与 `/input`、`/workspace` 并列，不占 `/workspace` 配额，也不打包进休眠快照），里面的 `scripts/` 可在无外网隔离工作区直接执行。
- 未启用沙箱时，通过只读视图直接向 `pydantic_ai_harness.Skills` 暴露 `load_capability` 和 `read_skill_file` 工具。停用或转为私有后会立即拦截后续读取。

## 平台内置技能同步

仓库在 `sandbox/skills/` 下维护与沙箱镜像工具配套的平台内置技能源码（例如 `sandbox/skills/officecli/SKILL.md`）。初始化管理员后，可执行运维命令幂等打包、发布为 `scope=platform` 并授权 `PLATFORM_ALL`（默认同时以自动跟随版本的方式绑定到各用户的个人默认主控智能体 `Leader Agent`）：

```bash
python -m app.ops sync-platform-skills
```

内容哈希未变化时跳过发版；需要仅发布而不自动绑定默认主控时，追加 `--no-bind-default-agent`。

## 源码与配置速查

- 路由：[app/api/v2/skills.py](../app/api/v2/skills.py)、[app/api/v2/agents.py](../app/api/v2/agents.py)（绑定巡检与升级）
- 领域服务：[app/services/skills/](../app/services/skills/)（`package.py`、`registry.py`、`bindings.py`、`tool_source.py`）
- 主要表：`loom_skill`、`loom_skill_version`、`loom_agent_skill`、`loom_run_skill`
