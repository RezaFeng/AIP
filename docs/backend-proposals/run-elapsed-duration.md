# 提案：主对话消息与运行摘要透出运行开始/结束时间与总耗时字段

> 状态：已提交 [RezaFeng/AIP#31](https://github.com/RezaFeng/AIP/issues/31)
> 提出方：南枢前端（nashu-aip）。基线：y-point `f1066f7`。

## 1. 业务场景

在个人对话与多人协作群中，一轮复杂任务的执行可能持续数秒、数分钟乃至数小时（包含模型深度思考、多步工具调用、子代理委派或人工审批）。前端需要在以下场景准确、持久地展示运行耗时：

1. **运行完成后持久展示总耗时**：无论是完成、失败、取消还是超时，刷新页面或回看历史对话时均应展示该轮的真实总耗时（前端已统一支持按「秒 → 分 → 小时 → 天」进位展示）。
2. **实时计时与历史总耗时口径一致**：运行中前端从开始执行时刻实时计时，结束后转为历史视图，两者口径应保持一致，不出现刷新前后耗时跳变。
3. **排除排队等待时间**：当用户在前一轮尚未结束时连续提交排队任务，实际执行耗时应从进入 `running` 开始计算，避免把排队等待时间算入 AI 执行耗时。
4. **刷新页面后进行中任务的准确续计**：页面在长耗时任务运行中途刷新时，前端可直接基于服务端权威的 `started_at` 接着计时，而非从 0 秒重新开始或混入排队时长。

## 2. 现状限制与代码位置

目前后端数据库已落盘运行结束时间 `finished_at`，但主对话消息、运行详情与协作群运行摘要接口尚未透出，且缺少记录首次进入 `running` 时间的 `started_at` 字段：

1. `app/models/run.py`（第 164 行）：
   - `AgentRun` 表已有 `create_time` 与 `finished_at`，但尚无首次进入 `running` 态的 `started_at` 列（若直接以 `create_time` 计算耗时，会把排队等待时长混入执行耗时）。
2. `app/services/runs/lifecycle.py`（第 605–623 行）：
   - 状态转换统一写入 `finished_at = (run.finished_at or now) if state in TERMINAL_STATES else run.finished_at`，但首次转为 `RunState.RUNNING` 时未记录 `started_at`。
3. `app/schemas/agent_session.py`（第 306–344 行）与 `app/services/sessions/protocol.py`（第 497–579 行）：
   - `SessionMessageOut` 仅包含消息自身的 `created_at`，未透出所属运行的 `run_started_at`、`run_finished_at` 或 `elapsed_ms`（作为对比，同文件中的 `SubagentRunSummaryOut` 第 203–204 行、`SubagentThreadTurnOut` 第 268–269 行均已透出 `finished_at`）。
   - 若前端强行用 `assistant.created_at - user.created_at` 估算，一方面会把排队等待时长算进去，另一方面在失败/取消/超时且未产生 assistant 消息的轮次上完全无法计算。
   - 值得注意的是，`protocol.py` 第 497–514 行本身已经按 `AgentRun.id.in_(run_ids)` 批量查询 `AgentRun`，顺带投影时间字段不会引入额外 SQL 查询。
4. `app/schemas/run.py`（第 89–132 行）：
   - `RunOut` 与 `RunOut.from_run` 仅返回 `created_at`、`updated_at`，未透出 `started_at`、`finished_at`、`elapsed_ms`。
5. `app/schemas/space.py`（第 492–556 行）与 `app/services/spaces/timeline.py`（第 771–800 行）：
   - `SpaceRunSummaryOut` 仅返回 `created_at`、`updated_at`，未透出 `started_at`、`finished_at`、`elapsed_ms`。

## 3. 建议的接口与数据结构

### 3.1 `AgentRun` 增加可空 `started_at` 列并沉淀统一耗时计算

1. 在 `app/models/run.py` 的 `AgentRun` 中新增可空字段：
   ```python
   started_at: Mapped[datetime | None] = mapped_column(
       ShanghaiDateTime(),
       nullable=True,
       comment="运行首次进入执行态（running）的时间",
   )
   ```
2. 在 `app/services/runs/lifecycle.py`（第 605–623 行状态更新处）补充：
   ```python
   "started_at": (run.started_at or now) if state == RunState.RUNNING else run.started_at,
   ```
   中断恢复后再次进入 `running` 时保留首次 `started_at` 不覆盖。
3. 提供统一耗时计算辅助函数（作为 SSOT）：
   ```python
   def compute_run_elapsed_ms(
       *,
       create_time: datetime | None,
       started_at: datetime | None,
       finished_at: datetime | None,
   ) -> int | None:
       if finished_at is None:
           return None
       origin = started_at or create_time
       if origin is None:
           return None
       return max(0, int(round((finished_at - origin).total_seconds() * 1000)))
   ```
   - 仅在进入终态（`finished_at is not None`）时返回非负整数毫秒 `elapsed_ms`；
   - 历史记录 `started_at` 为空时自动回退 `create_time`。

### 3.2 `RunOut` 与 `SpaceRunSummaryOut` 新增可选时间与耗时字段

在 `app/schemas/run.py` 的 `RunOut` 与 `app/schemas/space.py` 的 `SpaceRunSummaryOut` 中新增：

```python
started_at: UtcDatetime | None = Field(
    default=None,
    description="运行首次进入执行态的时间（UTC）；尚未开始执行或历史数据为空",
    examples=["2026-12-16T12:00:01Z", None],
)
finished_at: UtcDatetime | None = Field(
    default=None,
    description="运行进入终态的时间（UTC）；运行中为空",
    examples=["2026-12-16T12:01:25Z", None],
)
elapsed_ms: int | None = Field(
    default=None,
    ge=0,
    description="运行进入终态后的总耗时（毫秒）；进行中为空",
    examples=[84000, None],
)
```

- 进行中任务：前端可通过 `started_at` 在页面刷新或断线恢复时继续准确计时；
- 已结束任务：前端直接消费 `elapsed_ms` 展示总耗时。

### 3.3 `SessionMessageOut` 新增所属运行时间与总耗时字段

在 `app/schemas/agent_session.py` 的 `SessionMessageOut` 中新增：

```python
run_started_at: UtcDatetime | None = Field(
    default=None,
    description="消息所属运行首次进入执行态的时间（UTC）",
    examples=["2026-12-16T12:00:01Z", None],
)
run_finished_at: UtcDatetime | None = Field(
    default=None,
    description="消息所属运行进入终态的时间（UTC）",
    examples=["2026-12-16T12:01:25Z", None],
)
elapsed_ms: int | None = Field(
    default=None,
    ge=0,
    description="消息所属运行进入终态后的总耗时（毫秒）",
    examples=[84000, None],
)
```

- 在 `app/services/sessions/protocol.py`（第 497–579 行）既有按 `run_ids` 批量查 `AgentRun` 的查询中顺带选择 `AgentRun.create_time`、`AgentRun.started_at`、`AgentRun.finished_at`，对同一 `run_id` 下的 `user` 与 `assistant` 消息同步填充上述字段（确保失败、取消、超时等没有 `assistant` 消息的轮次也能拿到 `elapsed_ms`）。
- 可选增强：`SubagentRunSummaryOut` 与 `SubagentThreadTurnOut` 也可同步补充 `started_at` 与 `elapsed_ms`，使主对话、子代理、协作群三处口径完全一致。

## 4. 兼容与安全考虑

- **完全向后兼容**：所有新增 API 字段均为可选且默认 `None`，老版本前端和历史数据无需任何迁移改造；新增数据库列 `started_at` 为可空列，迁移无锁表与数据回填风险（历史记录自动回退 `finished_at - create_time`）。
- **无额外性能负担**：`SessionMessageOut` 与 `SpaceRunSummaryOut` 均在已有 `AgentRun` 批量查询中直接读取字段并做内存减法，零额外 SQL 查询。
- **权限与安全边界**：仅暴露调用方本就有权访问的运行起止时间与脱敏总毫秒数，沿用现有会话、协作空间与运行鉴权，不涉及模型内部明细或跨租户信息泄露。
- **前端联调预期**：南枢前端已在 `src/utils/format.ts` 与 `src/features/chat/RunProcess.tsx` 完成秒/分/小时/天四级自适应展示；待后端本提案落地后，前端同步 OpenAPI 类型并在 `buildTurnsFromMessages`、`applyFrame` 与协作群视图直接消费 `elapsed_ms` / `started_at` 即可。
