# Y-Point

Enterprise AI agent workbench for authoring specialized agents, running multi-turn conversations, and executing unattended background automations.

## Language

### Core Execution

**Agent**:
A configured AI assistant owned by a user (or the platform-wide system default orchestrator) with instructions, model preferences, skills, tools, and MCP connections.
_Avoid_: Bot, Assistant

**Session**:
A persistent conversation context tied to a single checkpoint thread and sandbox workspace.
_Avoid_: Chat, Thread, Conversation

**Run**:
A single queued, executing, interrupted, or completed invocation of an **Agent** within a **Session**.
_Avoid_: Execution, Invocation, Turn

**TaskList**:
The dynamic step checklist maintained by an **Agent** during a single **Run**.
_Avoid_: TodoList, Plan

### Automations

**Automation**:
A persistent rule owned by a user that binds a trigger, target **Agent**, instruction prompt, and unattended governance policy into an independently toggleable work unit.
_Avoid_: Task, Job, CronJob, ScheduledTask

**Automation Dispatch**:
An audit record created when an **Automation** fires on a schedule slot, inbound webhook, or manual trigger, capturing the dispatch outcome (dispatched, skipped, missed, or failed) and linking to the resulting **Session** and **Run**.
_Avoid_: AutomationRun, Execution, TriggerLog

**Standing Grant**:
A persistent, revocable tool approval granted by a user to a specific **Automation**, allowing future **Runs** of that **Automation** to invoke the approved tool without interrupting for manual confirmation.
_Avoid_: AutoApprove, Whitelist

**Automation Inbox**:
The in-app workspace view aggregating recent **Automation Dispatch** results, unread items, failure alerts, and pending approvals across all of a user's **Automations**.
_Avoid_: NotificationCenter, RunFeed
