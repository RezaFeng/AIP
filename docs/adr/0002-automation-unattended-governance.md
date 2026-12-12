# 0002: Unattended Automation Governance and Anti-Recursion Boundaries

Automation **Runs** execute headlessly without a live user watching, so we strip `ask_user_question` (native `pydantic_ai_harness.AskUser`) from automation toolsets, default tool write approvals to `wait_approval` backed by automation-scoped **Standing Grants** (reusing `ApprovalPolicyStore`), restrict `AutomationToolSource` strictly to human-initiated interactive root runs, never expose webhook secrets to LLM tool outputs, and auto-pause an **Automation** when its explicitly bound **Agent** is deleted instead of falling back to the system default orchestrator.

## Considered Options

- **Default `auto_approve` for all automations**: Simplifies unattended setup, but silently executes write tools or webhook-injected prompts without explicit user consent, violating Y-Point's write-governance contract.
- **Allowing `AutomationToolSource` inside subagents or automation runs**: Enables chained scheduling, but risks unbounded recursive automation creation loops.
- **Falling back to the system default Agent when a bound Agent is deleted** (as interactive sessions do): Causes scheduled runs to silently execute with different prompts, skills, and tools than configured.

## Consequences

- Interactive root chats can safely create and manage automations with a human confirmation card (`RunInterrupt`) showing the parsed Chinese schedule and next fire times before persisting.
- Users can choose per-automation between `wait_approval` (with revocable **Standing Grants**), `deny_unapproved` (never blocks in `INTERRUPTED`), or explicit `auto_approve` (still bounded by deployment `force_tool_approval`).
- Webhook automations created in chat return only the automation ID and metadata; plaintext secrets are generated and shown once exclusively through the Automation management API (consumed by external frontends such as `nashu-aip`).
