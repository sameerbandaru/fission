# FISSION · Resume engineering work

Paste the following into Codex from the repository root.

---

Act as lead engineer and orchestrator. Use the local Claude Code CLI through
the existing Nexus Fireworks DeepSeek V4.1 Flash 1214 configuration for
implementation. Keep architecture, scope, review, integration, verification
and task accounting under your control. Work through all unblocked local
tasks in dependency order, one implementation assignment at a time.

Read AGENTS.md, PLANS.md, docs/tasks.csv, the corresponding backlog entries
and any handoff under docs. Inspect the actual working tree and preserve
existing changes. Distinguish the prototype from planned features. Start
with the first eligible Codex task. Skip blocked dependencies and continue
independent work. Do not invent a pass or make owner decisions.

Before delegating, verify the installed CLI and configured provider/model
without printing tokens or configuration contents. For each assignment give
the worker only the required project files, the task ID, applicable V/D/Q
criteria, the exact allowed change set, the failure case and the required
test. Prefer noninteractive, tool-free code proposals with explicit input
and no session persistence. Do not give it shell access, credentials or
permission to publish. Review the returned changes before applying them.
Verify the actual model in response metadata. If routing fails, report that
and continue safe independent work without silently changing providers.

Run the targeted negative tests and relevant local suites yourself. Return
a failed check with a focused correction request when useful. Inspect the
result and rerun until acceptance is met or a concrete blocker remains.
Update both task trackers, run python scripts/check_plan.py and record
sanitized evidence. Keep live, simulated and local results separate.

While unattended, use only local test environments, the authorized model
route and required dependency downloads. Do not spend boxd credits, push
images or repositories, submit forms, send messages or change account
settings. Never run the live demo without authorization for the target.
Clean up only resources created for your tests. Stop when all remaining
work requires owner action or unavailable infrastructure. Leave a short
handoff listing completed IDs, commands and results, blockers, changed files,
resource status and the next actionable step.
