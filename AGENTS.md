# FISSION agent guide

Applies to the entire repository. FISSION branches a cooperative application and
PostgreSQL pair on Virtax while preserving an unfinished transaction. The first
live milestone is F10. Four VMs must demonstrate a child commit while the
original transaction stays open.

## Apply the judging criteria

Use the [PRD evidence table](docs/05-prd.md#judging-criteria-and-release-evidence)
when choosing work and reviewing results. The organizers judge what the entry
does with Virtax (V), problem difficulty (D) and implementation quality (Q).
Presentation and business idea receive no credit under the supplied rules.

- Before starting a feature, identify its criterion, baseline, specific hard
  case or failure mode and observable acceptance test. For support work,
  identify the task or hand-in requirement it enables.
- When choosing between eligible tasks, prioritize unresolved live feasibility,
  correctness and reproducibility over visual polish. Keep console and CLI
  controls that let the operator exercise and inspect the engineering.
- At handoff, state what changed beyond the baseline and link the test or
  sanitized evidence. Flag unverified claims. Never infer a score from tags.
  Run `python scripts/check_plan.py` after changing the plan or tracker.

## Start a task

1. Read [PLANS.md](PLANS.md) and the relevant row in the
   [engineering backlog](docs/06-engineering-backlog.md). Check the requested
   task against its dependencies and acceptance evidence. When asked to continue
   generally, choose the first unblocked Codex task. Keep one implementation
   task active at a time.
2. Check the working tree and current implementation. Preserve unrelated edits.
   Use [README.md](README.md) for runnable commands. The
   [PRD](docs/05-prd.md) and [architecture](docs/02-architecture.md) describe
   the target. Verify a feature exists before relying on it.
3. For changes to the console or CLI, follow the
   [application flow](docs/04-application-flow.md) and review the
   [offline wireframes](docs/03-wireframes.html). Keep sample data visibly
   labeled and separate from live evidence.

## Code and checks

| Area | Entry points | Check |
|---|---|---|
| Coordinator and Virtax SDK | `demo.mjs`, `demo.test.mjs` | `npm test` uses the SDK test server with synthetic guest replies |
| Transport and database | `relay.py`, `probe.py` | `python probe.py` swaps links during three separate transactions |
| Guest protocol | `guest.py`, `smoke.py` | `python smoke.py` exercises both roles in one process |
| Guest image | `Dockerfile`, `start.sh` | Build locally and check both roles when changing guest packaging |

Use Node 22+, Python 3.11+ and PostgreSQL 15+ with `initdb` and `pg_ctl` on
PATH. Install with `npm ci` and `python -m pip install -r requirements.txt` in
a virtual environment. Run Python probes as a regular user. They create a
temporary PostgreSQL cluster on loopback. The smoke test needs port 7811.

Run checks relevant to the change. Run all three local suites for changes
crossing the coordinator and guest boundary. Add regression tests for failure
paths. For UI work, verify desktop and mobile layouts, keyboard operation,
disconnected state and duplicate actions. For documentation, check referenced
files, commands and task IDs. Report skipped checks and why.

## Correctness rules

- Support the [documented workload](docs/01-system-design.md) only. The v1 pair
  admits one synchronous session and finishes the active query before sealing.
  The approved contention workload ([docs/10-contention.md](docs/10-contention.md))
  admits exactly `db`, `app-a` and `app-b` with two registered sessions and may
  seal only app-b's registered update while it waits on app-a under the R20
  delivery and wait-edge checks. The opt-in `transport=framed` contention mode
  ([docs/11-framed-contention.md](docs/11-framed-contention.md)) may additionally
  hold one genuine app-a response frame before local delivery under the R22/R23
  receipt, release and reconciliation rules; no other unfinished query is
  admitted. Cover the first barrier operation with recovery handling.
- Require both registered roles, the expected epoch and link generation, quiet
  endpoints and reciprocal byte counts. Byte counts alone cannot establish SQL
  completion. Reject missing, stale or ambiguous receipts.
- Publish a group only after both points are ready, healthy and mapped to the
  correct source VMs and boot disks, and the resumed source passes verification.
  An incomplete group must never be forkable.
- Create a private network per pair with egress disabled before start. Use
  independent writable boot copies and a fresh relay ticket. Verify app PID,
  memory nonce, backend PID, XID, temporary UUID and balances before decisions.
- Keep CLI and browser mutations behind one coordinator. Never blindly retry
  a debit, commit or ambiguous provider operation. Reconcile first. If evidence
  is inconclusive, block the affected action and report the uncertainty.
- For a debit of 100 from 1,000, verify 900 inside the source and 1,000 through
  its observer. Child observers must read 900 after commit, 1,000 after rollback
  and 700 after another 200 debit and commit. Recheck the source and siblings.

## Live infrastructure and publication

- The owner controls provisioning, spending, image publication, public release
  and submission. Work within existing authorization. The plan alone grants
  no permission to spend credits or publish artifacts.
- Plan for one boxd host and $30 total. The proposed caps are $8 for feasibility,
  $16 for integration and $6 for recording. Confirm the actual tariff, remaining
  balance and stop time before paid work. Removing guests leaves the host allocated.
- Treat `npm run demo` and `npm run demo -- --fail-after-db` as live operations.
  They create resources and attempt to destroy the entire demo, including its
  source. Use a disposable, authorized cluster and synthetic data only.
- Keep `VIRTAX_API`, `VIRTAX_API_KEY` and `FISSION_IMAGE` in the host environment.
  Never expose credentials or relay tickets in logs, reports, fixtures or commits.
- Record the cluster identity and baseline inventory. Track exact resource IDs.
  Remove only proven run-owned resources in reverse dependency order. Check
  inventory afterward and report any unresolved IDs. Never delete by prefix alone.

## Finish and hand off

For tracked work, update the [backlog](docs/06-engineering-backlog.md) and
[CSV](docs/tasks.csv) together. Include the task ID in evidence filenames and
any requested commits. Close a task only when its acceptance check passes.
Keep simulated, local PostgreSQL and live Virtax results distinct. Only live
evidence can close a live milestone.

Summarize the task ID, changes, checks and remaining risks. For blocked work,
record the failing check and next diagnostic. For live sessions, include known
spend, host billing status and unresolved resources. Update the runbook when
commands or prerequisites change.
