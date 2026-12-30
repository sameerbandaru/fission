# FISSION · Delivery plan

**Target** — Give a developer an interactive web console and CLI that branch an unfinished PostgreSQL transaction across real Virtax microVMs. The public demonstration should let a judge vary the debit, observe independent results and inspect the evidence.

**Current state** — [Phase 5](docs/09-phase5.md) passed F76 discovery and independent replay on live Virtax. Both runs returned to empty inventory. See the [handoff](docs/handoff.md).

## Coordinated contention · W1 and W2

The [contention specification](docs/10-contention.md) defines a three-VM source, two registered sessions and three independent resolutions through the existing coordinator. F43–F44 demonstrate the workload separately. F84 exercises the shared path with real local SQL and simulated provider resources. [F85](docs/evidence/F85-live-virtax-coordinator.json) passed one integrated live run on 2026-12-29. The v1 completed-query rule still applies to the shipped pair.

1. [F77–F80](docs/06-engineering-backlog.md#phase-6--coordinated-contention) define the workload rules and verify the blocked query and all three participants through capture and restore.
2. F81–F82 give each branch one ordered resolution with per-session receipts and restart recovery. F83–F84 cover the shared clients, report and local failure tests.
3. F85 verified all three restored wait edges and independent outcomes. Repeat runs require fresh authorization. F35–F36 remain independent.

Allow 26 engineering hours locally and 2 for live verification, excluding troubleshooting. These are unscheduled estimates. Keep one implementation task active at a time. Framed transport (W3), spec execution (W4), the claim registry (W5) and recursive checkpoints (W6) are separate follow-ups.

## Framed contention · W3 (Phase 7)

The [Phase 7 specification](docs/11-framed-contention.md) defines an opt-in framed contention transport that preserves one genuine PostgreSQL response frame held before local delivery while app-b remains blocked on app-a's row lock. F86–F91 passed local gates: real-PostgreSQL held-frame witness, bounded framed transport and guest packaging, framed capture/recovery, restore with exactly-once release, shared clients/report and three consecutive local coordinator runs (docs/evidence/F91-local-framed.json). F92 passed one authorized live 12-VM framed-contention run on 2026-12-30 (docs/evidence/F92-live-virtax-framed.json): 4 releases, 600/700/900, source 1,000 with edge intact, isolation controls and baseline cleanup; host hibernated, $0.52 estimated org usage. One live demonstration is claimed; repetition is not. The pair and quiet contention rules remain in force.

## Design package

1. [System design](docs/01-system-design.md) covers boundaries, correctness assumptions, cost and fallback.
2. [Architecture](docs/02-architecture.md) defines components, persistence, API, protocol and recovery.
3. [Clickable wireframes](docs/03-wireframes.html) show six sample screens. [Desktop preview](docs/preview-1440.png) and [mobile preview](docs/preview-390.png) show the comparison.
4. [Application flow](docs/04-application-flow.md) maps console actions to CLI commands and state transitions.
5. [PRD](docs/05-prd.md) defines the supported workload, measurable outcomes and excluded features.
6. [Task allocation](docs/06-engineering-backlog.md) lists dependencies, estimates and acceptance checks. [CSV for import](docs/tasks.csv).

## Engineering decisions

Use the [judging criteria and release evidence](docs/05-prd.md#judging-criteria-and-release-evidence) to decide what earns time. Protect Virtax integration (V), the hard distributed-session problem (D) and implementation quality (Q). Keep required hand-in work in the schedule. Cut decorative work first.

| Review | Decision | Evidence required |
|---|---|---|
| F11 · Feasibility | Proceed with distributed branching or narrow scope | Real four-VM lineage, matched pre-decision session proof and independent readings. |
| F29–F31 · Acceptance | Validate the full claim | Two debit values, isolation controls, fault drills, repeat runs, cold versus restore timings and clean inventory. |
| F32–F34 · Release | Approve only substantiated claims | Review V, D and Q evidence against the PRD, then rehearse the CLI from a fresh checkout. |

Use `python scripts/check_plan.py` to check task mappings and tracker consistency. The check validates the plan structure. Live results still require review.

## Work allocation

You own the boxd account, budget, access, scope decisions, design review, release and submission. Codex owns implementation, diagnostics, tests, evidence collection and documentation once access is available. This is a proposed schedule. No work has been scheduled to run unattended.

| Target IST | Exit condition | Owner hours | Codex hours |
|---|---|---:|---:|
| Dec 26 | Baseline, image and four-VM probe prepared. Start a paid session only when ready. | 1.5 | 6 |
| Dec 27 | Four-VM proof and decision on scope | 1 | 5.5 |
| Dec 28 | Durable state and guarded relay protocol | 0 | 8 |
| Dec 29 | Verified restore, decision safety and reconciliation | 0 | 8.5 |
| Dec 30 | Console and CLI share one coordinator | 0 | 7.5 |
| Dec 31 | Eight-guest run and fault drills | 0.5 | 7.5 |
| Jan 1 | Repeatable results, release freeze and rehearsal | 1.5 | 4 |
| Jan 2 | Recording, public links and hand-in | 2.5 | 0 |

## Start here

**You** can begin F01 and F13 immediately. Check actual pricing, storage costs and provider release behavior, then review the walkthrough. **Codex** begins F02, F03 and F05 in dependency order. Image publication requires your authorization. Delay F06 until the image, account, host checks and bounded probe are ready.

The critical path runs through F10, F18, F19, F20, F22, F26 and F29–F36. F10 proves the capability. F18 prevents partial publication. F29 verifies the claim through the product. F30 and F31 determine whether the demonstration is safe to repeat. A simulated success cannot close a live task.

## Definition of done

- Live transaction evidence survives restoration. Every decision is checked with independent observers. The original remains open until explicit teardown.
- Both clients can drive the same run. Partial failure and restart behavior are demonstrated. Cleanup is verified against inventory.
- All release checks in the PRD are evidenced or explicitly disclosed as missed. No unexplained orphan or ambiguous debit is a pass.
- Public repository and video of at most three minutes are accessible and submitted through the [official form](https://virtax.dev/hackathon/submit). Based on the supplied rules, the deadline is **2 Jan 2027, 23:59 CET**, equivalent to **3 Jan, 04:29 IST**. Target **2 Jan, 20:00 IST** to retain 8 hours 29 minutes of margin.

## Open questions

The actual host tariff, supported host configuration, registry permissions and session continuity remain unverified. The visual concept is a proposal. Confirm those points at F01, F04, F07, F10 and F13. No second server, external service or additional team member is assumed.
