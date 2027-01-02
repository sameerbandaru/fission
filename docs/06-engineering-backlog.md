# 06 / Engineering backlog

Estimates are planning allowances. Dates use IST. ☐ Open · ◉ Active · ⊘ Blocked · ☑ Done. [Handoff](handoff.md) · [Importable CSV](tasks.csv) · [Requirements](05-prd.md) · [Operating plan](../PLANS.md)

## How to select and close tasks

The [PRD evidence table](05-prd.md#judging-criteria-and-release-evidence) defines V for Virtax use, D for problem difficulty and Q for build quality. Combined letters indicate coverage. Support marks logistics and hand-in. These labels carry no weights. Prefer work that resolves a blocked technical claim before cosmetic changes.

Keep the Review column and Acceptance text aligned with [tasks.csv](tasks.csv). For each technical task, identify the baseline and the failure that would invalidate the result. At closure, record the command, observed result and sanitized evidence location in the handoff. For support tasks, record the decision or prerequisite delivered. Run `python scripts/check_plan.py` from the repository root after edits.

Use the ID in commits and evidence filenames. Move a task from open to active when its dependencies are verified. Mark blocked with the failing check, cost to date and next diagnostic. Close only with a reproducible test, report or owner decision. Keep one implementation task active at a time. The owner can review or prepare credentials in parallel. Never commit secrets, raw sessions or unredacted provider output.

**Scheduling rule** — Prepare locally before starting a paid block. Keep 06–11 together even if it means starting on 27 Dec. Run 28–32 in a bounded integration window. Restore the environment from the runbook whenever the host has been released. Do not carry an idle machine overnight by default. Task 34 should use local setup and saved reports unless live capacity remains.


## 26 Dec · Baseline and host readiness

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F01 | You | 0.5 | — | R1 | Support | Confirm rate, billing increment, storage charges, registry path and release procedure | Record limits for $8 / $16 / $6 phases and alarm times before spending. |
| ☑ F02 | Codex | 1 | — | R1 | Q | Create reproducible baseline and preflight script | Clean npm install and all three existing suites pass. Missing env names reported without values. |
| ☑ F03 | Codex | 1.5 | F02 | R1 | VQ | Build guest image and test start.sh for each role | DB initializes once and listens locally. Both ping correctly. Record image digest and CPU architecture. |
| ☑ F04 | You | 0.5 | F03 | R1 | Support | Authorize image publication and configure registry access | Worker-readable image reference exists. No tokens in repo or terminal capture. |
| ☑ F05 | Codex | 2 | F02 | R5 | VDQ | Add four-VM probe mode to demo.mjs with structured proof and bounded cleanup | Fake server counts four VMs and two networks. Check full child proof before commit, source proof afterward and recorded lineage before cleanup. |
| ☑ F06 | You | 0.5 | F01, F04, F05 | R1 | Support | Provision one machine and provide local SSH profile | Confirm host identity and alarm. Start billing ledger. No second machine. |
| ☑ F07 | Codex | 1.5 | F06 | R1 | VQ | Check KVM create, disk space and host requirements. Install single-server Virtax within approved host scope | API responds. Worker, storage and guest exec healthy. Record versions and baseline inventory. |

## 27 Dec · Prove or narrow the claim

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F08 | Codex | 1 | F07 | R5 | VQ | Prove native memory restore on one guest | Fresh VM ID and boot disk, same process nonce, generation observed. Cold boot changes nonce. |
| ☑ F09 | Codex | 1.5 | F08 | R5 | VD | Run app and PostgreSQL in one test guest with an open transaction | Fork preserves XID, temp UUID and backend. Rollback child leaves original open. Save proof. |
| ☑ F10 | Codex | 2 | F09, F05 | R5 R6 | VDQ | Run cross-guest four-VM test with real Virtax | Trace both points, four distinct writable disks and two networks. Match drain receipts and full child proof before commit. Child observer 900, original proof unchanged and observer 1,000. Inventory returns to baseline. |
| ☑ F11 | You | 0.5 | F10 | R5 | Support | Review raw evidence and feasibility spend | Review V, D and Q evidence from F10. Record scope decision or fallback, close idle paid session and verify charges. |
| ☑ F12 | Codex | 1 | F02 | R7 | Q | Define run, proof, command and event schemas with fixtures | Valid sample round-trips. Reject missing proof, unknown versions and malformed amounts. |
| ☑ F13 | You | 0.5 | — | R7 | Q | Walk through six screens and review decision confirmation | Confirm a reviewer can trace point lineage, compare drain receipts and inspect failed capture recovery. Review irreversible actions and stale status. |

## 28 Dec · Journal and guest protocol

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F14 | Codex | 2 | F11, F12 | R1 R4 | VQ | Extract SDK adapter and coordinator domain from demo.mjs | Inject fake client and clock. CLI prototype still passes. Inventory and readiness retain provider IDs on errors. |
| ☑ F15 | Codex | 2.5 | F14 | R4 R8 | Q | Implement SQLite migrations, writer lock, revision checks and transactional outbox | Kill process around commit. Snapshot and events agree on restart. Second writer cannot dispatch. |
| ☑ F16 | Codex | 1.5 | F12 | R2 R6 | Q | Parameterize debit and replace positional proof arrays with named fields | Real PostgreSQL tests for 100 and 125. Reject 0, 801, fractional and malformed input before allocation. |
| ☑ F17 | Codex | 2 | F16 | R3 | DQ | Add guest status, arm, seal, disarm and role checks to guest.py and relay.py | Two captures across successive generations pass. Unarmed EOF, extra bytes, wrong peer and duplicate epoch fail safely. |

## 29 Dec · Capture, restore and recovery

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F18 | Codex | 2.5 | F15, F17 | R3 R4 | VDQ | Implement capture scope before first arm and atomic ready publication | Inject failure before and after each seal and each point. No partial ready group. Verified source resumes or remains explicitly blocked. |
| ☑ F19 | Codex | 2 | F18 | R5 | VDQ | Restore child with independent boot copies, network readback and fresh ticket | Wrong network, reused disk, doubtful point or changed nonce prevents decisions. Siblings remain intact. |
| ☑ F20 | Codex | 2 | F19 | R6 R8 | DQ | Persist decision intent and guest receipt. Verify observer and sibling outcomes | Drop reply after extra debit. No second SQL dispatch. Competing request rejected. Unknown receipt remains blocked. |
| ☑ F21 | Codex | 2 | F18 | R8 R9 | VQ | Implement restart reconciliation, inventory preview and reverse-order teardown | Kill after point allocation and midway through deletion. Second reconcile converges or identifies unknowns. Foreign resource survives. |

## 30 Dec · CLI and interactive console

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F22 | Codex | 2 | F20, F21 | R7 | Q | Serve local API, authenticated mutations, operation status and resumable SSE | Foreign origin and unauthenticated writes rejected. Duplicate ID returns original operation. Gap triggers resync. |
| ☑ F23 | Codex | 1.5 | F22 | R7 R9 | Q | Build CLI commands from the flow with JSON output and exit codes | Script init through destroy against test server. Stale revision exits nonzero. Report contains no ticket or secret. |
| ☑ F24 | Codex | 2 | F13, F22 | R2 R7 | VD | Implement source form, preflight, capture receipts and fork controls | Browser test traces both VM and disk mappings and reciprocal counters. Pending or inconsistent capture disables fork. Refresh resumes state. |
| ☑ F25 | Codex | 2 | F24 | R6 R7 R8 | DQ | Implement decisions, comparison, evidence, recovery and teardown review | Show observed proof, unknowns and failure details on desktop and mobile. Unknown outcome stops sequence. Typed run ID required to destroy. |

## 31 Dec · Integration and failure drills

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F26 | Codex | 1.5 | F23, F25 | R7 R8 | Q | Exercise CLI and web concurrently against one test coordinator | Double-click and competing CLI decision dispatch once. SSE reconnect preserves order and blocks stale actions. |
| ☑ F27 | Codex | 1.5 | F20, F21 | R9 R12 | VDQ | Export redacted report and monotonic timing samples | Export run and revision, evidence source, VM lineage, receipts, proof, observed outcomes, cold and restored query timings and inventory diff. Fixture includes failed attempts and missing values. |
| ☑ F28 | You | 0.5 | F26, F27 | R1 | Support | Open integration session within remaining allowance | Verify billing, host identity and available pool space. Record baseline. Set stop alarm. |
| ☑ F29 | Codex | 2.5 | F28 | R1 R2 R3 R4 R5 R6 R7 R12 | VDQ | Run eight-guest end-to-end acceptance from both clients | Run 100 and 125 trials. Match all child proofs before decisions. Verify independent balances, source, network controls and no public routes. Collect paired cold and restore times. |
| ☑ F30 | Codex | 2 | F29 | R8 R9 | VDQ | Run partial capture, coordinator restart and cleanup fault drills | Reject bad receipts and failure after DB point. Verify source before destroy, no partial publication or duplicate decision after restart. Record inventory diff and block on unexplained resources. |

## 1 Jan · Repeatability and release candidate

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F31 | Codex | 2 | F30 | R6 R9 R12 | VDQ | Repeat live trials and compare cold and restored readiness | Three consecutive live successes across both amounts. Report every attempt, failures, cleanup, pause and paired cold and restore samples with medians and conditions. |
| ☑ F32 | You | 0.5 | F31 | R3 R4 R5 R6 R8 R9 R12 | VDQ | Close integration session and approve evidence claims | Review each V, D and Q claim against a reproducible artifact. Record gaps and narrow unsupported claims. Verify charges and recording allowance. |
| ☑ F33 | Codex | 2 | F31 | R10 | VDQ | Prepare public README, architecture, setup, attribution and demo script | Explain the single-VM SDK baseline, FISSION contribution, failure cases and measured results. Include pinned setup, reset, attribution and reproduction commands. Scan for secrets. |
| ☑ F34 | You | 1 | F32, F33 | R10 | Q | Rehearse clean checkout and authorize public release | Rehearse CLI from fresh checkout without the console. Trace each claim to its evidence and command. Verify links, revision and sanitized release contents. |

## 2 Jan · Recording and hand-in

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☐ F35 | You | 2 | F34 | R10 | Support | Record live run, publish repository and video, release host | Video ≤180 seconds. Both URLs work signed out. Verify final charges and resource inventory. |
| ☐ F36 | You | 0.5 | F35 | R10 | Support | Submit through official form and save confirmation | Verify team, URLs and final revision. Save timestamp and receipt. Last submission counts. |

## Phase 2 · Distributed systems extensions

Planned after the F34 v1 baseline (`v1-f34-baseline` tag). Local PostgreSQL, simulated and research checks are tracked separately from live Virtax evidence.

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F37 | Codex | 1 | F34 | R14 | DQ | Persist independently measured source observer evidence | Store and report emit measured `source.observer` events; missing observer reports `null` and enters `unknowns`. |
| ☑ F38 | Codex | 1.5 | F37 | R15 | VDQ | Generalize participant registration and topology | Multi-app topology validator and session registry accept two app participants and one db while preserving v1 contracts. |
| ☑ F39 | Codex | 2 | F38 | R15 | DQ | Implement multi-session relay management | Independent relays keyed by participant ID with isolated tickets, epochs and generations; cross-session hijack fails closed. |
| ☑ F40 | Codex | 2 | F39 | R15 | DQ | Separate guest control from workload execution | Threaded control server keeps status, lock inspection and cancel responsive while a worker thread blocks on PostgreSQL. |
| ☑ F41 | Codex | 1.5 | F40 | R15 | D | Implement PostgreSQL lock graph inspection | Real PostgreSQL lock graph query reports `pg_blocking_pids`, granted/waiting locks, wait events, backend PIDs and XIDs. |
| ☑ F42 | Codex | 2 | F41 | R15 | VDQ | Implement coordinated capture of blocked transactions | Confirm DB wait edge before arming; seal all relays at one epoch; verify reciprocal receipts and unchanged lock graph. |
| ☑ F43 | Codex | 2 | F42 | R15 | VDQ | Verify three-VM contention restoration | Local real-PG probe and live 3-VM Virtax 0.1.21 run (12 VMs simultaneous) verify PIDs, XIDs, temp UUIDs, lock graph and clean baseline inventory. |
| ☑ F44 | Codex | 2 | F43 | R15 | VDQ | Implement divergent lock-resolution scenarios | Three independent endings from one blocked state verify observers 600 (A+B commit), 700 (A rollback, B commit) and 900 (cancel B, A commit). |
| ☑ F45 | Codex | 2 | F44 | R11 R16 | VQ | Implement recursive branch checkpoints | Durable SQLite execution tree captures arbitrary-depth checkpoints with independent epochs and prints lineage tree via CLI. |
| ☑ F46 | Codex | 1.5 | F45 | R16 | Q | Implement lineage-aware resource management | Reference-counted resources block deletion of active ancestors and safely GC unreferenced artifacts in reverse dependency order. |
| ☑ F47 | Codex | 1.5 | F45 | R17 | DQ | Implement automated invariant checking | Verify `balance_non_negative`, `debit_applied_at_most_once`, `committed_transaction_visible` and `source_unchanged` with explicit violation details. |
| ☑ F48 | Codex | 2 | F47 | R17 | VDQ | Implement failure scenario execution | YAML/JSON runner executes normal-commit, client-disconnect, database-session-loss, response-loss and concurrent-debit scenarios on real PostgreSQL and simulated Virtax. |
| ☑ F49 | Codex | 1.5 | F45 | R13 | VQ | Implement physical resource benchmarks | Benchmark engine separates logical vs measured physical metrics, runs branch/depth sweeps and omits p95 below 20 samples. |
| ☑ F50 | Codex | 2 | F39 | R18 | DQ | Implement framed relay protocol | Length-prefixed frames with monotonic sequence numbers, per-direction ACKs, bounded retransmission buffer, checksums and duplicate suppression. |
| ☑ F51 | Codex | 2 | F50 | R18 | DQ | Implement in-flight channel checkpointing | Capture `ChannelState` (sent/received/acked offsets and undelivered frames) across checkpoint markers with backpressure enforcement. |
| ☑ F52 | Codex | 2 | F51 | R18 | DQ | Verify channel restoration under concurrent traffic | TCP tests prove ordered, duplicate-free delivery across mid-stream cutover, dropped frame retransmission, duplicate injection and corrupt-frame rejection. |
| ☑ F53 | Codex | 2.5 | F52 | R18 | VDQ | Run live Virtax in-flight framed stream checkpointing | Two Virtax VMs capture mid-stream with in-flight/buffered frames; two restored branches handle dropped ACK and duplicate injection with ordered duplicate-free delivery and clean inventory. |
| ☑ F54 | Codex | 2 | F48 | R17 | VDQ | Run live Virtax automated failure exploration | Five live Virtax branches execute normal-commit, client-disconnect, terminate-backend, response-loss-naive-retry (catches 800 violation) and idempotent-recovery (900); source stays 1,000 and inventory matches baseline. |
| ☑ F55 | Codex | 1.5 | F43 | R3 R5 | VDQ | Run live Virtax negative and tamper rejection proofs | Demonstrate live uncoordinated-capture breakage and live tampered-receipt rejection failing closed with zero orphan points, resumed source and clean inventory. |
| ☑ F56 | Codex | 1.5 | F49 | R13 | VQ | Run live Virtax CoW scaling and dirty-memory benchmark | Measure 1–8 restored branch scaling and post-write dirty-memory/pool deltas on one mutated branch vs untouched sibling; document Virtax `memoryUsed` telemetry finding, emit sanitized JSON and SVG chart, and clean inventory. |
| ☑ F57 | Codex | 2.5 | F43 | R15 | VDQ | Run live Virtax 4-VM counterfactual deadlock branching | Capture 4 VMs (db + 3 apps) mid-contention across two rows; branch 3 universes (16 VMs live) proving real PostgreSQL `40P01` deadlock in branch 1, deadlock-free ordered commit in branch 2, and cycle-breaker recovery in branch 3 with untouched source and clean inventory. |
| ☑ F58 | Codex | 2.5 | F53, F43 | R15 R18 | VDQ | Run live Virtax real PostgreSQL wire protocol over framed relay | Proxy live `psycopg` transactions over `FramedChannelEndpoint` (CRC32, seq/ACK, retransmit); capture with unACKed frames, restore 2 branches, suppress duplicates, replay and commit divergently (900 vs 1,000) with clean inventory. |
| ☑ F59 | Codex | 1.5 | F56 | R12 R13 | VQ | Run live Virtax parallel capture and concurrent fork storm | Compare sequential vs parallel `capture`/`waitForReady` pause and concurrent `Promise.all` multi-branch restores (4–6 pairs) on Virtax; verify zero races, exact cleanup and report speedup honestly. |
| ☑ F60 | Codex | 1.5 | F57, F58, F59 | R9 R10 | Q | Build automated evidence verifier and offline interactive explorer | `scripts/verify_evidence.mjs` validates all JSON evidence files (schema, balances, cleanup, zero secrets); `docs/evidence/explorer.html` renders all live proofs offline with zero external deps. |
| ☑ F61 | Codex | 3 | F58 | R15 R18 | VDQ | Build transparent PostgreSQL v3 wire-protocol proxy for unmodified clients | Parse PG v3 frames (tag, length, `ReadyForQuery` tx status byte) and wrap across CRC32 framed channel; prove live on Virtax by forking an unmodified `psql` client mid-transaction into commit (900) and rollback (1,000) with source untouched and clean inventory. |
| ☑ F62 | Codex | 2.5 | F61, F54 | R17 | VDQ | Build executable `fission test --spec fission.yaml` runner | Parse and validate declarative YAML topology/fault/invariant specs; run unit tests locally and execute live on Virtax with parallel capture, concurrent branch matrix, SQL invariant evaluation, nonzero exit on violations and clean inventory. |
| ☑ F63 | Codex | 2 | F59, F56 | R12 R13 | VQ | Run high-density Virtax microVM branching stress test | Safely scale simultaneous restored Virtax microVMs toward 50–64+ with RAM/pool guardrails; report real p50/p95 (n≥20) restore latency, CoW memory saturation, API concurrency, SVG chart and clean zero-resource teardown. |

## Phase 5 · Payment recovery

[Scope, commands and evidence](09-phase5.md). F71 uses the SDK test server. F76 passed [live discovery and replay](09-phase5.md#f76-live-results).

| Task | Owner | Hours | Dependencies | Requirements | Review | Work | Acceptance |
|---|---|---|---|---|---|---|---|
| ☑ F64 | Codex | 1 | F62 | R19 | DQ | Unify trial execution | Local SQL and SDK drivers use one ordered operation executor. |
| ☑ F65 | Codex | 1 | F64 | R19 | DQ | Identify durable payment effects | Record a stable payment key, debit and distinct transaction IDs in PostgreSQL. |
| ☑ F66 | Codex | 1 | F64 | R19 | DQ | Intercept an exact simple COMMIT | Unit tests cover fragmented messages and rejected replies. |
| ☑ F67 | Codex | 1 | F65, F66 | R19 | DQ | Recover through a fresh connection | Use one application retry after disconnect and observe durable state before reconnect. |
| ☑ F68 | Codex | 1 | F67 | R19 | DQ | Distinguish two indistinguishable client errors | Local PostgreSQL shows 1000 and 900 respectively before retry for the same OperationalError. |
| ☑ F69 | Codex | 1 | F68 | R19 | DQ | Check payment history against the ledger | Recompute effects, transaction IDs, receipts and balances from each trial. |
| ☑ F70 | Codex | 1 | F69 | R19 | DQ | Enumerate bounded schedules | Test 15 unique schedules and reject unsupported inputs. |
| ☑ F71 | Codex | 1 | F64, F68 | R19 | VDQ | Reuse a sealed pair through the SDK | SDK test server checks two captures, isolated restores, proof drift rejection and teardown. |
| ☑ F72 | Codex | 1 | F70, F71 | R19 | VDQ | Find a duplicate debit locally | Generate a violation within 12 trials on local PostgreSQL and save the raw observations. |
| ☑ F73 | Codex | 1 | F72 | R19 | DQ | Reduce the failing schedule | Remove read and savepoint with fresh trials preserving the failure class. |
| ☑ F74 | Codex | 1 | F73 | R19 | Q | Replay a portable witness | Replay the saved response-loss witness on a fresh temporary cluster. |
| ☑ F75 | Codex | 1 | F74 | R19 | DQ | Compare recovery policies | Both corrected policies leave 900 across both disconnects in verified local evidence. |
| ☑ F76 | Codex | 2 | F71, F75 | R19 | VDQ | Verify discovery on live Virtax | With owner authorization and a published image, repeat discovery and replay on four VMs, verify source continuity, corrected balances and baseline inventory. |

## Phase 6 · Coordinated contention

[W1 and W2 specification](10-contention.md). F77–F82 are done locally (2026-12-29): workload contract + migrations v2/v3, delivery-marker/blocked-state proof with real-PostgreSQL tests, three-participant capture/recovery, isolated restore, ordered multi-session endings (600/700/900), and interrupted-resolution reconciliation with zero duplicate dispatch. F83 passed the shared client checks. F84 passed the local coordinator workflow with simulated VM identities and real PostgreSQL. [F85](evidence/F85-live-virtax-coordinator.json) passed one authorized 12-VM run on 2026-12-29 with the original inventory restored.

| Task | Owner | Hours | Dependencies | Requirements | Review | Work | Acceptance |
|---|---|---|---|---|---|---|---|
| ☑ F77 | Codex | 2 | F38, F44, F76 | R15 R20 | VQ | Define and persist the contention workload | Align workload rules and migrate a v1 journal without changing pair behavior. Persist db, app-a, app-b and two sessions. Reject missing or reused identities before allocation. |
| ☑ F78 | Codex | 3 | F39, F40, F41, F77 | R20 | DQ | Prove delivery and the blocked SQL state | Real PostgreSQL verifies PIDs, XIDs and A blocking B. Reject a missing or changed edge, wrong blocker, extra writer, missing delivery marker or later traffic. |
| ☑ F79 | Codex | 4 | F42, F78 | R20 R8 | VDQ | Capture and recover three participants | Require four matching endpoint receipts and three healthy mapped points at one epoch. Verify source resume before publication. Inject first-arm and partial-point failures. |
| ☑ F80 | Codex | 3 | F79 | R5 R20 | VDQ | Restore and verify every contention child | Prove fresh isolation and both session identities in each child. Swapped disks, crossed sessions or a changed graph prevent decisions. |
| ☑ F81 | Codex | 4 | F80 | R7 R21 | DQ | Journal ordered multi-session resolutions | Reserve one ending per branch, persist each step and confirm its outcome before advancing. Verify 600, 700 and 900 and reject competing actions. |
| ☑ F82 | Codex | 4 | F81 | R8 R21 | DQ | Reconcile interrupted resolutions | Inject loss before and after each mutation and restart between steps. Recover only proven outcomes, block the branch on uncertainty and show zero duplicate dispatches. |
| ☑ F83 | Codex | 3 | F82 | R7 R9 R20 R21 | Q | Expose contention through the API, CLI and console | Both clients share revision, graph, step receipts and blocked state. Check keyboard, desktop, mobile, disconnects, duplicate submissions and sanitized reports. |
| ☑ F84 | Codex | 3 | F83 | R20 R21 | VDQ | Exercise the coordinator locally | Run real PostgreSQL through the API and simulated provider fault tests separately. Verify all endings, source, siblings, cleanup and unchanged v1 behavior. |
| ☑ F85 | Codex | 2 | F84 | R9 R20 R21 | VDQ | Verify the integrated contention run on live Virtax | With owner authorization, verify 12 VMs, three child graphs before decisions, 600/700/900, source blocked at 1000 and inventory back at baseline. Save sanitized evidence. |


## Phase 7 · Framed contention

[Phase 7 specification](11-framed-contention.md). F86 passed the real local PostgreSQL witness (docs/evidence/F86-local-witness.json): one held ReadyForQuery(T) frame matched the sender's retained frame, release returned 900 once while app-b stayed blocked, and the already-delivered negative case was rejected. F87 passed framed transport primitive tests, real-PostgreSQL two-session hold/release/seal tests, and Docker guest packaging (Dockerfile.phase7, check_image.py --phase7). F88 passed store migration v4, framed proof/receipt validation, four-endpoint capture and recovery tests. F89 passed framed restore with staged-witness verification, exactly-once release, quarantine and reconcile tests. F90 passed API/CLI/console/report transport checks. F91 passed three consecutive local real-PostgreSQL framed runs plus capture-fault and quarantine attempts (docs/evidence/F91-local-framed.json). A follow-up local audit added dedicated framed lost-ACK/restart decision tests (commit app-a, final commit app-b, cancel-backend, restart between steps, ambiguous step blocked with zero duplicate dispatch, blocked capture reconcile with preserved orphan, file-backed store reopen), enforced full released-proof validation, made seal fail closed on unread links/socket errors, made staged/pump delivery advance only after successful local writes, added resume role/generation/session validation, and added post-ending backend idle/no-XID verification tests in resolution and reconciliation. F92 passed one authorized live 12-VM framed-contention run on 2026-12-30 using `scripts/live_framed_f92.mjs`: 12 running VMs, 4 networks, held frame matched, 4 releases, 600/700/900, source 1,000 with edge intact, isolation controls, public exposure 0 and baseline cleanup; evidence docs/evidence/F92-live-virtax-framed.json. Host hibernated; usage $0.52 estimated (incomplete). One live demonstration is claimed; repetition is not.

| Task | Owner | Hours | Dependencies | Requirements | Review | Work | Acceptance |
|---|---|---:|---|---|---|---|---|
| ☑ F86 | Codex | 2 | F85 | R22 | DQ | Validate the held-frame witness and register the contract | Real local PostgreSQL shows A pending at the client, A idle in transaction, B blocked and one held frame simultaneously. Release yields 900 once; a delivered-frame negative case is rejected. |
| ☑ F87 | Codex | 3 | F86 | R22 | D | Integrate bounded framed sessions and guest packaging | Two isolated sessions pass parser segmentation, combined reads, backpressure, bad ACK, duplicate, handshake-before-DATA and shutdown tests. Both guest roles boot locally. |
| ☑ F88 | Codex | 4 | F87 | R22 R8 | VQ | Persist framed transport, capture and recovery | Migration preserves older runs. Four receipts and three points pass with exact held-frame reconciliation. Every invalid cut or failed source resume prevents publication. |
| ☑ F89 | Codex | 4 | F88 | R22 R23 | VDQ | Restore framed children and release each witness once | Each child verifies staged state and release. Lost ACK, restart, wrong identity and reused resources cannot produce a second delivery or a decision on uncertain state. |
| ☑ F90 | Codex | 3 | F89 | R22 R23 R7 | Q | Expose opt-in framed contention through API, CLI and console | Test defaults, validation, client parity, keyboard, mobile, disconnect and duplicate actions. Show sample evidence separately. |
| ☑ F91 | Codex | 2 | F90 | R22 R23 R9 | Q | Run end-to-end local framed regression | Three consecutive clean coordinator runs with real PostgreSQL and simulated resources, plus negative cases. Retain every attempt and investigate any quarantine. No leaked clusters. |
| ☑ F92 | Codex | 2 | F91 | R22 R23 R9 | VDQ | Verify the framed contention run on live Virtax | With separate owner authorization, verify one live 12-VM run with three verified children, four independent releases including source, expected endings, network controls and baseline cleanup. Save sanitized evidence. |

## 2 Jan · Offline release checks

| Open | Owner | Hours | Needs | PRD | Review | Engineering change | Acceptance evidence |
|---|---|---:|---|---|---|---|---|
| ☑ F93 | Codex | 2 | F60, F92 | R9 R10 R22 R23 | VDQ | Verify the recorded multi-VM experiments from a fresh checkout | `npm run judge` works before dependency install, rejects missing or contradictory F92 and Raftiverse evidence, and checks the explorer without rewriting it. Run the local SQL witness and document the reproduction path. |
| ☑ F94 | Codex | 4 | F93 | R8 R9 R22 R23 | VDQ | Extend Virtax v0.1.30 (rules 17) with native scoped same-IP forks, atomic worker CaptureGroup, kernel eBPF Chandy-Lamport capture/injection, tap link faults and burst telemetry wake | Clean patch against v0.1.30 (`virtax-fork/`), 1,269/1,269 virtax-cluster + cut::tests passing (`docs/evidence/F94-D-rust-tests.txt`), live 10/10 unmodified PG15+psql eBPF ReadyForQuery(T) cuts with 2/2 hold-vs-inject proofs and caller kill -9 resilience (`docs/evidence/F94-A-live-ebpf-pg15-10x.json`), live Redis 7 in-flight RESP wire counterfactual + etcd 3.5.17 zero-VXLAN 28-socket fork + eBPF partition + 700 ms burst telemetry (`docs/evidence/F94-BC-live-ebpf-redis-etcd.json`), verified with negative tests (`scripts/verify_f94.test.mjs`) and empty host cleanup. |

## Conditional work

- If F07–F10 fails, mark F11 as a scope decision with the failure evidence, record the highest verified capability and re-scope dependent tasks before continuing. A fallback does not satisfy the original distributed release criteria.
- A failed F29 or F30 takes priority over polish. Keep both interfaces usable with a plain table if necessary. Preserve the final recording allowance.
- R11 and R13 are unallocated stretch work. Only schedule after F31 passes with budget and recording time intact. Start R11 from an undecided verified child. For R13 measure physical memory and storage separately. R12 is part of the required live trials.
