# 10 / Coordinated PostgreSQL contention

**W1 and W2 · F77–F85 · R20 and R21.** F77–F82 implement the contention contract, capture, restore and ordered resolution. F83 exposes it through both clients. F84 exercises the shared API against local PostgreSQL. [F85](evidence/F85-live-virtax-coordinator.json) passed once on live Virtax on 2026-12-29. The local test cannot establish VM or transaction continuity across a fork.

## Scope and baseline

The [v1 design](01-system-design.md) finishes the active query before sealing a single session. [F43–F44](evidence/F43-live-virtax-contention.json) demonstrated contention in a [standalone script](../scripts/live_contention_f43.mjs). The new work brings the experiment into the journal, recovery paths and shared clients. The [backlog](06-engineering-backlog.md#phase-6--coordinated-contention) gives the order, estimates and evidence for each task.

| Review | Improvement over baseline | What would disprove it |
|---|---|---|
| V | One checkpoint maps three source VMs to three independent children of three VMs each. | A point belongs to the wrong VM, a boot disk is shared or an isolation control fails. |
| D | A specific unfinished query remains blocked on the same transaction after restore. | The observer sees 1,000 but the waiter disappeared or changed blocker. |
| Q | One coordinator owns the complete resolution across client races and restarts. | A lost reply permits another mutation, a competing ending or an unsupported success report. |

**F77 compatibility.** The contention exception in [AGENTS.md](../AGENTS.md) applies only to the explicit workload below. The v1 API, journal data, completed-query check and decision semantics remain intact.

Use an explicit contention workload with exactly `db`, `app-a` and `app-b`. Validate [participant and session identities](../server/domain/topology.mjs) before provisioning and validate actual VM, disk and network mappings before use. Each app has one registered synchronous session. The DB also has a local observer. Only the named cancellation step may use DB control to interrupt a backend.

Exclude arbitrary writers, asynchronous notifications, background traffic, automatic client retries, generic protocols, multi-host operation and failover. W3 owns framed transport. W4–W6 cover the spec driver, claim registry and recursive lineage separately. The [F62 script](../scripts/live_spec_f62.mjs) uses the standard contention guest and supplies no combined framed-contention proof.

## Contention capture contract · F78–F79

The only permissible unfinished operation is B's known update waiting on A. Silence alone cannot establish that state. Fail closed at each check below.

1. **Identify the transactions.** Start row 1 at 1,000. Record each app PID, nonce, backend PID, assigned XID and temporary UUID before blocking. A debits 100 and reads 900 inside its open transaction. The independent observer reads 1,000. Disable workload timeouts that could resolve the wait during capture.
2. **Establish the delivery boundary.** Admit B's one 300 debit and exclude further work. Bind its final request byte to the session, generation and cumulative app TX offset. Record both directions on both links at delivery, including the matching DB RX offset. Use guest or relay instrumentation that identifies the end of this exact request. A later quiet sample cannot reconstruct a missing boundary. Count application payload separately from barrier control traffic.
3. **Prove the wait before arming.** Independently match both backend PIDs and XIDs against PostgreSQL. Verify A is still in its transaction, B's worker is running the registered update, B is waiting on a lock and `pg_blocking_pids(B)` contains exactly A. Require the single expected edge. Inspect other database clients and conflicting locks independently of the [PID-filtered graph](../lock_graph.py) to exclude extra writers. Reject incomplete visibility. Require quiet endpoints, no pending writes and no payload counter change since delivery.
4. **Seal at one epoch.** Enter recovery before the first arm. Arm both ends of both sessions before sealing. Recheck the graph before sealing and after drain, before creating points. Require four unique endpoint receipts with matching run, session, peer, epoch and expected per-session generation. Match app TX to DB RX and DB TX to app RX for each session. Reject any movement since delivery even if the final totals agree. Do not infer SQL completion from counts.
5. **Publish atomically.** Map three healthy ready points to the exact source VMs and boot disks. Reconnect the source with fresh session tickets and advancing generations. Verify the original identities, pending update, graph, balances and closed workload admission before publishing a forkable checkpoint. Persist sanitized observations before arm, at seal and after resume with the manifest.

On failure, keep the group unavailable. Reconcile each endpoint and point, restore the source when provable and verify it before removing owned orphans. If an arm, provider operation or source state is ambiguous, preserve the source and record unresolved IDs and the next diagnostic. Never infer success from a timeout.

## Restore and decision gate · F80

Restore three children from the same checkpoint. For each, allocate a distinct private network, disable egress before start, read back NIC policy, copy writable boot disks independently and issue a fresh ticket per session. Verify lineage against the manifest and check reachability inside each network and isolation across networks.

Before the first decision, verify **all three children** against the pre-cut identities, exact wait edge, worker state and observer reading. A blocked session cannot run another proof query. Label cached app identity separately from fresh DB observations. Never issue a probe on B that could wait behind or change its update. Withhold the whole comparison if any child fails. Recheck the target and source immediately before starting each ending.

## Ordered branch decisions · F81–F82

One branch accepts one immutable ending. Reserve it transactionally with the run revision, branch ID, command ID and ordered steps before dispatch. A repeated identical request returns its recorded state. Reject conflicting reuse, stale revisions, a competing command or direct per-session mutations from either client.

| Ending | Required order and observations | Final observer |
|---|---|---:|
| `a-commit-b-commit` | Confirm A committed. Wait for B's original update to return 600. Confirm B committed. | 600 |
| `a-rollback-b-commit` | Confirm A rolled back. Wait for B's original update to return 700. Confirm B committed. | 700 |
| `cancel-b-a-commit` | Target the verified B backend. Observe query cancellation and loss of the wait edge. Roll back B's aborted transaction and confirm it ended. Then commit A. | 900 |

The explicit B rollback adds cleanup beyond F43. A successful cancel request alone does not prove cancellation. Waiting for B observes the original update and never submits a second debit.

- Persist each mutation's intent before dispatch. Bind its step index, operation ID, target session, executor, backend PID, XID and expected effect to the branch. The DB executes cancellation on behalf of B. Store a correlated guest receipt and verification result before advancing. Persist observation results between steps.
- On disconnect or restart, reconcile pending intents against guest receipts, transaction status, worker state and independent readings. A balance alone cannot identify a rollback or cancellation. Resume only at the first provably undispatched step after all predecessors are confirmed. Never resend an ambiguous mutation.
- Any unresolved step makes the entire branch unknown. Disable further mutations and alternative endings. Permit inspection and reconciliation. Report which session and step lack proof. An inconclusive reconciliation stays blocked.
- After each ending, verify both transactions ended, no wait remains in that child and its observer matches. Recheck the source at 1,000 with A still holding the update and B still waiting. Check unresolved siblings against the original graph and resolved siblings against their recorded outcomes. Stop the comparison on any drift.

## Shared clients · F83

Use the **Row lock** selection or `node server/cli/cli.mjs init waits --workload contention`. Both submit `workload: "contention"`, a source map for `app-a`, `app-b` and `db`, two same-named app sessions targeting `db`, and debit 100. The second debit is fixed at 300. The default pair remains unchanged.

The sequence below targets an already configured coordinator. On a live service it allocates resources and requires owner authorization. Wait for each operation to succeed in `inspect waits --json` before continuing. Stop on an unknown, failed or blocked operation. Resolve the existing request before issuing another mutation.

```sh
node server/cli/cli.mjs capture waits --name blocked
node server/cli/cli.mjs fork blocked --copies 3 --run waits
node server/cli/cli.mjs decide A a-commit-b-commit --run waits
node server/cli/cli.mjs decide B a-rollback-b-commit --run waits
node server/cli/cli.mjs decide C cancel-b-a-commit --run waits
node server/cli/cli.mjs verify waits
node server/cli/cli.mjs report waits --json
```

Review the owned IDs and follow the [cleanup runbook](../README.md#5-baseline-inventory-and-cleanup). The API rejects a second fork from the same contention checkpoint and withholds decisions while any of the three children lacks verification.

| Console check | Wireframe or existing control | Observed gap and change | Chromium result |
|---|---|---|---|
| Evidence label | Sample marker | Connection badge alone could imply live evidence. Added the evidence source beside the title. | Simulated label visible at 390 and 1440 px |
| Source | Run and debit inputs | Long workload names clipped. Shortened them to Pair and Row lock. | Both fit |
| Session evidence | Single PID and XID | Added A and B identities and the directed edge. | Both backend PIDs visible |
| Capture | Two endpoint rows | Added per-session rows and the third boot mapping. | Four receipt rows |
| Compare | Three pair actions | Bound the controls to ordered endings and their receipts. | All three results, no horizontal page overflow |

## Local coordinator test · F84

From the repository root, follow the [pinned setup](../README.md#pinned-setup) and run `npm run test:contention` as a regular user with Python, Node, `initdb` and `pg_ctl` on PATH. This command needs no Virtax credentials or service. The [CLI harness](../scripts/contention_local.mjs) starts an authenticated loopback API, a fresh journal and a [Python guest process](../scripts/contention_local.py). Its temporary PostgreSQL cluster is stopped on exit.

The source and three children occupy four independent databases. The harness establishes a fresh blocked update in each child and checks its native SQL proof. A test adapter maps the pinned identities to the simulated VM namespace. Networks, disks, points and restored identities are simulated. The API report is therefore labeled `simulated`. SQL, delivery markers, source relay cutover, observer readings and the cancellation are real. The application guests share a Python process.

| After step | Source | Child 1 | Child 2 | Child 3 |
|---|---:|---:|---:|---:|
| All four wait edges confirmed | 1000 | 1000 | 1000 | 1000 |
| A and B commit in child 1 | 1000 | 600 | 1000 | 1000 |
| A rolls back and B commits in child 2 | 1000 | 600 | 700 | 1000 |
| B cancelled and rolled back, A commits in child 3 | 1000 | 600 | 700 | 900 |

After each ending, the harness rechecks unresolved edges, verifies both resolved backends are idle without XIDs, and reads every balance independently. It checks the report, destroys the simulated resources and requires empty inventory. The separate [SDK tests](../server/virtax/adapter.test.mjs) exercise the adapter with synthetic guest replies. Neither test opens a live cluster.

## Clients and acceptance · F83–F85

Extend the [application flow](04-application-flow.md) using the same authenticated API, SQLite journal, revisions and events. Both clients must select the workload, inspect participants and graph, capture, fork, choose a named ending, reconcile, report and preview cleanup. Display measured values, pending steps and missing observations distinctly. Keep sample data separate. Redact credentials, relay tickets and raw query text.

| Test surface | Required rejection or recovery case |
|---|---|
| Guest and local PostgreSQL | Missing edge, wrong blocker PID, changed XID, extra writer outside the tracked PIDs, absent delivery marker, post-delivery traffic with reciprocal totals. No arm on invalid admission. |
| Capture and restore | Drift after arm, crossed or stale receipts, failure during first arm or after each point, swapped boot disk, changed child edge with the same edge count. No unsafe publication or decision. |
| Decision and reconciliation | Race two clients, lose each step reply, restart before and after dispatch and between steps, acknowledge cancellation without worker confirmation. Assert dispatch counts and branch-wide blocking. |
| API and clients | Exercise the three endings using real local PostgreSQL through the coordinator. Test SDK failures separately with synthetic replies. Check desktop, mobile, keyboard, disconnects and duplicate actions. |

Run these checks from the repository root. The standalone probe rewrites the historical local F43–F44 report, so call its in-memory entry point for regression checks.

```sh
python scripts/check_plan.py
npm test
python -m unittest test_relay test_contention -v
python probe.py
python smoke.py
python -c "from contention_probe import run_all; assert run_all()['allPassed']"
npm run test:contention
python -m unittest scripts.test_console scripts.test_concurrent -v
npm run verify:evidence
```

### F85 live result

On 2026-12-29 the coordinator restored all three children with matching backend identities and a single wait edge each. Each of eight app VMs reached its own DB listener. All 24 connections across networks timed out. The CLI resolved A to 600, Chromium resolved B to 700 and the CLI resolved C to 900. The first C request returned `busy` while B finished. Inspection confirmed B succeeded and C had no intent before resubmission. Wait for the operation to succeed before submitting the next ending.

Final guest reads found six idle child backends and zero child wait edges. The source still had one wait edge, 900 inside A and 1,000 through the observer. The external inventory check covers the after/diff fields unavailable in the active report. Teardown returned all four resource classes to zero. The host was confirmed hibernated after about 12 minutes (estimated $0.24 pending billing, plus ongoing disk charges). This run used the standard relay. The earlier F84 quarantine remains unexplained.

**Repeating F85.** Build the updated guest locally with `docker build -f Dockerfile.phase2 -t fission-local:f84-contention .`. The service needs a contention image built from this revision, selected by the host's `FISSION_IMAGE`. The default v1 image and the old F43 image lack the required guest operations. Require owner authorization for paid work and any image publication. Confirm tariff, remaining balance, stop time, host capacity, cluster identity and baseline inventory first. Use synthetic data. Record revision, image digest, SDK version, commands from both clients, attempts, lineage, graphs, receipts, isolation controls, observer results and cleanup. Remove proven run-owned resources in reverse dependency order. Verify the original inventory and report spend, host billing state and unresolved IDs.

Save a sanitized F85 report under `docs/evidence/` only after the run. One successful 12-VM run establishes integrated feasibility. Keep repeatability subject to the [PRD release policy](05-prd.md#measurement-and-release-policy). Local, simulated and standalone results cannot close F85.
