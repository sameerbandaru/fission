# Phase 7 proposal · Framed PostgreSQL contention

**Status** F86 feasibility, F87 bounded framed transport/guest packaging, F88 framed capture/recovery, F89 restore/decisions/reconciliation, F90 shared clients/report, and F91 local end-to-end regression passed locally. Follow-up local audit fixed released-proof validation to enforce the full core proof and per-endpoint release counters, made seal fail closed on unread links or socket errors, made staged/pump delivery advance state only after a successful local write with fail-closed errors, added strict resume role/generation/session validation, released-receipt epoch matching, regression tests for those failures, backend idle/no-XID checks in resolution and reconciliation, a coordinator-level framed release-ACK quarantine test, and a file-backed store reopen restart test. F92 passed one authorized live 12-VM framed-contention run on 2026-12-30 ([F92-live-virtax-framed.json](evidence/F92-live-virtax-framed.json)); one live demonstration is claimed, repetition is not. F86–F92 and R22–R23 are registered. The [F85 contract](10-contention.md) remains the supported behavior.

## Goal and users

Give a developer or judge one reproducible coordinator workflow in which B waits on A's row lock while one genuine PostgreSQL response frame for A has crossed the inter-VM link but has yet to reach A's client. Branch that state and prove each universe delivers the response once before any resolution.

**Scope of the claim** A controlled, complete frame retained by a relay at the cut, with an outstanding client read. This does not demonstrate packets in physical transit, arbitrary TCP snapshots, partial frames, or an undelivered B request. B must already have reached PostgreSQL to prove the wait.

## Baseline and gaps

| Evidence or code | Reusable behavior | Gap to close |
|---|---|---|
| [F85 report](evidence/F85-live-virtax-coordinator.json) and [capture](../server/operations/contention-capture.mjs) | Three VMs, two sessions, one wait edge, four receipts, three endings | The quiet contract permits only B's pending update. It cannot accept a pending response on A. |
| [Guest](../contention_guest.py) and [lock checks](../lock_graph.py) | A's debit returns 900. PostgreSQL must show A idle in transaction and B waiting on A. | Track a distinct read on A without overwriting debit proof or admitting extra work. |
| [Endpoint](../framed_relay.py) and [proxy](../pg_v3_proxy.py) | Sequence numbers, ACKs, retained frames, PostgreSQL parsing | The pump sends an ACK before local delivery. Resume can send DATA before the peer finishes its handshake. Reject impossible offsets and verify worker termination. A forced checkpoint alone proves nothing about SQL. |
| [F53](../scripts/live_framed_f53.mjs), [F58](../scripts/live_pg_framed_f58.mjs), [F61](../scripts/live_pg_v3_f61.mjs) | Standalone transport experiments | None proves the shared coordinator can preserve both conditions together. |

## Proposed R22 · Capture contract

1. Keep the existing pair and contention defaults unchanged. Add an opt-in run-level `transport=framed` for contention only. Persist it across restart, checkpoints, branches, reports and request deduplication. Reject unknown modes, incompatible images and pair + framed before allocation. Never downgrade silently.
2. Use exactly db, app-a and app-b, with one framed link per app. Start at 1,000. A completes its existing 100 debit and observes 900 inside its open transaction. Preserve both sessions' original PID, nonce, backend PID, XID and temporary UUID.
3. Before B starts, admit exactly one additional asynchronous, read-only balance check on A in the same transaction. Register its query identity separately. Parse the response across arbitrary socket read boundaries. Isolate the final PostgreSQL ReadyForQuery message with transaction status T in one DATA frame. Require successful query completion on the server, no error response, and all preceding response bytes forwarded and acknowledged.
4. Hold that complete frame at the app-a relay **before** advancing its delivered sequence or writing it to the client. DB retains the corresponding unacknowledged frame. Confirm the client worker is still awaiting completion, A is idle in transaction and its XID is unchanged. Use an explicit gate, never a sleep or fake payload. If the driver already completed, fail the experiment.
5. Admit B's single 300 debit. Bind its exact Query or Sync delivery marker and close admission. Require B's registered worker, query hash, backend PID and XID, a lock wait, exactly A in `pg_blocking_pids(B)`, no extra writers and observer 1,000. Preserve the F85 independent checks. From B delivery through seal neither link may advance payload counters, ACKs or retained state. Reject missing evidence even when byte totals agree.
6. Enter recovery before the first arm. Arm all four endpoints before sealing any. Prove the same graph and frame at pre-arm, seal and immediately before point creation. Freeze at one coordinator epoch with a validated generation per link. Require stopped or provably parked workers and no partial local writes, hidden parser bytes or unresolved I/O. Only the registered A response may remain pending.

### Receipt rules

Bind each receipt to transport version, cut epoch, link generation, session, endpoint and direction; bind the run and peer through the checkpoint and role/session pair. Record frame sequence and byte counts separately. For each direction let S be the last sent sequence, D the peer's highest contiguous sequence fully written to its local socket, and K the sender's cumulative ACK. Use zero for an empty stream.

- Require K ≤ D ≤ S. At this cut require K = D = S on three directions. On db → app-a require K = D = S − 1, with exactly one retained sender frame and one matching staged receiver copy at S. Compare sequence, length and digest. Reconcile the byte gap to that exact length. A sender backlog alone is insufficient.
- Receipts bind epoch, generation, session, endpoint and transport version directly; the checkpoint run and role/session pair bind the run and peer indirectly. A transport ACK certifies complete local socket delivery only. Require independent client completion and SQL proof. Never log raw frames, SQL, credentials, tickets or replay buffers. Keep payloads in guest state. Persist sanitized proof metadata in the journal.
- Fail closed on mismatched or duplicate receipts, gaps, stale epochs, wrong sessions, inconsistent generations, offsets outside proven bounds, buffer overflow or an ambiguous partial write. Bound both bytes and frame count. Keep control traffic separate.

## Proposed R23 · Resume, restore and resolution

Create three healthy points mapped to the correct source VMs and boot disks. Resume the source first. For every resume, including each child, use fresh session tickets and advancing generations. Complete both directions of the authenticated link exchange before DATA. Bind old cut state to the new generation. Reject stale peers and cross-branch reuse.

1. While the gate remains closed, verify the original SQL identities, wait edge, witness frame and offsets. Preserve this observation independently for each universe.
2. Select one delivery owner. Prefer the staged receiver copy after matching it to sender state. Suppress identical duplicate sequences and reject conflicting content. Release exactly once, acknowledge only after full local write, and retire the sender copy. Never reissue SQL. On uncertain delivery quarantine the child or block the source operation. Never guess from a timeout.
3. Require one client read completion returning 900, no pending frames, aligned offsets, unchanged identities, B still blocked on A and observer 1,000. The source has progressed only by completing the registered read. Record that distinction in reports. Publish only after verified source resume. No child decision until its proof passes. For the demonstration verify all three children before deciding any.
4. Keep the [ordered decision and reconciliation model](10-contention.md). Recheck the source and siblings after each ending. A child must finish with zero wait edges, both backends idle and neither holding an XID.

| Child | Ending | Observer |
|---|---|---|
| A | a-commit-b-commit | 600 |
| B | a-rollback-b-commit | 700 |
| C | cancel-b-a-commit | 900 |

On failure preserve the source, journal uncertainty, reconcile endpoints and owned points before cleanup, and prevent incomplete groups from being forked. Inject faults at first arm, partial seal, partial point creation, after local write before ACK, and before publication. Never resend an ambiguous mutation.

## Operator experience

Proposed CLI addition to the existing init command is `--workload contention --transport framed`. The console offers the same choice only for contention. Both clients use one API and display evidence origin, transport, epoch, edge, held direction, sequence, byte length, release count and any quarantine reason. Disable decisions when proof is incomplete. Keep the existing capture, fork, decide, verify, report and destroy verbs. Wait for operation success before the next mutation. Treat a busy response as a reason to inspect the journal.

## Build order and acceptance

| Proposed task | Depends on | Criterion | Observable gate |
|---|---|---|---|
| F86 · Validate the witness and register the contract | F85 | D/Q | Real local PostgreSQL shows A pending at the client, A idle in transaction, B blocked and one held frame simultaneously. Release yields 900 once. Stop and revise the design if this fails. |
| F87 · Framed sessions and guest packaging | F86 | D | Two isolated sessions pass parser segmentation, backpressure, bad ACK, duplicate, handshake and shutdown tests. Both guest roles boot locally. |
| F88 · Journal, capture and recovery | F87 | V/Q | Migration preserves older runs. Four receipts and three points pass. Every invalid cut or failed source resume prevents publication. |
| F89 · Restore and decisions | F88 | V/D | Each child verifies staged state and release. Lost ACK, restart, wrong identity and reused resources cannot produce a second delivery or a decision on uncertain state. |
| F90 · Shared API, CLI, console and report | F89 | Q | Test defaults, validation, client parity, keyboard, mobile, disconnect and duplicate actions. Show sample evidence separately. |
| F91 · End-to-end local regression | F90 | Q | Three consecutive clean coordinator runs with real PostgreSQL and simulated resources, plus negative cases. Retain every attempt and investigate any quarantine. No leaked clusters. |
| F92 · Authorized live verification | F91 | V/D/Q | One live 12-VM run with three verified children, four independent releases including source, expected endings, network controls and baseline cleanup. |

### Proof and release

Run the [existing local checks](10-contention.md) and `python -m unittest test_framed_relay test_pg_v3_proxy -v`. Add dedicated framed guest, coordinator, browser and verifier tests and a documented local framed command. Prove the verifier rejects missing evidence, unheld frames, changed XIDs, duplicate releases and wrong outcomes. Never overwrite historical evidence.

F92 requires separate owner authorization for paid work and image publication. Follow [AGENTS.md](../AGENTS.md). Record the revision, bundle and image digests, SDK, commands, attempts, timestamps, graphs, four receipts, per-universe release evidence, VM and disk lineage, egress policy, same-network positive and cross-network negative controls, observer results, cleanup and billing state. Require no public exposure. Only then claim one live demonstration. Repetition is a separate claim.

## Assumptions and exclusions

The proposed witness is one controlled server-to-client response on A. Whether the installed driver waits for the final message is the first feasibility question. The read is the only added workload operation. No extra session, arbitrary application, generic protocol, TLS, notifications, multi-host recovery, deterministic replay, spec runner or recursive branch support is included. W4–W6 remain separate. The unexplained F84 quarantine remains a regression risk.


## F92 · Live verification (runbook and result)

Do not wake or provision a host, spend credits, publish an image, release the repository or submit an entry based on this section alone. Earlier F85 authorization does not carry forward.


### F92 live result (2026-12-30)

One authorized 12-VM run passed on Virtax 0.1.21 build `8c7846ee18fee6db` with image `10.45.225.97:5000/fission-guest:f92-framed` (digest `sha256:597e6d705afdd37e44e158ba49eed9d3339ef8d8846747e750477dca1cc0bef2`). Evidence: [F92-live-virtax-framed.json](evidence/F92-live-virtax-framed.json); the first attempt failed safely at init (adapter compatibility check ran before sessions linked), cleaned back to zero resources, and its diagnostic is kept in [F92-live-virtax-framed-failure.json](evidence/F92-live-virtax-framed-failure.json).

- 12 running VMs, 4 isolated networks, 3 ready points; source and three children mapped to distinct networks, VMs and disks.
- One genuine held `ReadyForQuery(T)` frame on `db → app-a` (seq 40, length 6, digest `312937e680607b0dc6247d76377b2e285da7dcdf987557903c180d8846ebe696`) matched the sender-retained copy; source read released once returning 900, then all three children verified staged state and released once each.
- Child observers 600 / 700 / 900; source observer 1,000 with wait edge intact (`edgeCount=1`); child wait edges cleared and both backends idle with no XID after endings.
- Isolation: own-group positive controls answered for all 8 app/group probes; every cross-network probe was rejected; public ports 0, public hosts 0.
- Cleanup matched baseline with zero unresolved IDs. Host `fission-host` was hibernated after the run; `boxd manage usage` reported **$0.52 estimated** org usage (billing incomplete); disk-only billing continues while hibernated.

After separate owner authorization, confirm tariff, remaining balance, stop time, host capacity, cluster identity and baseline inventory first. Use only synthetic data and the private Phase 7 image built from this revision.

```sh
# Configure the authorized host environment off camera before running this block.
: "${VIRTAX_API:?missing endpoint}" "${VIRTAX_API_KEY:?missing API key}"
: "${FISSION_PHASE7_IMAGE:?missing image tag}" "${FISSION_REGISTRY_CREDENTIAL:?missing credential ID}"
# Only if separately authorized to publish a new image:
docker build -f Dockerfile.phase7 -t "$FISSION_PHASE7_IMAGE" .
docker push "$FISSION_PHASE7_IMAGE"
export FISSION_F92_AUTHORIZED=1
# Set a new output path for every authorized run; never reuse the retained report.
report="F92-recording-$(date -u +%Y%m%dT%H%M%SZ).json"
node scripts/live_framed_f92.mjs --dry-run --run-id framed-live --report "$report"
node scripts/live_framed_f92.mjs --run-id framed-live --confirm-live framed-live --report "$report"
```

The runner requires `FISSION_F92_AUTHORIZED=1`, `--run-id`, matching `--confirm-live`, `VIRTAX_API`, `VIRTAX_API_KEY` and `FISSION_PHASE7_IMAGE`. It refuses a non-empty baseline or existing evidence path, never prints credentials, exercises the shared coordinator/API/CLI, records baseline/active/inventory evidence, four endpoint receipts, source and child releases, isolation positive/negative controls, outcomes 600/700/900, cleanup and public exposure counts, and writes the selected `--report` path only on success (failure diagnostics go to a new `-failure.json` path). Optional `FISSION_F92_HOST_STATUS` and `FISSION_F92_USD` record host billing context.

The equivalent manual service/CLI sequence remains:

```sh
node scripts/inventory.mjs snapshot baseline.json
export FISSION_STORE=./fission-framed.db
export FISSION_EVIDENCE_SOURCE=live-virtax
export FISSION_PORT=7800
export FISSION_SECRET=<random-session-secret>
node scripts/run_service.mjs
# second terminal
export FISSION_URL=http://127.0.0.1:7800
export FISSION_SECRET=<secret from startup line>
node server/cli/cli.mjs init framed --workload contention --transport framed --image "$FISSION_PHASE7_IMAGE" --cluster <build>
node server/cli/cli.mjs capture framed --name framed-cut
node server/cli/cli.mjs fork framed-cut --copies 3 --run framed
node server/cli/cli.mjs decide A a-commit-b-commit --run framed
node server/cli/cli.mjs decide B a-rollback-b-commit --run framed
node server/cli/cli.mjs decide C cancel-b-a-commit --run framed
node server/cli/cli.mjs verify framed
node server/cli/cli.mjs report framed
node server/cli/cli.mjs destroy framed --confirm framed
node scripts/inventory.mjs check baseline.json
```

Wait for each operation to succeed in `inspect framed --json` before the next mutation. Stop on any failed, blocked or unknown operation; reconcile before another mutation and never resend an ambiguous write. Stop conditions: missing or mismatched held frame, receipt offsets outside K ≤ D ≤ S or wrong held direction, changed XID/PID/nonce/temp UUID, missing wait edge or extra writer, failed source resume, release count not exactly one per universe, any quarantine, wrong observer balance (source 1,000; endings 600/700/900), or any unresolved resource. Record revision, image digest, SDK version, commands from both clients, attempts, four receipts, per-universe release evidence, lineage, egress policy, positive/negative isolation controls, observer results, cleanup and billing state. Require no public exposure. Remove proven run-owned resources in reverse dependency order, verify baseline inventory, and report spend, host billing state and unresolved IDs even on failure. Save sanitized F92 evidence only after the run. One live 12-VM run establishes one demonstration, not repetition.
