# 02 / Architecture and implementation contracts

## One process owns side effects

Keep Node and the pinned Virtax SDK. Extract the coordinator from [demo.mjs](../demo.mjs) into a local service. The CLI and same-origin console use one HTTP API. Only the coordinator holds credentials or dispatches guest commands. Use a single writer, a local SQLite file and a per-run operation queue. No distributed lock service. Serve on loopback with a random session secret, exact Host and Origin checks for browsers, no cross-origin access and restrictive local file permissions. Never include the secret in a URL.

| Proposed boundary | Code to reuse | Responsibility and test seam |
|---|---|---|
| server/domain | verify, inspect | Pure state transitions, proof comparison, error categories. Test from JSON fixtures. |
| server/virtax | pair, link, rpc | Create, wait, read back, inventory and remove. Inject SDK client and deadlines. Test against virtax/testing and live runs. |
| server/store | Replace cleanup array | SQLite migrations, unique commands, ownership, durable events and atomic manifest commit. Kill process between writes. |
| server/operations | Split demo | Provision, capture, restore, decide, reconcile, destroy. Inject clock, store and adapter. |
| guest | [guest.py](../guest.py), [relay.py](../relay.py) | Guard phases, register role and generation, drain, rebind, inspect, decide once. Exercise on local PostgreSQL. |
| clients | New CLI and console | Submit operations and render projections. Replay recorded events without a cluster. |
| evidence | Existing assertions and smoke probes | Export redacted machine-readable proof, outcomes and timing. Separate fake, local and live suites. |

## Evidence contract

The CLI, console and sanitized report must use the same recorded observations for the [three review criteria](05-prd.md#judging-criteria-and-release-evidence). This is a target contract for the implementation.

| Producer | Evidence the coordinator retains | What invalidates the claim |
|---|---|---|
| Virtax adapter · V | Source VM → point → child boot copy → child VM, network ID, NIC egress readback and connectivity controls | Missing mapping, reused writable disk, or a negative connectivity test without a passing positive control |
| Guest and coordinator · D | Capture epoch, generation, both drain receipts, pre-cut proof, resumed proof and each child's proof before decision | Late traffic, inconsistent receipts or any changed session field |
| Operations and store · Q | Attempt ID, revision, environment, monotonic durations, observed balances, injected fault, recovery state and inventory delta | An unknown result labeled successful, missing failed attempts or unexplained resources |

Tag evidence at collection as simulated, local PostgreSQL or live Virtax. Keep expected values separate from observations. Bind every record to its run and operation. Missing fields render as unknown. Preserve the phase and reason when a check fails. Do not reconstruct a past observation from current guest state.

## Minimal durable records

| Record | Required fields and constraint |
|---|---|
| Run | run ID, revision, phase, image digest, cluster identity, source pair, next epoch, opening amount, debit. One active run. |
| Operation | request ID, input digest, run ID, expected revision, state, timestamps, error. Unique request ID. Persist intent before dispatch. |
| Resource | operation ID, logical name, cluster, kind, provider ID, dependencies, owner evidence, lifecycle. Never adopt by name alone. |
| Checkpoint | run ID, epoch, status, source proof, participant receipts, role → source VM / point / boot disk, topology, publication time. Unique run and epoch. Immutable once ready. |
| Branch | branch ID, checkpoint ID, network ID, role → VM / boot disk, matched proof, decision intent, final observer reading. Unique decision per branch. |
| Event | run ID, sequence, operation ID, UTC time, type, sanitized payload. Append with the corresponding state mutation. |

Proof includes memory nonce, app PID, backend PID, XID as a string, temporary UUID, in-transaction and observer amounts. Retain full synthetic proof locally. Display abbreviated values. Keep tickets, API keys and credentials out of events, logs and reports.

## Commands and events

All routes below are proposed. `POST /v1/runs` creates the source. Under `/v1/runs/{id}` expose `GET` snapshot, `GET /events?after=N` via SSE, `GET /report`, and POST operations below. Return 202 with operation ID and accepted revision. Poll `GET /v1/operations/{id}` if streaming is interrupted.

| POST suffix | Payload beyond request ID and expected revision | Guard |
|---|---|---|
| /captures | name | Source open and healthy, no active mutation |
| /forks | checkpoint ID, count 1–3 | Ready checkpoint, sufficient remaining capacity |
| /branches/{branch}/decisions | commit, rollback or extra | Matched child, decision absent |
| /reconcile | none | No running operation, matching cluster |
| /destroy | exact run ID confirmation | No in-flight writes, explicit scope preview |

Resolve identical retries to the original operation before checking revision. Return 409 for stale revisions, conflicting reuse or busy runs, 422 for invalid amounts or unsupported topology. Use a single command transaction to claim the revision and append intent. A queued request never authorizes an automatic repeat of an ambiguous external write.

Example event fixture

```json
{"version":1,"run":"r7","seq":18,"op":"op4","at":"2026-12-28T11:12:13Z","type":"participant.sealed","data":{"role":"app","epoch":2,"generation":4,"tx":477,"rx":892}}
```

Replay from the last sequence, ignore duplicates, refetch the snapshot on a gap and disable mutations while disconnected. Distinguish a captured point, a ready point and a published checkpoint.

## Capture and recovery algorithm

1. Acquire run mutation rights, allocate a durable capture epoch and record pre-cut proof. Track link generation separately. Current JS assumes epoch 1 and the relay increments on attach. Replace both assumptions with an explicit coordinator epoch and independent generation.
2. Enter the recovery scope **before the first arm**. Arm both guests with run, operation, epoch, expected peer and generation. Reject commands outside the phase. Persist acknowledgements. Drain app then DB. Require two distinct registered roles, no outstanding work, reciprocal counters and a quiet local channel.
3. Record each capture intent. Capture DB then app. Persist returned IDs before readiness waits. Check owner, kind, boot mapping, ready, failed and doubtful fields. Use bounded waits. A timeout means unknown remote outcome.
4. Reconnect the original pair with a new ticket. Query full proof. Publish both point mappings in one database transaction only if every check holds. Aborted and unknown epochs remain permanently ineligible.
5. For a child, verify the stored point identities and fresh health, create a new private network and independent boot copies, verify NIC policy and guest role, bind only those two guests, compare proof, then permit a decision. Reject any attempt to initialize an empty child as a new source.
6. On restart, take the exclusive writer lock, verify cluster identity and inventory, inspect both guest phases and classify outstanding operations. Never guess success. Reconcile only exact owned resources. A failure while sealing may leave one relay idle and the other running. Query both, disarm if both are still connected, or complete a known safe drain and rebind if both local sockets are intact. Otherwise block and preserve the source for diagnosis.

| Failure | Required behavior |
|---|---|
| Capture fails after DB point | No publication. Verify source resume, then remove owned orphan point. |
| Machine create response lost | Search by durable operation correlation. Adopt only a uniquely proven match. Block on ambiguity. |
| Decision response lost | Read guest decision receipt, transaction status and observer. Never repeat SQL. If inconclusive, mark unknown. |
| Child proof mismatch | Disable decisions, identify first mismatch, quarantine child. Keep verified siblings usable. |
| Cleanup interrupted | Resume reverse dependencies. Stop and remove child VMs, their disks and networks, then points when unused. Remove source only on explicit whole-run destroy. Verify residual inventory. |

The coordinator database and event sequence support process restart on the same intact host. Storage loss, malicious guests and worker failover remain outside the contract.

## Implementation map

The planned boundaries above are implemented as follows. All paths are relative to the repository root. Node tests run with `npm test`; Python checks are listed in the README.

| Planned boundary | Implemented files | Test files | Responsibility |
|---|---|---|---|
| `server/domain` | `server/domain/contracts.mjs`, `server/domain/coordinator.mjs` | `server/domain/contracts.test.mjs`, `server/domain/coordinator.test.mjs` | Schema validation, debit range, proof comparison, reciprocal receipt verification, expected outcomes, barrier recovery planning, monotonic clock |
| `server/virtax` | `server/virtax/adapter.mjs` | `server/virtax/adapter.test.mjs` | Virtax SDK wrapper: create/wait/read back machines, networks, points, disks, guest exec, inventory and removal; injectable client and deadlines; provider IDs retained on errors |
| `server/store` | `server/store/store.mjs` | `server/store/store.test.mjs` | SQLite (`node:sqlite` `DatabaseSync`) migrations, exclusive writer lock, run revisions, unique request IDs, transactional outbox, resources, checkpoints, branches, events, snapshot and report queries |
| `server/operations` | `server/operations/capture.mjs`, `restore.mjs`, `decide.mjs`, `reconcile.mjs`, `destroy.mjs` | `capture.test.mjs`, `restore.test.mjs`, `decide.test.mjs`, `reconcile.test.mjs` | Capture recovery scope and 18 injection points, isolated restore and quarantine, two-phase decision intent/receipt and observer reconciliation, restart reconciliation, reverse-dependency teardown with foreign-resource preservation |
| `server/evidence` | `server/evidence/report.mjs` | `server/evidence/report.test.mjs` | Redacted report, monotonic timing recorder and summary, inventory diff, evidence-source tagging, unknown tracking |
| `server/api` | `server/api/server.mjs` | `server/api/server.test.mjs` | Loopback HTTP server, session-secret auth, exact Host/Origin checks, 202 mutation acceptance, operation polling, SSE event stream, same-origin console serving, `GET /health` |
| `server/cli` | `server/cli/cli.mjs` | `server/cli/cli.test.mjs` | `init`, `inspect`, `capture`, `fork`, `decide`, `verify`, `reconcile`, `report`, `destroy`; `--json`, revision resolution, exit codes 0–5, secret redaction |
| `server/console` | `server/console/index.html`, `server/console/app.js`, `server/console/style.css` | `scripts/test_console.py`, `scripts/test_concurrent.py` (via `scripts/console_test_server.mjs`) | Same-origin operator console: preflight, source form, capture receipts, fork mapping, decisions, comparison, evidence, recovery, typed teardown; never fabricates unknown values |
| Guest | `guest.py`, `relay.py`, `start.sh`, `Dockerfile` | `test_relay.py`, `probe.py`, `smoke.py`, `scripts/check_image.py`, `scripts/test_preflight.py` | Both guest roles (PostgreSQL start, transaction, relay phases, proof, one decision); relay `idle → open → armed → sealed | failed` with role/peer/generation/monotonic-epoch checks |
| Evidence and support | `demo.mjs` (original four-VM probe), `scripts/inventory.mjs`, `scripts/preflight.py`, `scripts/run_service.mjs`, `scripts/check_plan.py`, `docs/evidence/*` | `demo.test.mjs`, `scripts/inventory.test.mjs`, `scripts/test_preflight.py` | F10 probe and three-branch script, read-only inventory snapshot/diff/check, prerequisite checks, service entry point, plan consistency, sanitized reports |
| Wiring | `server/coordinator.mjs`, `scripts/run_service.mjs` | `server/coordinator.test.mjs` | Wires store, Virtax adapter, image/registry credential, evidence source and fault injection into `provisionRun` and `dispatch` |

### Implementation notes and deviations from the proposal

- **Auth header.** Mutations and reads under `/v1/` use the `X-Fission-Secret` request header with a timing-safe comparison, not a cookie or bearer token. The console receives the secret in the served HTML `<meta name="fission-secret">` tag only; it is never placed in a URL or echoed. `GET /health` and the console assets are unauthenticated. The server binds only `127.0.0.1` or `localhost` and rejects other `Host`/`Origin` values.
- **Run creation hook.** `POST /v1/runs` accepts `requestId`, `runId`, `imageDigest`, `clusterId`, `source: {app, db}` and `debit`. In the live service it calls the coordinator's `provisionRun` hook so the source pair is provisioned before the run is returned; the API test server can run without the hook. New runs return 201, duplicate request IDs return 200 with `duplicate: true`.
- **Mutation response.** Valid new mutations return 202 with `operationId`, the operation, `revision` and `accepted: true`; dispatch happens after the response is written. Duplicate requests resolve to the original operation before the busy guard and are never dispatched again.
- **Routes.** `GET /v1/runs/{id}/report` is implemented as proposed. `GET /v1/operations/{id}`, `GET /v1/runs/{id}`, `GET /v1/runs/{id}/events?after=N` (SSE) and `GET /health` are also implemented. Decision payloads carry `decision: "commit" | "rollback" | "extra"`. Destroy requires `confirm` to equal the run ID (CLI `--confirm <runId>`).
- **Checkpoint IDs.** Checkpoints are addressed as `<runId>:<epoch>`. The CLI `fork` resolves a checkpoint name from the latest capture operation with that name.
- **Journal.** The store uses Node's built-in `node:sqlite` (`DatabaseSync`) rather than an external SQLite package; migrations, a `writer_lock` table and an `outbox` table are present. The outbox records state mutations and events in one transaction.
- **Legacy probe.** `demo.mjs` / `demo.test.mjs` remain as the original F10 four-VM and three-branch probe used to produce `docs/evidence/F10-*`; the product path is `scripts/run_service.mjs` plus the CLI or console.
- **Fault injection.** `FISSION_CAPTURE_FAIL_AT` selects one of the 18 capture injection points; decision tests inject `before-dispatch` and `after-dispatch` at the operation seam.

