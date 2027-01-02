# 08 / Release review (F32 evidence review and F34 clean-checkout rehearsal)

Date: 2026-12-26 (IST) · Reviewer: orchestrator, acting on the owner's instruction to complete
F32 and F34.

## Decision

The V, D and Q claims in `README.md` are **approved as stated**, with the narrowings listed
below. Every claim maps to a reproducible artifact (live evidence in `docs/evidence/`, local
test suites, or both). Unsupported or only partially supported statements are narrowed rather
than repeated.

## Charges and recording allowance (F32)

- boxd cloud org `TBDS`, machine `fission-host` (`785c2fa3-5db7-420f-90a2-48240994c9b4`).
- **Spend at review: $0.249390** of the $30.00 credit; **remaining $29.750610**.
- Phase caps from `docs/05-prd.md` / F01: $8 feasibility (used $0.25, 3.1% of the cap),
  $16 integration (not yet spent), **$6 recording allowance untouched**.
- **Integration session closed:** both coordinator services were stopped; Virtax inventory
  verified at baseline (0 machines, 0 disks, 0 networks, 0 points, 0 public ports, 0 hosts);
  the boxd host was **hibernated** (disk-only billing) after a hibernate→wake test confirmed
  the Virtax cluster returns healthy (`vx node list` all alive, inventory match true).
- To record F35: wake the host, restart `node scripts/run_service.mjs` from `/home/boxd/fission`
  (its store `live.db` and registry are intact), then follow `docs/07-demo-script.md`. Delete
  boxd machine `fission-host` after recording to stop billing.

## Claim-by-claim review

Legend: **Verified** = reproduced live and/or by a passing automated suite; **Narrowed** =
true only under the stated limits.

### V — What the entry does with Virtax

| ID | Claim | Tasks | Artifact / evidence | Reproduction | Expected → observed | Status |
|---|---|---|---|---|---|---|
| V1 | Two independently captured Virtax points (app + PostgreSQL) restore into new VMs on a new private network with copied boot disks | F10, F19, F29 | `F10-live-probe-2026-12-26.json`, `F29-live-*-report.json`, `server/operations/restore.test.mjs` | Live: `run_service.mjs` + CLI/console `capture` → `fork`; local: `npm test` | 4 VMs, 4 disks, 2 networks, point→source VM mapping → observed in F10/F29 reports | Verified |
| V2 | Restored NICs are private with egress disabled; no public routes | F10, F19, F29 | F29 reports (`topology`), `restore.test.mjs`, live `vx port/network/host list` empty | Live CLI/console; `node --test server/operations/restore.test.mjs` | egress false readback on every child; 0 ports/networks/hosts after teardown → observed | Verified |
| V3 | Real memory/session restore, not a cold start: same app PID, nonce, backend PID, XID, temp UUID, in-transaction balance | F08–F10, F29, F31 | `F10-live-probe-2026-12-26.json`, `F10-live-three-branch-2026-12-26.log`, `F31-summary.json` | Live probe/trials; `python smoke.py`; `python probe.py` | Source before/child before/source after proofs identical (appPid 1, nonce `2be4d982…`, backendPid 45, xid 727, tempUuid `f6ff6e01…`, balance 900); cold runs have different nonces → observed | Verified |
| V4 | Eight-guest runs driven from both the CLI and the web console | F29, F24–F26 | `F29-live-cli-debit100-report.json`, `F29-live-web-debit125-report.json`, `F29-web-*.png`, `scripts/test_console.py`, `scripts/test_concurrent.py` | Live CLI (debit 100) and Playwright console (debit 125); browser suites locally | 3 children + source = 8 guests; 900/1000/700 and 875/1000/675; refresh resumed; inventory baseline → observed | Verified |

### D — How hard the problem is

| ID | Claim | Tasks | Artifact / evidence | Reproduction | Expected → observed | Status |
|---|---|---|---|---|---|---|
| D1 | Cooperative two-guest barrier with reciprocal drain receipts and explicit capture epoch vs link generation; fails closed on unarmed EOF, barrier traffic, wrong peer/generation/epoch, partial seal, timeout | F17 | `test_relay.py`, `guest.py`, `relay.py`, F10/F29 receipts | `python -m unittest test_relay -v`; live capture receipts in reports | 24 tests pass; live receipts reciprocal (333/696; 453/910) → observed | Verified |
| D2 | Capture recovery scope entered before the first arm; 18 failure-injection points produce no partial ready group; source resume is verified before orphan-point removal; unprovable cases block and preserve the source | F18, F30 | `server/operations/capture.test.mjs`, `F30-drill-partial-capture-report.json`, `F30-drill-reconcile-report` (`F30-drill-restart-reconcile-report.json`) | `node --test server/operations/capture.test.mjs`; live `FISSION_CAPTURE_FAIL_AT=after-point-db`; kill mid-capture + `reconcile` | All 18 injection points abort/block with no ready checkpoint; live drill aborted epoch 1, removed orphan point, source resumed, inventory baseline → observed | Verified |
| D3 | Restore isolation checks: wrong network, reused disk, doubtful point and changed nonce prevent decisions; bad children are quarantined while siblings stay usable | F19 | `server/operations/restore.test.mjs` | `node --test server/operations/restore.test.mjs` | 29 tests: each defect quarantines the child and blocks `recordDecision`; sibling verified → observed | Verified (local tests) |
| D4 | Two-phase decision: durable intent before dispatch; lost reply after commit/extra recovered from the observer; ambiguous rollback stays unknown/blocked; no second SQL dispatch; competing requests rejected; unknown outcome stops the sequence | F20, F25, F30 | `server/operations/decide.test.mjs`, `scripts/test_console.py`, `F30-drill-duplicate-decision-report.json` | `node --test server/operations/decide.test.mjs`; live duplicate decision after restart; browser unknown-stop test | Dropped extra/commit recovered (observer 700/900), rollback stays unknown; duplicate decision after restart failed with `branch ... is decided`, one intent event → observed | Verified |
| D5 | Restart reconciliation and reverse-dependency teardown: kill before/after commit, mid-deletion convergence, foreign resources survive and appear in the inventory diff | F21, F30 | `server/store/store.test.mjs` (child-process kills), `server/operations/reconcile.test.mjs`, `F30-drill-foreign-*.json` | `npm test`; live kill/reconcile and foreign-network drill | Crash before commit leaves nothing; crash after commit survives; reconcile converges; foreign network survived destroy and showed in `added`, then baseline restored → observed | Verified |

### Q — How well it is built

| ID | Claim | Tasks | Artifact / evidence | Reproduction | Expected → observed | Status |
|---|---|---|---|---|---|---|
| Q1 | Reproducible local suites: Node, Python, browser and concurrency tests plus Docker image check (historical counts; current re-verification below) | F02, F14–F27 | `package.json`, `test_relay.py`, `scripts/test_console.py`, `scripts/test_concurrent.py`, `scripts/check_image.py` | Fresh checkout commands in `README.md` and below | 236 Node, 30 Python, 18 browser, 6 concurrent tests pass; probe/smoke pass; Docker check passes → observed | Verified |
| Q2 | Repeatable live results with every attempt recorded and honest statistics | F31 | `F31-summary.json`, `F31-trial-*-report.json`, `F29-*`, F30 drill reports | Live CLI trials via `scripts/run_service.mjs` | 6 consecutive successes (3×100, 3×125); failed attempts recorded from F30; medians: pause 3.25 s, cold 25.33 s, restored 2.43 s, branch 4.89 s; p95 omitted (<20 samples) → observed | Verified (Narrowed: n=6, single host) |
| Q3 | Cleanup accounting against baseline inventory and exact resource IDs; foreign resources never deleted | F07, F10, F21, F29, F30 | Inventory checks in `docs/evidence/` (`F07`, `F10`, `F29`, `F30`, `F34`) | `node scripts/inventory.mjs check baseline.json` | `match: true` after every trial; foreign network listed in diff and removed manually → observed | Verified |
| Q4 | Redacted report with monotonic timings, VM lineage, receipts, proofs, observed outcomes, failed attempts, honest unknowns and inventory diff | F27 | `server/evidence/report.test.mjs`, `F29-*report.json`, `F31-summary.json` | `node --test server/evidence/report.test.mjs`; `report` CLI command | 16 tests pass; live reports have `redacted: true`, timings summaries, `failures`, `unknowns`, inventory diff; secret/ticket scan clean → observed | Verified |
| Q5 | CLI and web share one coordinator; duplicates and competing decisions dispatch once; SSE reconnect preserves order and blocks stale actions | F22–F26 | `server/api/server.test.mjs`, `scripts/test_console.py`, `scripts/test_concurrent.py` | `node --test server/api/server.test.mjs`; browser/concurrent suites | 20 API tests; double-click and competing CLI decision dispatch once; reconnect keeps order, stale confirmation cleared → observed | Verified |
| Q6 | F30 crash bug fixed: stale operations allow `reconcile` only; active ones stay busy; console keeps Reconcile available | F30 fix | `server/api/server.test.mjs`, `scripts/test_console.py` (test 18), live drill B | `npm test`; `python -m unittest scripts.test_console -v` | Reconcile accepted after crash; active operation returns 409 busy; live recovery succeeded → observed | Verified |

## Narrowed claims and gaps

1. **Bad-receipt rejection** is evidenced by local relay/capture suites only; no live
   tampered-guest drill was run.
2. **Statistics**: six trials per amount is below the PRD's p95 threshold; only medians, min
   and max are reported (n=6). Restored readiness was faster than cold in these samples; the
   claim is session continuity, not speedup.
3. **Topology limits**: one boxd host, one Virtax worker and one pool file; no live
   migration/failover, no multi-host test, no arbitrary/asynchronous traffic; supported
   workload is one synchronous session with one boot disk per guest.
4. **Source observer reading** is not separately persisted in the store; the report's
   `outcomes.source.observer` uses the opening amount, while continuity is proven by the
   inspected source proof and the post-decision checks.
5. **Web console** is loopback-only by design; the live web trial ran Playwright on the host.
6. **Docker image check** on Windows Docker Desktop needed longer timeouts (45 s command,
   120 s start, 90 s removal) after the fresh-checkout rehearsal hit slow daemon responses;
   `scripts/check_image.py` was updated and the check passes cleanly.
7. **Repository revision**: the workspace is not a git repository; revision is pinned by
   `docs/release-manifest.json` (SHA-256 tree hash of all files except `node_modules`,
   `__pycache__` and the manifest itself).
8. **Credential hygiene**: the boxd API key was shared in chat during setup; rotate it before
   or after publication. No secret, ticket or private key is present in the repository
   (`ca.key` left by a mis-executed local command was removed and the scan is clean).

## Documentation and evidence checks (F32/F34)

- Local markdown links: **46 checked, 0 broken** across `README.md` and `docs/*.md`.
- Evidence files: **29 files**, all valid JSON where applicable, sanitized (no `bxd_` keys,
  session secrets, relay tickets or private keys).
- Secret scan (README, docs, server, scripts): **clean**.
- Revision manifest: `docs/release-manifest.json`.

## F34 clean-checkout rehearsal

### Local fresh copy (Windows, no existing `node_modules`)

| Check | Result |
|---|---|
| `npm ci` + `npm test` | 236 tests, 236 pass |
| `python -m unittest test_relay scripts.test_preflight` | 30 OK |
| `python scripts/preflight.py` | passed |
| `python scripts/check_plan.py` | 36 tasks, 11 requirements |
| `python probe.py` | PASS commit 900 / rollback 1000 / extra 700 |
| `python smoke.py` | PASS debits 100 and 125 across generations 1–2 |
| `python -m unittest scripts.test_console` | 18 OK |
| `python -m unittest scripts.test_concurrent` | 6 OK |
| `docker build` + `python scripts/check_image.py` | PASS (image `sha256:9b9552aa…`, amd64, clean teardown) |

### Live CLI rehearsal from a fresh checkout on the host (no console)

Fresh copy at `/home/boxd/rehearsal`, separate store `rehearsal.db`, service port 7801, live
Virtax 0.1.21 cluster and guest image. CLI-only flow, debit 100:

`init rehearsal` → `inspect` → `capture --name before-commit` → `fork --copies 3` →
`decide A commit` (900) / `decide B rollback` (1000) / `decide C extra` (700) → `verify`
(`consistent: true`, all `matchedProofMatchesSource: true`) → `report` → `destroy --confirm
rehearsal` → inventory check `match: true`.

Evidence: `docs/evidence/F34-rehearsal-report.json`,
`docs/evidence/F34-rehearsal-inventory-check.json`.

### Release contents

- Sanitized: evidence contains only resource IDs, proofs, timings and redacted reports.
- Links valid; commands in `README.md` and `docs/07-demo-script.md` verified in the rehearsal.
- Owner authorization: per the owner's instruction, F32 and F34 were delegated to the
  orchestrator and completed; public repository/video publication and submission remain the
  owner's steps (F35, F36).

## F92 addendum (2026-12-30): framed contention live review

This addendum records the Phase 7/F92 claim and narrows it honestly. The earlier F32/F34 review remains historical.

### Live evidence

| ID | Claim | Tasks | Artifact / evidence | Reproduction | Expected → observed | Status |
|---|---|---|---|---|---|---|
| V5 | One 12-VM framed-contention run: source + three isolated 3-VM children on 4 networks, 3 ready points, held `ReadyForQuery(T)` frame matched sender-retained copy, 4 independent releases, isolation and baseline cleanup | F86–F92 | `F92-live-virtax-framed.json`, `F92-live-virtax-framed-failure.json` | Authorized `scripts/live_framed_f92.mjs --run-id framed-live --confirm-live framed-live` | 12 running VMs, 4 networks, 3 ready points; held seq 40 len 6 matched; source + 3 child releases; isolation 8/8; public 0/0; cleanup match true → observed | Verified (one run) |
| D6 | Genuine response frame is held before local delivery while app-b waits on app-a's row lock; receipts satisfy `K ≤ D ≤ S` with one retained sender frame and one staged receiver copy; restore releases exactly once; lost ACK/quarantine and ambiguity block | F86–F91 | `test_framed_witness.py`, `test_framed_guest.py`, `framed-capture/restore/reconcile.test.mjs`, `F91-local-framed.json` | `python -m unittest test_framed_witness test_framed_guest -v`; `npm run test:framed` | Witness holds/releases once; 3 clean local coordinator runs 600/700/900; capture-fault and quarantine attempts clean; framed release-ACK quarantine; ambiguity blocks with zero duplicate dispatch | Verified (local real PG + one live run) |
| Q7 | Reproducible evidence and fail-closed implementation: 342 Node tests, framed Python suites, 236/236 evidence checks, sanitized live evidence, runner dry-run/authorization/cleanup guards | F86–F92 | `npm test`, `npm run verify:evidence`, `scripts/live_framed_f92.mjs`, `scripts/f92_runner.test.mjs` | Fresh checkout commands in `README.md` / `JUDGE.md` | 342 Node pass; 236/236 verifier pass; dry-run/refusal guards pass; live cleanup verified | Verified |

### Charges and host state (2026-12-30)

- boxd cloud org `TBDS`, host `fission-host` (`785c2fa3-5db7-420f-90a2-48240994c9b4`).
- `boxd manage usage` after F92: **$0.52 estimated** of the $30.00 credit (billing incomplete).
- Host was woken for F92 and **hibernated** after the run; disk-only billing continues. Delete `fission-host` to stop all host billing.
- F92 live image: `10.45.225.97:5000/fission-guest:f92-framed` (digest `sha256:597e6d705afdd37e44e158ba49eed9d3339ef8d8846747e750477dca1cc0bef2`), Virtax 0.1.21 build `8c7846ee18fee6db`.

### Narrowed claims

1. **One live demonstration, not repetition.** F92 is a single authorized 12-VM run; no repeatability or p95 claim is made for framed contention.
2. **Controlled frame hold.** The claim is one complete server-to-client `ReadyForQuery(T)` frame retained by a relay at the cut with an outstanding client read; it is not packets in physical transit, arbitrary TCP snapshots, partial frames or arbitrary application migration.
3. **Local F91 is real PostgreSQL with simulated VM resources**, not live VM-fork continuity; only F92/F85 are live Virtax continuity evidence.
4. **Bounded workload:** one synchronous session per registered app, one boot disk per guest, egress-off private networks, one local coordinator, one host; no arbitrary apps, async traffic, multi-host failover or encryption.
5. **First F92 attempt failed safely at init** (adapter framed compatibility check ran before sessions linked); it cleaned to zero resources and its diagnostic is retained. The successful rerun is the F92 live evidence.

### Revision

- Local checkpoint: `1addf7f` (`phase7-local-complete`)
- F92 runner: `7933a93` (`f92-runner-prepared`)
- F92 live evidence: `50a5df1` (`f92-live`)

### Final local re-verification (2027-01-02)

A clean checkout at `fd646b9` was re-verified from an independent session before the F35 recording. These counts supersede the earlier historical rehearsal table above.

| Check | Result |
|---|---|
| `npm ci && npm test` | **355/355** pass (includes the 13 Raftiverse mesh/runner Node tests) |
| `npm run verify:evidence` | **236/236** pass |
| `node raftiverse/cli.mjs verify` | **13/13** Node tests + **88/88** verifier |
| `npm run test:framed` | 3 clean local coordinator runs at 600/700/900, capture-fault and quarantine attempts, empty cleanup |
| `python -m unittest test_relay test_framed_relay` | **27/27** pass |
| `python -m unittest test_framed_guest test_framed_witness test_contention test_pg_v3_proxy` | **26/26** pass against a real local PostgreSQL cluster |
| `python -m unittest test_commit_gate scripts.test_preflight` | **11/11** pass |
| Secret scan across repository text | No real credentials; only deliberate test fixtures |
| Public links | Repository, GitHub Pages explorer and hackathon site all respond 200 |

- `npm run test:framed` no longer rewrites `docs/evidence/F91-local-framed.json` on every run; use `npm run test:framed:record` to refresh that artifact.
- Continuous integration now covers both layers: `.github/workflows/fission.yml` runs the Node suites, the evidence verifier and the Python relay/framed/real-PostgreSQL tests; `.github/workflows/raftiverse.yml` runs the Raftiverse verifier and Go Raft matrix.
