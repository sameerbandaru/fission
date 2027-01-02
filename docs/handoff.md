# FISSION · Engineering handoff

## 2027-01-02 · F94 Virtax `v0.1.30` core fork (`rules 17`) + live eBPF wire-frame proofs

With explicit owner authorization (Path 1, up to $10 spend on disposable `fission-host`), we saved a safety boxd checkpoint (`ckpt_4d3f799f320440f28b8510f805e9f55d`, `pre-v0130-fork`), upgraded `fission-host` (`6.18.0-boxd6`) to `v0.1.30`, and built/deployed our **`rules 17`** core fork (`build a9700d1708154b62`, **43 files, +2,752/−39**, reproducible patch [`virtax-fork/virtax-v0.1.30-fission-rules17.patch`](../virtax-fork/virtax-v0.1.30-fission-rules17.patch), verified with `git apply --check` against pristine `v0.1.30`).

- **Live `F94-A` ([`F94-A-live-ebpf-pg15-10x.json`](evidence/F94-A-live-ebpf-pg15-10x.json)):** **10/10** consecutive live trials on unmodified PostgreSQL 15 + two unmodified `psql` processes (zero custom relay, zero VXLAN). Kernel eBPF (`VIRTAX_CUT_GATES` + `VIRTAX_CUT_RING`) intercepted exact 133B Ethernet / 67B PG wire-v3 `ReadyForQuery('T')` (`5a0000000554`, SHA-256 `afc9de5f…`), paused all 3 VMs with `strict_overlap=true` (`16.34–34.39 ms`, median `20.31 ms`), passed **2/2** `hold_vs_inject` proofs (`VIRTAX_LINK_FAULTS` dropped 6 retransmits per proof (12 total) until `AF_PACKET` `SOCK_RAW` with RFC 1071 checksum finalization injected the raw frame → `900` → `600`), settled forks at `600 / 700 / 900` with source at `1,000`, and passed the caller `SIGKILL` (`-9`) mid-cut resilience test (`0/3` stranded pauses).
- **Live `F94-BC` ([`F94-BC-live-ebpf-redis-etcd.json`](evidence/F94-BC-live-ebpf-redis-etcd.json)):** Unmodified `Redis 7` single-write in-flight RESP `SET` replication frame (`*3\r\n$3\r\nSET\r\n$13\r\nwire:critical\r\n$18\r\ncaptured-in-flight\r\n`, `13.91 ms` overlap, `same_pids=true`, `same_tcp_sockets=true`, zero VXLAN) branched at the same microsecond into `SURVIVED` (`deliver` + power-cut) vs `LOST` (`drop` + `5` eBPF-dropped packets + power-cut); unmodified `etcd 3.5.17` preserved **28/28** established peer TCP sockets on pure `eth0` (`20.76 ms` overlap, pre-fork watch diverged) and isolated leader `e2` purely in eBPF (`71` Raft packets dropped, term `2 → 3`); lifecycle-triggered `measure.rs` detected a `+685.17 MiB` 6-fork burst in `700 ms`.
- **Rust & Node/Python verification:** **`1,269/1,269`** `virtax-cluster` unit & architectural-invariant tests + `1/1` `virtax-network cut::tests` ([`F94-D-rust-tests.txt`](evidence/F94-D-rust-tests.txt)); `npm run judge` passes **250/250** FISSION checks, **88/88** Raftiverse checks, **18/18** Node negative tamper tests, **11/11** Python negative tamper tests, and non-mutating explorer verification.
- **Host & billing state:** Final `vx` inventory verified completely empty (`0` machines, `0` points, `0` networks, `0` disks). `fission-host` confirmed **`hibernated`**. Session spend: **~$0.61** (cumulative TBDS org usage `$1.41`, remaining balance **`$28.81`** of `$30.00`).
- **Owner-only remaining:** Review voiced `docs/F35-demo.mp4`, push updated branch to GitHub, release/delete `fission-host` when done, and submit via the official hackathon form before 3 Jan 2027 04:29 IST.

## 2027-01-02 · F93 offline release checks

The [judge path](../JUDGE.md) starts with `npm run judge` from the repository root (Node 22+, npm, Python 3.11+ as `python`). Verified in a temporary copy without `node_modules`. The original verifiers accepted five altered copies: missing F92, changed staged digest, missing Redis socket, failed etcd trial and a contradictory Redis `WAIT` count. The updated verifiers rejected **5/5**, each with a nonzero exit. The [F92 tests](../scripts/verify_f92.test.mjs) and [Raftiverse tests](../raftiverse/test_verify_all.py) exercise these and additional negative controls. Original evidence was not modified. A stale explorer also failed instead of being overwritten.

- Recorded artifacts: **238/238** FISSION and **88/88** Raftiverse checks. `npm test`: **367/367**. `python -m unittest discover -s raftiverse`: **24** tests. The checks validate consistency, not independent cloud provenance.
- Real local PostgreSQL: `python framed_witness.py` released one six-byte frame, rejected a second release, kept the waiter blocked, and returned 900 inside / 1,000 outside. Both `test_framed_witness` cases, `python probe.py` and `python smoke.py` passed. `npm run test:framed` passed three clean runs plus capture fault and quarantine with simulated VM resources.
- **F35 and F36 remain owner-only.** The [F35 silent MP4 draft](F35-demo.mp4) is 127 s (H.264, 1920×1080, 24 fps, 3,048 frames decoded). [Recording notes and optional narration](07-demo-script.md) distinguish replay from local execution. No new Virtax session, publication, host/billing check or submission was performed. The historical counts below refer to earlier revisions.

## 2027-01-02 · Final verification and handoff

**State.** All Codex engineering, evidence and verification work is closed. F35 (record the <=3-minute video, publish and confirm the repository/video URLs, release the host) and F36 (submit through the official form) remain owner-only and are the only open tasks.

**Re-verified from a clean checkout at `fd646b9`:**

- `npm ci && npm test`: **355/355** pass, including the Raftiverse mesh and runner Node tests.
- `npm run verify:evidence`: **236/236**. `node raftiverse/cli.mjs verify`: **13/13 + 88/88**.
- `npm run test:framed`: three clean local coordinator runs at 600/700/900 plus capture-fault and quarantine attempts, empty cleanup.
- Python: `test_relay`, `test_framed_relay`, `test_commit_gate`, `scripts.test_preflight`, `test_framed_guest`, `test_framed_witness`, `test_contention`, `test_pg_v3_proxy` all pass against local PostgreSQL.
- `.github/workflows/fission.yml` now runs the Node, evidence and Python suites in CI alongside the Raftiverse workflow.
- `npm run test:framed` is hermetic; `npm run test:framed:record` refreshes `docs/evidence/F91-local-framed.json`.
- The new CI workflow surfaced and fixed one real concurrency defect and two flaky test assumptions: `relay.py`'s pump no longer holds the state lock across blocking `select()` calls (it previously starved `arm`/`seal`/`status` under load), `test_relay.py` waits for seal completion instead of a fixed sleep, and `test_framed_guest.py` locates the retained held frame by sequence rather than buffer position. Python relay suites dropped from ~5 minutes to seconds in CI.

## 2026-12-29 · F83 and F84

**F83 · Shared clients.** [CLI/API regression](../server/cli/cli.test.mjs) and [console checks](../scripts/test_console.py) cover the contention selector, lock proof, four receipts, three ordered endings and the redacted report. Chromium and concurrency tests passed 25/25 including the keyboard, 390 px and 1440 px layouts, duplicate confirmation and disconnects.

**F84 · Local coordinator.** Run `npm run test:contention` from the repository root. [Harness and limitations](10-contention.md#local-coordinator-test--f84). Observed the three SQL endings at 600, 700 and 900. The source remained blocked at 1,000 and the other databases were rechecked after each ending. The test verified the report and empty simulated inventory. The children are freshly initialized PostgreSQL workloads with mapped identities. This is no evidence of a VM fork.

The first local run quarantined a child without a detailed reason. A later attempt hit the guest startup timeout and another reached all three endings before the report rejected the inventory fixture. The harness now logs quarantine diagnostics, allows more time for cluster creation and supplies the versioned inventory envelope. Two subsequent full runs passed. The initial quarantine remains unexplained. On recurrence inspect the reported branch reason and native wait proof before changing any admission check.

**F84 follow-up.** Three further baseline runs reached 600/700/900 without a quarantine. The third guest process exited with Windows status 0xC0000005 during teardown. The guest now wakes and joins the blocked worker before closing its SQL connection. Separately, a template-database regression reproduced a false extra-writer result when a sibling held a lock with the same relation OID. The query now scopes relation locks to the observed database. The original quarantine cannot be attributed to either finding. New diagnostics identify the branch and native proof failure. All three post-change runs passed through cleanup. See the [two regression tests](../test_contention.py) and [local harness](../scripts/contention_local.mjs).

**Regression checks.** Node passed 307/307 including SDK argument encoding, stale seal receipts and proof drift between restore and dispatch. The 34 Python relay and contention tests, pair probe, smoke check and standalone contention probe passed. The Phase 2 image built locally before the F84 follow-up. An isolated Docker test started all three roles, verified the wait and observed 900 after cancelling B, rolling it back and committing A. The test containers and internal network were removed. The plan check covered 85 tasks and 21 requirements. The offline evidence verifier passed 209/209.

**F85 · Open.** No paid operations or image publication were performed. Obtain owner authorization, verify tariff, balance and stop time, then verify the new contention image and baseline inventory before the 12-VM run. The historical F43 image cannot supply the new guest proof. The last recorded host state below was not rechecked during local testing.

**2026-12-30 · F92 live** — One authorized framed-contention run passed on live Virtax: [F92-live-virtax-framed.json](evidence/F92-live-virtax-framed.json). 12 VMs, 4 networks, held `ReadyForQuery(T)` frame seq 40, source + 3 child releases, 600/700/900, source 1,000 with edge intact, 8 isolation probes (own answered, cross rejected), public exposure 0, baseline cleanup match true. First attempt failed safely at init and cleaned to zero; diagnostic kept. Host `fission-host` hibernated after run; `boxd manage usage` $0.52 estimated (incomplete).

**2026-12-28 · F64–F75** — [Local discovery and replay](09-phase5.md) found a duplicate payment after a lost COMMIT reply. [F76 passed on live Virtax](09-phase5.md#f76-live-results). Both runs returned to baseline with no unresolved IDs. The host is hibernated and disk charges continue. At 22:09 IST the usage API reported $0.424083 cumulative, up from $0.385564, with billing incomplete. The 21:55 IST hibernation target was missed. Hibernation was confirmed at 22:08 IST.

## Historical handoff through Phase 4

Last updated: 2026-12-26 (IST)

## Current state

**Completed (34 of 36):** F01–F34.
**Open (owner only):** F35 (record ≤3-minute video, publish repository and video, release
host), F36 (submit through the official form).

All Codex implementation, live-evidence, review and rehearsal work is complete. F32 and F34
were completed by the orchestrator on the owner's instruction; see
`docs/08-release-review.md` for the claim-by-claim V/D/Q review, narrowed claims, charge
verification and the clean-checkout rehearsal results. Revision is pinned by
`docs/release-manifest.json`.

## Live environment

- **Host:** boxd cloud org `TBDS` (region `fra`), machine `fission-host`,
  id `785c2fa3-5db7-420f-90a2-48240994c9b4`, 16 vCPU / 32 GiB, Ubuntu 24.04.5, kernel
  `6.18.0-boxd6` (gcc-built), `/dev/kvm`, systemd, Docker, Node v24.24.0, Python 3.12.
- **Virtax:** 0.1.21 (cluster build `8c7846ee18fee6db`), nodes `ctl-0`, `worker-0`,
  `ingress-0`; API `10.45.225.97:7400`; installer state and operator API key in
  `~/virtax-one/.virtax-state/` (private, not in repo); 48 GiB pool file.
- **Guest image:** `10.45.225.97:5000/fission-guest:f17` in a local TLS registry on the host
  (CA trusted on host), pushed digest
  `sha256:c51c033a4726bcec9e18fae9c8b033f987fc4599eb9e43bb745d41ee2096420a`; Virtax registry
  credential `rgc_65fca5720f46e9ddcbf5` (`fission-local`).
- **Coordinator service on host:** `node scripts/run_service.mjs` with store
  `/home/boxd/fission/live.db`, API `http://127.0.0.1:7800`; session secret and URL are in
  `/home/boxd/fission/service.json` (chmod 600, never committed). Repo copy at
  `/home/boxd/fission`. **Services are stopped and the boxd host is hibernated** (disk-only
  billing) after F32/F34; wake it and restart the service for the F35 recording.
- **Spend at F32 review:** boxd cloud usage **$0.249390** of the $30.00 org credit (all probe
  machines deleted; only `fission-host` remains, hibernated). Feasibility cap $8 (used
  $0.25); $6 recording allowance untouched.
- **Host release:** delete boxd machine `fission-host` (removing Virtax guests does not stop
  host billing). No other boxd machines exist. Wake for recording: `boxd machines.wake
  fission-host` (or `b.machines.wake(...)`), then restart the coordinator service.

## F32/F34 review and rehearsal (completed 2026-12-26)

- Claim-by-claim V/D/Q matrix, narrowed claims, charges and rehearsal results are in
  `docs/08-release-review.md`.
- Local fresh-checkout rehearsal (Windows, no `node_modules`): `npm ci`, `npm test` 236 pass,
  30 Python tests OK, preflight passed, `probe.py`/`smoke.py` PASS, 18 browser tests, 6
  concurrent tests, Docker build + `check_image.py` PASS (timeouts hardened after slow Windows
  Docker Desktop responses).
- Live CLI rehearsal from a fresh checkout on the host (no console), debit 100: init → inspect
  → capture → fork 3 → commit 900 / rollback 1000 / extra 700 → verify consistent → report →
  destroy → inventory match true. Evidence: `docs/evidence/F34-rehearsal-report.json`,
  `F34-rehearsal-inventory-check.json`.
- Documentation/evidence checks: 46 local links valid, 29 evidence files valid and sanitized,
  secret scan clean, stray local `ca.key` removed.
- Integration session closed: services stopped, Virtax inventory at baseline, host hibernated
  (hibernate→wake tested: cluster healthy and inventory match true after wake).

## Live results (2026-12-26)

### F10 — four-VM proof (first live milestone)

Probe run `fission-fdb29827`, debit 100: four distinct VMs, four disks, two private networks;
reciprocal receipts 333/696; identical proof before/after (appPid 1, nonce
`2be4d9829ce9c9096b92b6de8208896f`, backendPid 45, xid 727, tempUuid
`f6ff6e01-15c8-4e4c-a3b5-3c0a97739f9a`, balance 900); source observer 1000, child 900 after
commit; source resumed 3318 ms; cleanup ok; inventory match true. Full three-branch run:
900 / 1000 / 700; source resumed 2802 ms; inventory match true.

### F29 — eight-guest acceptance from both clients

- Trial 1 (`payments`, debit 100) driven by the **CLI**: capture → fork 3 → commit 900 /
  rollback 1000 / extra 700 → verify consistent → report → destroy; inventory baseline true.
- Trial 2 (`payments125`, debit 125) driven by the **web console** (Playwright on host):
  capture receipts 453/910 MATCH, refresh resumed state, 3 branches (875 / 1000 / 675),
  destroy succeeded, mobile 390 px no overflow; inventory baseline true.
- No public ports, networks or hosts remained after teardown (`vx port/network/host list`
  empty). Network readback verified `egress: false` and child network IDs on every child.

### F30 — fault drills (live)

- **Partial capture after DB point** (`FISSION_CAPTURE_FAIL_AT=after-point-db`): operation
  failed `injected failure: after-point-db`; checkpoint epoch 1 `aborted` (never ready); source
  resumed and verified; orphan point removed (`vx point list` empty); destroy ok; inventory
  baseline true. Report lists the failed attempt and honest unknowns.
- **Coordinator killed mid-capture, restart, reconcile**: after SIGTERM during capture the
  operation stayed `running`. **Bug found and fixed:** the API busy guard rejected `reconcile`
  with 409 while a stale operation remained, blocking recovery; now the API tracks in-process
  active dispatches and allows `reconcile` for stale operations (other mutations stay busy
  until reconciled), and the console keeps Reconcile enabled. Reconcile then verified source
  resume, removed the orphan point, aborted epoch 1, marked the capture failed; destroy ok;
  inventory baseline true.
- **Restart + duplicate decision**: after restart the verified branch resumed; first decide A
  commit succeeded (900); a second decide with a new requestId was rejected at dispatch
  (`branch ... is decided and cannot decide`), recorded as a failed attempt; a replay with the
  same requestId returned 200 duplicate; one `branch.decision.intent` event; source 1000;
  inventory baseline true.
- **Foreign resource survives cleanup**: a foreign network created outside the run survived
  destroy; inventory check reported `match: false` with that network in `added`; removing it
  manually restored `match: true`.
- **Bad-receipt rejection** is evidenced by the local relay/capture suites (`test_relay.py`,
  `server/operations/capture.test.mjs`), not by a live tamper drill.

### F31 — repeatability and timings

Six consecutive live successes (3 × debit 100, 3 × debit 125), 8 guests per trial, same host
and image; every trial `consistent: true`, `failures: 0`, `inventory match: true`.

| Metric | Median | Min | Max | Samples |
|---|---:|---:|---:|---:|
| Pause (admission close to verified source resume) | 3.25 s | 3.12 s | 3.60 s | 6 |
| Cold query (fresh source pair) | 25.33 s | 23.78 s | 26.37 s | 6 |
| Restored query (child pair) | 2.43 s | 2.23 s | 2.58 s | 6 |
| Branch latency (accepted fork to matched proof) | 4.89 s | 4.46 s | 5.19 s | 6 |

p95 is omitted because each kind has fewer than 20 samples (per PRD policy). Restored
readiness was faster in these samples; the claim is session continuity (same nonce, PIDs, XID,
temp UUID), not speedup. Conditions: boxd 16 vCPU / 32 GiB, Virtax 0.1.21 build
`8c7846ee18fee6db`, guest image `10.45.225.97:5000/fission-guest:f17`, 8 guests per trial.

## Implemented architecture

- `server/domain/` — contracts + pure coordinator helpers (receipts, proof comparison,
  expected outcomes, barrier recovery planning, clock).
- `server/virtax/adapter.mjs` — SDK adapter with injected client/clock, provider-ID retention
  on errors, inventory snapshot, removal helpers.
- `server/store/store.mjs` — SQLite journal (`node:sqlite`): migrations, writer lock,
  revision checks, transactional outbox, resources, checkpoints (immutable once ready; terminal
  epochs cannot become ready), branches (one decision), events.
- `server/operations/` — capture (18 failure-injection points, recovery scope, atomic ready
  publication), restore (isolation checks, quarantine, fresh tickets), decide (two-phase
  intent/receipt, observer reconciliation, unknown blocking, sibling/source checks), reconcile
  (restart classification, orphan cleanup), destroy (reverse-dependency teardown, foreign
  preservation).
- `server/evidence/report.mjs` — redacted report, timing recorder/summary, inventory diff.
- `server/api/server.mjs` — loopback HTTP API, session-secret auth, Host/Origin checks,
  operation status, resumable SSE with gap/ahead resync, console static serving, report
  endpoint.
- `server/cli/cli.mjs` — init/inspect/capture/fork/decide/verify/reconcile/report/destroy with
  JSON output and exit codes.
- `server/console/` — same-origin vanilla JS console (source form, preflight, receipts and
  mappings, fork gating, decisions with confirmation, comparison, evidence, recovery, typed
  teardown).
- `server/coordinator.mjs`, `scripts/run_service.mjs` — live wiring: source provisioning,
  operation dispatch, timing/inventory events, service entry point.
- `guest.py`, `relay.py` — guarded guest protocol (role-aware barrier, reciprocal receipts).
- Tests: `npm test` (236 Node tests), `python -m unittest test_relay scripts.test_preflight`
  (30), `python probe.py`, `python smoke.py`, `python -m unittest scripts.test_console -v`
  (18 Playwright), `python -m unittest scripts.test_concurrent -v` (6 Playwright+CLI).

## Evidence files (docs/evidence)

- F07 baseline inventory; F10 live probe log/json, three-branch log, after-probe and
  after-full inventory checks.
- F29 live CLI (debit 100) and web (debit 125) reports, web trial log, desktop/mobile
  screenshots, inventory checks.
- F30 drill reports (partial capture, restart reconcile, duplicate decision) and inventory
  diffs (including foreign network).
- F31 summary with medians and all trial reports.
All sanitized: no API keys, session secrets, relay tickets or private keys.

## Verification executed this session (summary)

| Suite | Result |
|---|---|
| `npm test` | 236 pass |
| `python -m unittest test_relay scripts.test_preflight` | 30 OK |
| `python probe.py` / `python smoke.py` | PASS |
| `python -m unittest scripts.test_console -v` | 18 OK |
| `python -m unittest scripts.test_concurrent -v` | 6 OK |
| `python scripts/check_plan.py` | 36 tasks, 11 requirements |
| Live Virtax F10/F29/F30/F31 | PASS (see above) |

## Remaining risks / notes

- The repository is not a git repository; the owner will publish it (F34/F35).
- The boxd API key was pasted in chat earlier; rotate it before/after publication. The
  coordinator session secret lives only in `/home/boxd/fission/service.json` on the host.
- The host and coordinator service are still running for the owner's rehearsal/recording;
  delete boxd machine `fission-host` when done to stop billing.
- Single-host limits: one worker/pool file, no migration/failover, synchronous single-session
  workload only, relay ticket is not encryption, local loopback trust model.
- The live report's `outcomes.source.observer` uses the opening amount (the store does not
  persist a separate source-observer reading); source continuity is proven by the inspected
  source proof and reconcile/decide checks.
- F33 secret scan is clean after removing a stray local `ca.key` left by a mis-executed local
  command (never used on the host).

## Phase 2 progress (2026-12-28, local + live Virtax verified)

Baseline preserved on local git tag `v1-f34-baseline` (`88f1953`). Phase 2 guest image pushed
separately as `10.45.225.97:5000/fission-guest:f43-phase2`
(`sha256:16d92c3afd95c5803077aa619e517c846e482a8cf3ebe62506264be10c9ee8a1`); v1 `f17` image
and `/home/boxd/fission` were untouched. Boxd usage before final hibernate: **`$0.305517`** of
`$30.00` credit (`fission-host` suspended/hibernated after clean teardown).

| Tasks | Status | Evidence |
|---|---|---|
| F37 (Source observer evidence) | Done | `server/operations/decide.mjs`, `server/coordinator.mjs`, `server/evidence/report.mjs`, `server/evidence/report.test.mjs`, `server/api/server.test.mjs` |
| F38–F42 (Multi-session contention stack) | Done | `server/domain/topology.mjs`, `multi_relay.py`, `contention_guest.py`, `lock_graph.py`, `test_contention.py` |
| F43 (Three-VM contention restoration) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F43-live-virtax-contention.json` (12 simultaneous VMs, pause 7.29 s, source stayed blocked at 1000 with edgeCount=1, inventory `match: true`) + local PG `docs/evidence/F43-F44-local-pg-contention.json` |
| F44 (Divergent lock resolution) | Done (**Live Virtax 0.1.21** + local PG) | Live Virtax branches: `a-commit-b-commit` = **600**, `a-rollback-b-commit` = **700**, `cancel-b-a-commit` = **900** (all edgeCount=0) |
| F45 (Recursive branch checkpoints) | Done (**Live Virtax 0.1.21** + SQLite) | `docs/evidence/F45-live-virtax-recursive.json` (depth 2: `source -> cp-1(ep1) -> universe-A -> cp-2(ep2) -> A1(600) / A2(900)`, both ancestors stayed blocked at 1000, inventory `match: true`) |
| F46 (Lineage-aware GC) | Done | `server/phase2/tree.mjs`, `server/phase2/cli.mjs`, `server/phase2/phase2.test.mjs` |
| F47–F48 (Invariants & failure explorer) | Done | `server/phase2/invariants.mjs`, `server/phase2/explore.mjs`, `scenarios/payment-failures.yaml`, `explore_pg.py`, `docs/evidence/F48-local-pg-exploration.json`, `docs/evidence/F48-simulated-exploration.json` |
| F49 (Resource benchmarks) | Done (**Live Virtax 0.1.21** + local) | `docs/evidence/F49-live-virtax-cow.json`: +3-VM branch deltas = **+192 MiB** pool (64 MiB/disk) and **~104–122 MiB** Linux `MemAvailable` (~35–41 MiB/VM vs 512 MiB logical); note `virtaxMemUsed` reported static 3.27 GiB |
| F50–F52 (Framed in-flight relay, Research) | Done | `framed_relay.py`, `test_framed_relay.py` |
| F53 (Live in-flight framed stream) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F53-live-virtax-inflight.json` (`f53-phase3` digest `sha256:ba7b55784ab1e5f61fdeabcba4d452da7c5d088f8b49f115b4bf282af383a586`, 775 ms cut, `dupsSuppressed=1`, `staleRejected=1`, inventory `match: true`) |
| F54 (Live failure exploration) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F54-live-virtax-explore.json` (5 live branches; catches `response-loss-naive-retry` = 800 vs idempotent = 900; source stayed 1000; inventory `match: true`) |
| F55 (Live negative & tamper proofs) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F55-live-virtax-negative.json` (uncoordinated `exit=128`; tampered `app(448/762)` vs `db(762/447)` rejected fail-closed with 0 points created & source resumed at 1000; inventory `match: true`) |
| F56 (Live 18-VM CoW & dirty write) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F56-live-virtax-cow-scaling.json`, `docs/evidence/F56-cow-scaling.svg` (1→8 branches flat 1.50–1.83 s vs 26.37 s cold; +128 MiB/branch pool; ~70–87 MiB/branch Linux RAM; 64 MiB dirty write isolated; static `memoryUsed` telemetry finding; `poolUsed` back to 0). |
| F57 (Live 4-VM → 16-VM deadlock counterfactuals) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F57-live-virtax-deadlock.json` (4-VM parallel capture 1.91 s; real PG `40P01` deadlock; ordered `600/800`; cycle-breaker `600/1000`; source `1000/1000` edgeCount=1; inventory `match: true`) |
| F58 (Live real PG wire protocol over framed relay) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F58-live-virtax-pg-framed.json` (`f58-phase4` digest `sha256:87478e104e4c8c9623ae578cb98b25304f032a0f62675d20131893660fbf110c`, cut `5/5`, stale reject, dup suppress, commit `900`, rollback `1000`, source `1000`, inventory `match: true`) |
| F59 (Live parallel capture & concurrent fork storm) | Done (**Live Virtax 0.1.21**) | `docs/evidence/F59-live-virtax-parallel.json` (capture **4.53×** faster: 758 → 167 ms; 4-pair fork storm **2.44×** faster: 11.05 → 4.54 s; 8 unique disks, 4 unique networks; inventory `match: true`) |
| F60 (Evidence verifier & offline explorer) | Done | `scripts/verify_evidence.mjs` (`npm run verify:evidence`), `docs/evidence/explorer.html`, `docs/virtax-observations.md`. |
| F61 (Transparent PG v3 proxy for unmodified `psql`) | Done (**Live Virtax 0.1.21**, PR #4) | `docs/evidence/F61-live-virtax-psql.json` (`f61-proxy` digest `sha256:94b1e6d1290bdf12051f1f3a6ae0ae66c30c500cce211df41d5666dc357cc6a9`, `psqlPid=9`, `backendPid=40`, `txState='T'`, commit `900`, rollback `1000`, source `1000`, inventory `match: true`) |
| F62 (Executable `fission.yaml` runner) | Done (**Live Virtax 0.1.21**, PR #5) | `docs/evidence/F62-live-virtax-spec-run.json` (21 simultaneous VMs from `examples/fission.yaml`, 5 pass / 1 expected `800` violation caught, inventory `match: true`) |
| F63 (High-density 65-VM stress test) | Done (**Live Virtax 0.1.21**, PR #6) | `docs/evidence/F63-live-virtax-density.json`, `docs/evidence/F63-density-stress.svg` (64/64 restored PostgreSQL 15 VMs verified `balance=1000`, `p50=4.09s`, `p95=5.53s`, `p99=5.99s`, Wave-7 inflection at 25→29 VMs, teardown `9.46s`, `poolUsed=0`). Final boxd spend before hibernate: **`$0.362785`** (`fission-host` suspended). |

## Next recommended action (owner)

1. **F35** — wake `fission-host`, restart `node scripts/run_service.mjs` from
   `/home/boxd/fission` (store `live.db`, local registry and image are intact), record the
   ≤3-minute video using `docs/07-demo-script.md`, publish the repository and video, then
   delete boxd machine `fission-host` and verify final charges.
2. **F36** — submit through the official form before the deadline (target 2 Jan 2027, 20:00
   IST). Rotate the boxd API key that was shared in chat.
