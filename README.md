# FISSION

[![Raftiverse Verification](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml/badge.svg)](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml)
[![FISSION Verification](https://github.com/sameerbandaru/fission/actions/workflows/fission.yml/badge.svg)](https://github.com/sameerbandaru/fission/actions/workflows/fission.yml)

**Two layers, one repository.** The original entry, **FISSION**, branches live PostgreSQL transactions across cooperative Virtax microVMs (Phases 1–7, evidence and limits in `docs/`). The current headline layer, **Raftiverse**, applies the same zero-restart capture/fork machinery to consensus and replication systems without PostgreSQL. [JUDGE.md](JUDGE.md) is the two-minute path for both.

**Headline · Raftiverse (zero PostgreSQL, live on Virtax 0.1.21)** — Reusable zero-restart TCP-preserving multi-VM consensus & replication fault-space explorer ([mesh/vxlan.mjs](raftiverse/mesh/vxlan.mjs), [engines/index.mjs](raftiverse/engines/index.mjs), [runner.mjs](raftiverse/runner.mjs), [cli.mjs](raftiverse/cli.mjs), [config.mjs](raftiverse/config.mjs), [linearizability.py](raftiverse/linearizability.py), [YAML specs](raftiverse/specs/)) running **three unmodified production engines — Kubernetes `etcd` v3.5.17, Redis 7, and NATS JetStream v2.10.22** — over pure Linux kernel **`VXLAN` + `tc netem` + `iptables`**, plus a static Go Raft KV cluster (`fsync` WAL + CRC32 fault switch). Start with [live interactive explorer (GitHub Pages)](https://sameerbandaru.github.io/fission/) · [raftiverse/README.md](raftiverse/README.md) · [offline 8-tab explorer](raftiverse/explorer-live.html) · [Virtax native API audit](docs/virtax-native-audit.md) · [Virtax telemetry finding](docs/virtax-telemetry-finding.md) · [CI](.github/workflows/raftiverse.yml):
- **11-primitive native Virtax showcase (`docs.virtax.dev`)** — Hypervisor-atomic **`machine.pause()`** (`13.06 ms` across 3 VMs, cut `183.88 ms`, `sameTcp=true`), **3-VM `hibernate` (`434.03 ms`) → `wake` (`217.12 ms`, `samePids=true` + `sameTcp=true`)**, **`machine.tunnel()`** (`egress:false` `etcd:2379`, 0 public ports/exec), **`machine.fs`**, hot-plug **`addBlock` + `disk.copy`**, zero-restart **`addMemory(+128 MiB)`**, **`setEgress`**, **`keep/join`**, **`events.watch()`** (`79` events), **`labels`**, and **`point.pin()`** ([evidence-virtax-native-live.json](raftiverse/evidence-virtax-native-live.json), [virtax-native-audit.md](docs/virtax-native-audit.md)).
- **21-world interactive `2³ − 1` power-cut matrix** — All 7 non-empty node subsets power-cut live across `etcd`, `Redis 7`, and `NATS JetStream` (`etcdQuorumOk=true`, `redisDataOk=true`, `natsQuorumOk=true`, `poolUsed=0`) ([evidence-powercut-matrix-live.json](raftiverse/evidence-powercut-matrix-live.json)).
- **Live closed-loop `Find → Shrink → Fix` minimizer** — Delta-debugged live on Virtax (no mocks): `etcd` term churn **`4 → 1` step** → `--pre-vote=true` **`+0` GREEN**; `Redis 7` silent ACK loss **`4 → 1` step** (`failover_and_rejoin` live async race) → `min-replicas-to-write 1` **`NOREPLICAS` GREEN** ([evidence-find-shrink-fix-live.json](raftiverse/evidence-find-shrink-fix-live.json)).
- **Executable YAML depth-2 runner & asymmetric partitions** — `cli.mjs run --spec` executes `specs/etcd-vxlan.yaml` (**5 branches, depth 2**, `allZeroRestart=true`) and `specs/redis-failover.yaml` (**6 branches, depth 2**, `allZeroRestart=true`) live on Virtax ([evidence-runner-etcd-live.json](raftiverse/evidence-runner-etcd-live.json), [evidence-runner-redis-live.json](raftiverse/evidence-runner-redis-live.json)).
- **Production config showdown + linearizability checker** — `etcd` `--pre-vote=false` term exploded **`2 → 12` (`+10`)** vs `--pre-vote=true` **`2 → 2` (`+0`)**; [linearizability.py](raftiverse/linearizability.py) proved `--consistency=s` **non-linearizable (`False`)** and `--consistency=l` **linearizable (`True`)**; Redis 3-way proved async silent loss vs `WAIT 1 800` (`0`) vs **`min-replicas-to-write 1`** rejecting **before ACK** (`NOREPLICAS`) ([evidence-showdown-live.json](raftiverse/evidence-showdown-live.json)).
- **AOF post-ACK power-cut durability matrix + kernel `tc netem` chaos** — `machine.stop(force=true)` across `3 × 40` ACKed keys/policy: **`always`: `0%` loss**, **`everysec`: `66.67%` loss**, **`no`: `100%` loss**; `etcd` survived kernel **`reorder 20%`**, **`duplicate 10%`**, and **`corrupt 2%`** ([evidence-durability-live.json](raftiverse/evidence-durability-live.json)).
- **3rd unmodified engine — NATS JetStream v2.10.22 (`R3` vs `R1`)** — **`samePids=true` · `sameTcpSockets=true`** (`8/8` route TCP sockets), **`20/20` forks @ `609.51 ms` median**, **R3 quorum survived leader power-cut** vs **R1 lost availability** ([evidence-nats-vxlan-live.json](raftiverse/evidence-nats-vxlan-live.json)).
- **Zero-restart `etcd` v3.5.17 (`VXLAN` TCP preservation)** — **`samePids=true` · `sameMembers=true` · `sameTcpSockets=true`** (all **11/11** open kernel TCP sockets preserved), parallel 3-VM wire-freeze capture **`340.75 ms`**, **4 clusters (15 VMs) forked in `1.23 s`**, **`20/20` consecutive zero-restart forks at `372.25 ms` median (`p95=396.12 ms`)**, live pre-fork `etcdctl watch` continuity, `--consistency=s` stale-read anomaly caught vs `--consistency=l` reject, `tc netem` (`delay 40ms 10ms loss 5%`), and real `machine.stop(force=true)` leader power-cut ([evidence-etcd-vxlan-live.json](raftiverse/evidence-etcd-vxlan-live.json)).
- **Zero-restart Redis 7 (`mesh/vxlan.mjs`, TCP + `SUBSCRIBE`)** — **`samePids=true` · `sameTcpSockets=true`** (all **3/3** sockets preserved), capture **`177.55 ms`**, **5 universes (18 VMs) forked in `1.37 s`**, **`20/20` consecutive zero-restart forks at `581.01 ms` median (`p95=661.53 ms`, `18.45×` vs cold `10.72 s`)**; caught real **async-replication ACKed write loss** on failover (`OK` → silently truncated to `"new-primary-wins"`), proved counterfactual **same-connection `SET + WAIT 1 800`** returns **`0`** (plus the separate-connection `WAIT` footgun returning **`2`**), primary power-cut (`160.54 ms`), and `tc netem` convergence (`137.98 ms`) ([evidence-redis-vxlan-live.json](raftiverse/evidence-redis-vxlan-live.json)).
- **`20/20` consecutive 4-VM Go Raft forks** — median **`1.93 s`**, `p95=2.00 s`, `p99=2.01 s`, **`8.43×` faster than cold boot (`16.29 s`)** ([evidence-mega-live.json](raftiverse/evidence-mega-live.json)).
- **`60` simultaneous live microVMs (`15 × 4-VM` clusters)** — **`1,632.5 MiB`** real Linux RAM vs `15,360 MiB` logical (**`9.41×` CoW RAM sharing**), teardown **`4.35 s`** to `poolUsed=0` ([scaling.svg](raftiverse/charts/scaling.svg)).
- **5 formal invariants caught live & across 12,500 explorer schedules** — `election_safety` (live `no-persist-vote` split-brain), `linearizability`, `at_most_once`, `committed_durability` & `state_machine_safety` (Raft §5.4.2 Figure 8 across real power-cuts + depth-2 recovery, **0 unintended `cut_receipt` errors**); `safe` passed **`2,500/2,500`** local schedules and **`6/6`** live storm branches ([evidence-live-virtax.json](raftiverse/evidence-live-virtax.json), [evidence-explore-12500.json](raftiverse/evidence-explore-12500.json), [minimized-counterexamples.json](raftiverse/minimized-counterexamples.json)).

**Earlier phases (retained intact, verified `236/236`)** — **Phase 7 · Framed contention — live** — [F92](docs/evidence/F92-live-virtax-framed.json) passed one authorized 12-VM Virtax run: a genuine PostgreSQL `ReadyForQuery(T)` frame was held on `db → app-a` while app-b waited on a row lock, then three isolated children released it once each and resolved to 600 / 700 / 900 while the source stayed at 1,000 with its wait edge intact. Start with [JUDGE.md](JUDGE.md). Earlier phases remain: [Phase 5 payment discovery](docs/09-phase5.md), [Phase 6 contention](docs/10-contention.md), [Phase 7 framed contention](docs/11-framed-contention.md).

**Counterfactual branching for live multi-VM systems on Virtax.** FISSION cuts a consistent point across cooperating microVMs while a PostgreSQL transaction is open, forks isolated child universes in **~1.5–1.8 s** (**~35–43 MiB real Linux RAM** and **64 MiB CoW disk** per VM), executes divergent endings or failure injections, and leaves every ancestor untouched.

**Integrated scope today** — The two-VM pair has live CLI and console evidence. The [row-lock workload](docs/10-contention.md) also uses the shared coordinator. Run `npm run test:contention` for real local PostgreSQL with simulated VM resources and child identities. [F43–F44](docs/evidence/F43-live-virtax-contention.json) demonstrated contention separately on Virtax. [F85](docs/evidence/F85-live-virtax-coordinator.json) demonstrated the integrated path once on 12 live VMs. The CLI and console resolved three children to 600, 700 and 900 while the source remained blocked at 1,000. Framed streams ([F53](docs/evidence/F53-live-virtax-inflight.json), [F58](docs/evidence/F58-live-virtax-pg-framed.json), [F61](docs/evidence/F61-live-virtax-psql.json)) and recursive checkpoints have separate live experiments. Phase 7 adds an opt-in `transport=framed` contention mode that holds one genuine PostgreSQL response frame; F86–F91 passed locally (`npm run test:framed`) and [F92](docs/evidence/F92-live-virtax-framed.json) passed one authorized live 12-VM run on 2026-12-30 (held frame, 4 releases, 600/700/900, source 1,000, isolation, clean inventory). Repetition is not claimed.

Verified live on **Virtax 0.1.21** across **v1 → Phase 7**:
- **Core v1 (8 VMs):** cooperative 2-VM barrier, CLI + web console, 18-point capture recovery, restart reconciliation, foreign-resource cleanup, 6 consecutive live trials.
- **Active contention & deadlocks (12 → 16 VMs):** preserved `pg_blocking_pids` lock graphs (`600` / `700` / `900`), depth-2 recursive contention branching (`cp-1 → universe-A → cp-2 → A1/A2`), and 4-VM multi-row counterfactuals (`40P01` deadlock vs `600/800` vs `600/1000`).
- **In-flight framed PostgreSQL & failure lab:** real `psycopg` wire protocol over CRC32-checksummed, ACK-tracked frames with stale-epoch rejection and duplicate suppression; 5-branch failure explorer catching a naive lost-ACK double-debit (`800`) vs idempotent recovery (`900`); live uncoordinated failure + tampered-receipt rejection.
- **Framed contention (Phase 7 · F92, 12 VMs):** one genuine held `ReadyForQuery(T)` frame on `db → app-a` while app-b waited; source + three children released exactly once; observers **600 / 700 / 900**; source **1,000** with edge intact; isolation controls passed; clean inventory.
- **Virtax internals & performance (18 VMs):** flat **1.50–1.83 s** restore latency (vs **26.37 s** cold), **4.53×** faster parallel capture (`167 ms`), **2.44×** faster 4-pair fork storm, dirty 73 MiB write isolation, and documented `cluster.totals.memoryUsed` telemetry finding.

**Start here:** [JUDGE.md — 2-minute path](JUDGE.md) · [F92 live framed-contention evidence](docs/evidence/F92-live-virtax-framed.json) · [Interactive offline explorer](docs/evidence/explorer.html) · [Virtax 0.1.21 observations](docs/virtax-observations.md) · [Post-hackathon roadmap](docs/PRODUCT-ROADMAP.md) · [Draft `fission.yaml`](examples/fission.yaml) · `npm run verify:evidence` (**236/236 checks**)

## Status

Live results were achieved on **Virtax 0.1.21 (2026-12-26 through 2026-12-30)** on one boxd cloud host. Local PostgreSQL probes, Docker guest-image checks and SDK-simulated tests are kept separate from live evidence.

| Source | What it proves | Where |
|---|---|---|
| **Live Virtax (Phase 7 · F92)** | **Framed contention:** one genuine held `ReadyForQuery(T)` frame on `db → app-a` (seq 40, length 6, digest `312937e6…`) matched the sender-retained copy; 12 running VMs, 4 networks, 3 ready points; source and 3 children released once; observers **600 / 700 / 900**, source **1,000** with edge intact; 8 isolation probes (own answered, cross rejected); public ports/hosts 0; baseline cleanup. | [`F92-live-virtax-framed.json`](docs/evidence/F92-live-virtax-framed.json), [`F92-live-virtax-framed-failure.json`](docs/evidence/F92-live-virtax-framed-failure.json) |
| **Live Virtax** | Four-VM probe: forked app + PostgreSQL resumed the same open transaction and committed independently while the source stayed open. Full three-branch run gave 900 / 1000 / 700. | [`docs/evidence/F10-live-probe-2026-12-26.json`](docs/evidence/F10-live-probe-2026-12-26.json), [`F10-live-three-branch-2026-12-26.log`](docs/evidence/F10-live-three-branch-2026-12-26.log) |
| **Live Virtax** | Acceptance through both clients: debit 100 via CLI and debit 125 via the web console (Playwright), 8 guests per trial, all proofs matched before decisions, no public ports, networks or hosts left. | [`F29-live-cli-debit100-report.json`](docs/evidence/F29-live-cli-debit100-report.json), [`F29-live-web-debit125-report.json`](docs/evidence/F29-live-web-debit125-report.json), [`F29-after-100-inventory-check.json`](docs/evidence/F29-after-100-inventory-check.json), [`F29-after-125-inventory-check.json`](docs/evidence/F29-after-125-inventory-check.json) |
| **Live Virtax** | Failure drills: partial capture after the DB point aborted with the orphan removed; coordinator killed mid-capture reconciled; duplicate decision after restart rejected with no second intent; foreign network survived cleanup and appeared in the inventory diff. | [`F30-drill-partial-capture-report.json`](docs/evidence/F30-drill-partial-capture-report.json), [`F30-drill-restart-reconcile-report.json`](docs/evidence/F30-drill-restart-reconcile-report.json), [`F30-drill-duplicate-decision-report.json`](docs/evidence/F30-drill-duplicate-decision-report.json), [`F30-drill-foreign-inventory-diff.json`](docs/evidence/F30-drill-foreign-inventory-diff.json), [`F30-drill-foreign-cleaned-inventory.json`](docs/evidence/F30-drill-foreign-cleaned-inventory.json) |
| **Live Virtax** | Repeatability: 6 consecutive live successes (3 × debit 100, 3 × debit 125) on the same host and image, with pause, cold-query, restored-query and branch timings and clean inventory. | [`F31-summary.json`](docs/evidence/F31-summary.json), [`F31-trial-payments-debit100-report.json`](docs/evidence/F31-trial-payments-debit100-report.json), [`F31-trial-payments125-debit125-report.json`](docs/evidence/F31-trial-payments125-debit125-report.json) |
| **Live Virtax (Phase 2 · F43–F44)** | **Active PostgreSQL lock contention:** 3-VM source (`app-a` holds row lock on debit 100, `app-b` blocked on debit 300) captured mid-wait and forked into 3 simultaneous 3-VM child universes (**12 VMs live**). All PIDs, XIDs, temp UUIDs and lock graphs matched; divergent endings gave **`600`** (A+B commit), **`700`** (A rollback, B commit) and **`900`** (cancel B, A commit); source remained blocked at `1,000` with `edgeCount=1`. | [`F43-live-virtax-contention.json`](docs/evidence/F43-live-virtax-contention.json), [`F43-F44-local-pg-contention.json`](docs/evidence/F43-F44-local-pg-contention.json), [`live_contention_f43.mjs`](scripts/live_contention_f43.mjs) |
| **Live Virtax (Phase 2 · F45)** | **Recursive depth-2 contention branching:** `source (ep1) → universe-A (still blocked!) → cp-2 (ep2) → universe-A1 (600) / universe-A2 (900)`. Both depth-0 and depth-1 ancestors remained blocked at `1,000` with `edgeCount=1`; inventory returned to exact baseline. | [`F45-live-virtax-recursive.json`](docs/evidence/F45-live-virtax-recursive.json), [`live_recursive_f45.mjs`](scripts/live_recursive_f45.mjs) |
| **Live Virtax (Phase 2 · F49)** | **Copy-on-write deltas (3 → 12 VMs):** each added 3-VM branch (1,536 MiB logical RAM) used **+192 MiB** Virtax `poolUsed` (64 MiB/disk) and **~104–122 MiB** real Linux `MemAvailable` (~35–41 MiB/VM); `virtaxMemUsed` reported a static 3.27 GiB. | [`F49-live-virtax-cow.json`](docs/evidence/F49-live-virtax-cow.json), [`F49-local-benchmark.json`](docs/evidence/F49-local-benchmark.json) |
| **Live Virtax (Phase 3 · F53)** | **In-flight framed stream checkpointing:** 2 Virtax VMs captured mid-stream (`775 ms`) with `msg-3` ACK dropped and `msg-4,5` buffered/in-flight. Two restored branches rejected stale `epoch=1`, suppressed duplicate `msg-3` (`duplicatesSuppressed=1`), and delivered exact ordered **`msg-1..msg-7`** and divergent **`msg-1..msg-5,branch2-6,branch2-7`**; source kept cut state untouched. | [`F53-live-virtax-inflight.json`](docs/evidence/F53-live-virtax-inflight.json), [`live_framed_f53.mjs`](scripts/live_framed_f53.mjs) |
| **Live Virtax (Phase 3 · F54)** | **Automated failure exploration (5 child branches):** forked from one live open payment tx (`debit 100`). Passed `normal-commit` (`900`), `client-disconnect` (`1000`), `database-session-loss` (`1000`), and `response-loss-idempotent-recovery` (`900`); **caught `response-loss-naive-retry` double-debiting to `800`** (`debit_applied_at_most_once`); source stayed `1000`. | [`F54-live-virtax-explore.json`](docs/evidence/F54-live-virtax-explore.json), [`live_explore_f54.mjs`](scripts/live_explore_f54.mjs) |
| **Live Virtax (Phase 3 · F55)** | **Negative & tamper proofs:** uncoordinated capture without barrier failed (`inspectFailed=true`, `commitFailed=true`, `exit=128`); live tampered receipt `app(448/762)` vs `db(762/447)` failed closed with `0` points created and source resumed intact (`1000`). | [`F55-live-virtax-negative.json`](docs/evidence/F55-live-virtax-negative.json), [`live_negative_f55.mjs`](scripts/live_negative_f55.mjs) |
| **Live Virtax (Phase 3 · F56)** | **CoW scaling & dirty-memory divergence (18 simultaneous VMs):** flat **1.50–1.83 s** restore latency (vs **26.37 s** cold), exact **+128 MiB/branch** Virtax `poolUsed`, **~70–87 MiB/branch** real Linux `MemAvailable`, 64 MiB dirty PG write isolated to `br-1` (`br-2` clean at `1000`), `poolUsed` back to `0`. Documents static `cluster.totals.memoryUsed` telemetry finding. | [`F56-live-virtax-cow-scaling.json`](docs/evidence/F56-live-virtax-cow-scaling.json), [`F56-cow-scaling.svg`](docs/evidence/F56-cow-scaling.svg), [`live_cow_f56.mjs`](scripts/live_cow_f56.mjs) |
| **Live Virtax (Phase 4 · F57)** | **4-VM → 16-VM deadlock & lock-cycle branching:** captured 4 VMs in parallel (**`1,905 ms`**) mid-contention across two rows. Branch 1 hit real PostgreSQL **`40P01` deadlock**; Branch 2 (`ordered-commit`) settled **`row1=600, row2=800`**; Branch 3 (`cycle-breaker`) settled **`row1=600, row2=1000`**; source stayed **`1000/1000`** (`edgeCount=1`). | [`F57-live-virtax-deadlock.json`](docs/evidence/F57-live-virtax-deadlock.json), [`live_deadlock_f57.mjs`](scripts/live_deadlock_f57.mjs) |
| **Live Virtax (Phase 4 · F58)** | **Real PostgreSQL wire protocol over framed CRC32 relay:** live `psycopg` traffic proxied through `FramedChannelEndpoint` (exact reciprocal offsets **`5/5`**), epoch `1→2`, stale rejected, duplicate suppressed, restored commit (**`900`**) vs rollback (**`1000`**), source intact (**`1000`**). | [`F58-live-virtax-pg-framed.json`](docs/evidence/F58-live-virtax-pg-framed.json), [`pg_framed_guest.py`](pg_framed_guest.py), [`live_pg_framed_f58.mjs`](scripts/live_pg_framed_f58.mjs) |
| **Live Virtax (Phase 4 · F59)** | **Parallel capture & concurrent fork storm:** capture dropped **`758 ms → 167 ms` (`4.53×` speedup)**; 4-pair concurrent `Promise.all` restore storm dropped **`11.05 s → 4.54 s` (`2.44×` speedup)** with 8 unique disks, 4 unique networks and zero races. | [`F59-live-virtax-parallel.json`](docs/evidence/F59-live-virtax-parallel.json), [`live_parallel_f59.mjs`](scripts/live_parallel_f59.mjs) |
| **Live Virtax (Phase 5 · F61)** | **Transparent PostgreSQL v3 wire-protocol proxy (zero app changes):** forked an **unmodified `psql` binary** (`psqlPid=9`, `backendPid=40`, `txState='T'`) across CRC32 framed channel into commit (**`900`**) and rollback (**`1000`**), stale `epoch=1` rejected, duplicate suppressed, source stayed open (**`1000`**). | [`F61-live-virtax-psql.json`](docs/evidence/F61-live-virtax-psql.json), [`pg_v3_protocol.py`](pg_v3_protocol.py), [`pg_v3_proxy.py`](pg_v3_proxy.py), [`live_pg_v3_f61.mjs`](scripts/live_pg_v3_f61.mjs) |
| **Live Virtax (Phase 5 · F62)** | **Executable `examples/fission.yaml` runner (21 simultaneous VMs):** booted `db`+`api`+`worker` straight from YAML, captured in parallel, forked all 6 scenarios via `Promise.all`; caught `lost-commit-ack-naive` (**`800`**, `debit_applied_at_most_once`), passed the other 5 (`900`/`1000`/`1000`/`900`/`600`). | [`F62-live-virtax-spec-run.json`](docs/evidence/F62-live-virtax-spec-run.json), [`server/runner/cli.mjs`](server/runner/cli.mjs), [`live_spec_f62.mjs`](scripts/live_spec_f62.mjs) |
| **Live Virtax (Phase 5 · F63)** | **High-density stress test (65 live forked PostgreSQL 15 microVMs):** 64/64 restored & verified `balance=1000` (`n=64`: `p50=4.09 s`, `p95=5.53 s`, `p99=5.99 s`), **3.90 GiB real RAM vs 16.25 GiB logical (`4.2×` shared)**, linear **`+64 MiB/disk`**, Wave-7 inflection at `25→29` VMs, full teardown in **`9.46 s`** (`poolUsed=0`). | [`F63-live-virtax-density.json`](docs/evidence/F63-live-virtax-density.json), [`F63-density-stress.svg`](docs/evidence/F63-density-stress.svg), [`live_density_f63.mjs`](scripts/live_density_f63.mjs) |
| **Evidence verifier & offline explorer (F60)** | One-command check (`npm run verify:evidence`) validates all evidence JSONs (schema, balances, cleanup, zero secrets); offline interactive explorer bundles all live proofs + SVG charts. | [`explorer.html`](docs/evidence/explorer.html), [`verify_evidence.mjs`](scripts/verify_evidence.mjs), [`virtax-observations.md`](docs/virtax-observations.md) |
| **Phase 2 (Local / Research · F46–F52)** | Recursive SQLite execution tree & refcounted GC (`server/phase2/tree.mjs`), invariant & failure scenario explorer catching naive lost-ACK double-debit (`800`) vs idempotent recovery (`900`), and framed in-flight relay protocol (`framed_relay.py`). | [`F48-local-pg-exploration.json`](docs/evidence/F48-local-pg-exploration.json), [`F48-simulated-exploration.json`](docs/evidence/F48-simulated-exploration.json), `python -m unittest test_framed_relay` |
| **Local PostgreSQL** | Transport continuity across three separate transactions on one real PostgreSQL session, with link replacement. | `python probe.py`, `python smoke.py` |
| **Local Docker** | Guest image packaging: both roles start, replace the relay link mid-transaction, commit and check the observer without VM snapshots. | `python scripts/check_image.py <tag>` |
| **Simulated (SDK test server)** | Control-plane contracts, store, operations, API, CLI and report logic with synthetic guest replies. Cannot demonstrate transaction continuity. | `npm test` |

Setup details, host identity, cost ledger and remaining risks are in [docs/handoff.md](docs/handoff.md). Sanitized reports in `docs/evidence/` contain resource IDs, redacted proofs and timings only — no API keys, session secrets, relay tickets or registry credentials.

## What is new

The upstream [Virtax fork example](https://github.com/boxd-sh/virtax/blob/main/sdk/typescript/examples/fork.ts) captures **one** source machine and reconstructs its devices. FISSION coordinates **two** independently captured machines that share a live TCP session, then proves both ends agree on the last delivered bytes before cutting. The additions beyond that single-VM baseline:

- **Cooperative two-guest barrier relay** with role-aware reciprocal drain receipts. The app talks to a guest-local relay over loopback; a second relay holds a loopback connection to PostgreSQL. Only the TCP link between relays crosses the VM boundary.
- **Explicit capture epoch vs link generation.** The coordinator allocates a durable capture epoch; each relay attach increments a separate link generation. Epochs are monotonic and consumed even on disarm; generation is checked on every attach and seal.
- **Fail-closed admission and barrier traffic rejection.** An unarmed EOF, any local or link traffic after arm, a wrong peer/role/generation/epoch, pending local bytes, a partial seal or a seal timeout moves the relay to a terminal `failed` state.
- **Durable SQLite journal** with a single-writer lock, schema migrations, unique request IDs, optimistic revision checks and a transactional outbox. State mutations and events commit together.
- **Capture recovery scope** entered before the first arm. Eighteen fault-injection points cover before/after each arm, seal, receipt, point, ready wait, resume and publish. On failure the coordinator verifies the source resumed before removing an owned orphan point; if evidence is inconclusive it blocks and preserves the source.
- **Restore isolation checks.** Each child gets a fresh private network with egress disabled on every NIC, independent writable boot copies (never the source disk or point boot disk), a fresh one-use relay ticket, and a proof match against the source checkpoint before decisions are allowed. A mismatch quarantines that child while verified siblings remain usable.
- **Two-phase decision intent/receipt.** The intent and expected observer balance are persisted before guest dispatch. A lost reply is reconciled from the guest receipt, transaction status and observer; an ambiguous outcome stays `unknown`/blocked, no second SQL dispatch is issued, and competing decisions are rejected.
- **Restart reconciliation.** On restart the coordinator takes the writer lock, inspects outstanding operations and guest phases, resumes interrupted capture recovery, removes owned orphans, recovers provable decisions from observers, or blocks with specific unresolved IDs.
- **Reverse-dependency teardown** (child VMs → disks → networks → points → source on whole-run destroy) with foreign-resource preservation and inventory verification.
- **Multi-participant contention workload:** three VMs (`db`, `app-a`, `app-b`) with two registered sessions, exact lock-graph/wait-edge admission, ordered multi-session endings, branch-wide ambiguity blocking and restart reconciliation.
- **Framed contention transport:** opt-in `transport=framed` holds one genuine PostgreSQL `ReadyForQuery(T)` frame before local delivery, with exact `K ≤ D ≤ S` receipt rules, one retained sender frame, staged receiver copy, duplicate suppression, resume-before-DATA and exactly-once release per universe.
- **Framed restore and recovery:** staged-witness verification, release-ACK quarantine, source-first verification, failed-resume blocking and reverse-dependency cleanup.
- **Shared clients and evidence:** CLI/API/console/report support `--transport relay|framed`, an authorized live runner with dry-run and cleanup guards, and a 236-check evidence verifier including negative fixtures.
- **Redacted report** with monotonic timing samples, evidence-source tagging, VM lineage, receipts, proofs, outcomes, failures, unknowns and inventory diff.
- **Three clients on one coordinator:** CLI, loopback HTTP API with authenticated mutations and resumable SSE, and a same-origin web console that shares the same run, revision and event history.

## Architecture

```mermaid
flowchart LR
  U[Operator] --> W[Same-origin web console]
  U --> C[CLI]
  W --> K[Single coordinator]
  C --> K
  K --> J[(SQLite journal)]
  K --> V[Virtax API]
  subgraph H[One boxd worker]
    subgraph S[Source network, egress off]
      A[App + relay] <-->|replaceable TCP| B[Relay + PostgreSQL]
    end
    subgraph N[New network per branch, egress off]
      X[Restored app + relay] <-->|fresh TCP| Y[Restored relay + PostgreSQL]
    end
  end
  V -->|exec, capture, point| A
  V -->|exec, capture, point| B
  A -. point + boot copy .-> X
  B -. point + boot copy .-> Y
```

| Component | Files | Responsibility |
|---|---|---|
| `server/domain` | `contracts.mjs`, `coordinator.mjs` | Pure validation, proof comparison, receipt reciprocity, expected outcomes, barrier recovery planning |
| `server/virtax` | `adapter.mjs` | Virtax SDK wrapper: create/wait/read back machines, networks, points, disks, exec, inventory, remove; injectable client and deadlines |
| `server/store` | `store.mjs` | SQLite migrations, writer lock, run revisions, unique commands, resources, checkpoints, branches, events, outbox |
| `server/operations` | `capture.mjs`, `restore.mjs`, `decide.mjs`, `reconcile.mjs`, `destroy.mjs` | Provision, capture, restore, decide, reconcile, destroy — each with fault injection and recovery handling |
| `server/evidence` | `report.mjs` | Redacted report, monotonic timing recorder, inventory diff, evidence-source tagging |
| `server/api` | `server.mjs` | Loopback HTTP API, session-secret auth, SSE event stream, same-origin console serving |
| `server/cli` | `cli.mjs` | `init`, `inspect`, `capture`, `fork`, `decide`, `verify`, `reconcile`, `report`, `destroy`; JSON output and exit codes |
| `server/console` | `index.html`, `app.js`, `style.css` | Same-origin operator console; never fabricates unknown values |
| Guest | `guest.py`, `relay.py`, `start.sh`, `Dockerfile` | Both guest roles: PostgreSQL start, transaction, relay phases, proof, one decision |
| Scripts | `scripts/run_service.mjs`, `scripts/inventory.mjs`, `scripts/preflight.py`, `scripts/check_image.py`, `scripts/check_plan.py`, `scripts/console_test_server.mjs`, `scripts/test_*.py` | Service entry point, inventory snapshot/diff/check, preflight, image check, browser and concurrency tests |

**Capture and decide flow (summary):**

1. `init` creates a private network and two guests (db then app), starts the transaction and records the source proof.
2. `capture` arms both relays at one epoch, seals them, drains both directions, requires reciprocal byte counts and a quiet channel, then captures DB then app. It reconnects the source with a fresh ticket, verifies the resumed proof, and only then publishes a ready checkpoint (and removes an orphan point on abort).
3. `fork` creates a private network and independent boot copies per child, verifies NIC policy, role and full proof, and quarantines any mismatch.
4. `decide` persists intent, dispatches once, reads the guest receipt and observer, and rechecks the source and all siblings.
5. `verify`, `report`, `reconcile` and `destroy` inspect, export, recover and remove.

Deeper design: [docs/01-system-design.md](docs/01-system-design.md) · [docs/02-architecture.md](docs/02-architecture.md) (with implementation map) · [docs/04-application-flow.md](docs/04-application-flow.md) · [docs/03-wireframes.html](docs/03-wireframes.html) · [docs/05-prd.md](docs/05-prd.md).

## Pinned setup

Versions tested on 2026-12-26:

| Component | Version / requirement |
|---|---|
| Node.js | 22+ (tested 24.15 and 24.24) |
| Python | 3.11+ (tested 3.14 local, 3.12 on the host) |
| PostgreSQL | 15+ with `initdb` and `pg_ctl` on `PATH` (tested 18.3 local); guest image uses PostgreSQL 15 |
| Virtax | 0.1.21 (`virtax-install` 0.1.21; `virtax` npm SDK pinned to 0.1.21) |
| Host | boxd cloud, 16 vCPU / 32 GiB, Ubuntu 24.04.5, kernel `6.18.0-boxd6` (requires >= 6.17) |
| Kernel module | `linux-headers-<kernel>` + DKMS 3.0.11 builds `virtax-host-dkms` 0.1.21 |
| Docker | Linux engine for building and checking the guest image |
| Browser tests | Python Playwright + Chromium |

Run Python probes as a regular user. They create and remove a temporary PostgreSQL cluster with a random password on loopback. The guest smoke test needs local TCP port 7811.

## Run locally

```sh
npm ci
npm test
python -m pip install -r requirements.txt
python scripts/preflight.py
python -m unittest scripts.test_preflight
python -m unittest test_relay
python probe.py
python smoke.py
npm run test:contention
npm run test:framed
python -m unittest test_framed_witness test_framed_guest -v
docker build -t fission-local:f03-virtax . && python scripts/check_image.py fission-local:f03-virtax
python -m unittest scripts.test_console -v
python -m unittest scripts.test_concurrent -v
```

| Command | What it checks |
|---|---|
| `npm test` | Node unit and contract suites: domain, store, adapter, capture, restore, decide, reconcile, report, API, CLI, inventory, coordinator and the legacy `demo.mjs` contracts, against synthetic replies |
| `npm run test:framed` | Real local PostgreSQL framed contention: 3 clean coordinator runs (600/700/900), capture-fault and quarantine attempts, empty cleanup; simulated VM resources. Does not modify tracked files; add `--record` (or `npm run test:framed:record`) to rewrite the F91 evidence |
| `python -m unittest test_framed_witness test_framed_guest -v` | Real PostgreSQL held-frame witness (release once, negative delivered frame) and framed transport/guest tests |
| `python -m unittest test_relay` | 24 relay tests: phases, roles, peer/generation/epoch checks, reciprocal counters across generations, partial seal, unarmed EOF, barrier traffic, disarm, timeout, `verify()` negatives |
| `python probe.py` | Three separate transactions on one real PostgreSQL session, replacing the middle connection during each |
| `python smoke.py` | Both guest roles in one process, verifying continuity across a link replacement for debits 100 and 125 |
| `python scripts/preflight.py` | Node/Python/PostgreSQL/psycopg/port checks; `--live` adds env-var presence without printing values or contacting Virtax |
| `python scripts/check_image.py <tag>` | Starts one container per role on a temporary internal network with no published ports, replaces the link mid-transaction, commits and checks the observer |
| `python scripts/check_image.py <tag> --phase7` | Boots framed contention db/app-a/app-b containers on an internal network, connects both framed sessions, verifies debit proof and teardown |
| `python -m unittest scripts.test_console -v` | Headless Chromium console tests: preflight, capture, fork, decisions, unknowns, quarantine, disconnect, mobile, keyboard, same-origin and secret handling |
| `python -m unittest scripts.test_concurrent -v` | CLI + console concurrency: double-click/competing decisions dispatch once, SSE ordering, reconnect, stale revisions |

### Phase 2 local checks (active lock contention, recursive trees, explorer, benchmarks, framed relay)

```sh
python -m unittest test_contention.TestMultiRelayProtocol test_contention.TestLockGraphHelpers test_framed_relay -v
python contention_probe.py
python explore_pg.py
node server/phase2/cli.mjs explore payments --scenario scenarios/payment-failures.yaml
node server/phase2/cli.mjs benchmark --branches 1,2,4,8 --depth 3 --workload postgres
```

| Command | What it checks |
|---|---|
| `python contention_probe.py` | Real local PostgreSQL: two app sessions (`app-a` holds row lock on debit 100, `app-b` blocks on debit 300), replaces both relay links mid-wait, verifies lock graph preservation and resolves all three endings (`600`, `700`, `900`) |
| `python explore_pg.py` | Real local PostgreSQL failure exploration: `normal-commit`, `client-disconnect`, `database-session-loss`, `response-loss-naive-retry` (violates `debit_applied_at_most_once` at `800`), `response-loss-idempotent-recovery` (`900`) and `concurrent-debit` (`700`) |
| `python -m unittest test_framed_relay -v` | Research framed relay: CRC32 integrity, monotonic seq + cumulative ACKs, bounded retransmission buffer + backpressure, duplicate suppression, stale-epoch rejection and ordered replay across TCP cutover |
| `node server/phase2/cli.mjs ...` | Recursive SQLite execution tree (`tree`, `capture`, `fork`, `gc`), YAML/JSON failure explorer (`explore`) and resource benchmark sweep (`benchmark`) |

## Run live

Use a **disposable, authorized** Virtax installation and synthetic data only. Allow capacity for eight 1-vCPU, 512 MiB guests plus the host, boot disks and two points. Keep credentials outside the repository.

### 1. Install Virtax on one server

Install Virtax 0.1.21 with the one-server procedure ([docs](https://docs.virtax.dev/setup/install/one-server)): a single-node `cluster.toml`, and the host kernel module built through DKMS from `linux-headers-$(uname -r)` + DKMS 3.0.11. Confirm the API responds and the worker, storage and guest exec are healthy.

### 2. Build and publish the guest image

Build for the worker architecture and push to a registry the worker can pull. A local TLS registry on the host with a CA trusted system-wide works; save a Virtax registry credential for it:

```sh
docker build -t "$FISSION_IMAGE" .
docker push "$FISSION_IMAGE"
```

Save a Virtax registry credential for that registry with `vx registry-credential create` (see `vx registry-credential --help` for its options), then set `FISSION_REGISTRY_CREDENTIAL` to that credential's id or name so `image.oci` signs in.

### 3. Start the coordinator service

```sh
export VIRTAX_API=<virtax-api-host>
export VIRTAX_API_KEY=<operator-key>
export FISSION_IMAGE=<registry>/<repo>:<tag>
export FISSION_STORE=./fission.db
export FISSION_REGISTRY_CREDENTIAL=<credential-id-or-name>
export FISSION_EVIDENCE_SOURCE=live-virtax
export FISSION_PORT=7800
export FISSION_SECRET=<random-session-secret>
node scripts/run_service.mjs
```

The service prints exactly one JSON line to stdout, for example `{"url":"http://127.0.0.1:7800","secret":"…","store":"./fission.db","image":"…"}`. The Virtax API key is never printed or logged. If `FISSION_SECRET` is omitted, a random secret is generated and printed. Open the `url` in a browser for the web console, or drive the same run from the CLI with `FISSION_URL` and `FISSION_SECRET`.

### 4. Drive the run from the CLI

```sh
export FISSION_URL=http://127.0.0.1:7800
export FISSION_SECRET=<secret from the startup line>

node server/cli/cli.mjs init payments --debit 100 --image <image> --cluster <build>
node server/cli/cli.mjs inspect payments
node server/cli/cli.mjs capture payments --name before-commit
node server/cli/cli.mjs fork before-commit --copies 3 --run payments
node server/cli/cli.mjs decide A commit --run payments
node server/cli/cli.mjs decide B rollback --run payments
node server/cli/cli.mjs decide C extra --run payments
node server/cli/cli.mjs verify payments
node server/cli/cli.mjs report payments
node server/cli/cli.mjs reconcile payments
node server/cli/cli.mjs destroy payments --confirm payments
```

Expected independent observer balances for `--debit 100`:

| Environment | Action | Observer balance |
|---|---|---:|
| Source | Keep transaction open | 1,000 |
| A | Commit | 900 |
| B | Roll back | 1,000 |
| C | Debit another 200 and commit | 700 |

For `--debit 125` the expected balances are 1,000 / 875 / 1,000 / 675. The source transaction stays open until `destroy`. The console drives the same run and API at the service URL (init, capture, fork, decisions, reconcile, teardown) and never fills an unknown observer with an expected value; export the redacted report with the CLI `report` command.

### 5. Baseline inventory and cleanup

Record the baseline before the first paid session and check it after teardown:

```sh
node scripts/inventory.mjs snapshot baseline.json
node scripts/inventory.mjs check baseline.json
node scripts/inventory.mjs diff baseline.json after.json
```

`check` exits `0` when cluster identity and every resource ID set match, `1` when anything differs, `2` on usage or connection errors; it is read-only and never prints credentials.

Reset and cleanup:

1. `node server/cli/cli.mjs destroy payments --confirm payments` (or the console teardown, which requires typing the exact run ID).
2. `node scripts/inventory.mjs check baseline.json` — expect `match: true`. Every run-owned machine, disk, network and point should be gone; foreign resources must survive.
3. **Release the host:** removing guests does **not** stop boxd host billing. Delete (or hibernate) the boxd machine when the session is over.
4. Remove the local registry if it is no longer needed.

### Partial-capture drill

Set `FISSION_CAPTURE_FAIL_AT` to one of the 18 injection points before starting the service (for example `after-point-db`) and run `capture`. The capture must abort, the source must resume with matching proof, the orphan DB point must be removed, and no ready checkpoint or branch may be created.

### Phase 2 live Virtax runs (3-VM active lock contention, recursive depth-2 branching & CoW deltas)

Build and push the Phase 2 guest image under a separate tag (leaves the v1 guest image untouched):

```sh
docker build -f Dockerfile.phase2 -t "$FISSION_PHASE2_IMAGE" .
docker push "$FISSION_PHASE2_IMAGE"
```

Allow capacity for **12** 1-vCPU / 512 MiB guests (one 3-VM source + three 3-VM child universes), then run:

```sh
export VIRTAX_API=<virtax-api-host>
export VIRTAX_API_KEY=<operator-key>
export FISSION_PHASE2_IMAGE=<registry>/<repo>:f43-phase2
export FISSION_REGISTRY_CREDENTIAL=<credential-id-or-name>
node scripts/live_contention_f43.mjs   # F43/F44/F49: 3->12 VMs, 600/700/900 + CoW deltas
node scripts/live_recursive_f45.mjs    # F45: depth-2 recursive contention branching
```

Both scripts track exact run-owned resource IDs and clean up in reverse dependency order (`machines → disks → networks → points`).

### Phase 3 live Virtax runs (in-flight streams, failure explorer, negative/tamper proofs, 18-VM CoW)

```sh
docker build -f Dockerfile.phase3 -t "$FISSION_FRAMED_IMAGE" . && docker push "$FISSION_FRAMED_IMAGE"
node scripts/live_framed_f53.mjs     # F53: live mid-stream capture + duplicate/stale rejection
node scripts/live_explore_f54.mjs    # F54: 5 live Virtax failure branches (catches 800 double-debit)
node scripts/live_negative_f55.mjs   # F55: uncoordinated breakage + live tampered-receipt rejection
node scripts/live_cow_f56.mjs        # F56: 1->8 branches (18 VMs) + 64 MiB dirty-write isolation
```

![FISSION Live Virtax 0.1.21 CoW Scaling](docs/evidence/F56-cow-scaling.svg)

![FISSION High-Density Virtax Stress Test (65 Live PostgreSQL 15 MicroVMs)](docs/evidence/F63-density-stress.svg)

## Measured live results

All figures below are from the sanitized evidence in `docs/evidence/` and the environment recorded in [docs/handoff.md](docs/handoff.md). They are **live Virtax** results, not local or simulated.

### F10 · Four-VM probe and three-branch run

- 4 VMs, 4 disks, 2 networks (source pair + one child pair).
- Reciprocal receipts: app `{epoch 1, generation 1, sent 333, received 696}`, db `{sent 696, received 333}`.
- Identical proof at source before capture, child before commit and source after commit: `appPid 1`, nonce `2be4d9829ce9c9096b92b6de8208896f`, `backendPid 45`, `xid 727`, tempUuid `f6ff6e01-15c8-4e4c-a3b5-3c0a97739f9a`, balance 900.
- Source observer 1000; child observer 900 after commit.
- Source resumed in 3318 ms. Cleanup `{"ok":true,"errors":[]}`; inventory check vs baseline `match: true`.
- Full three-branch run (8 guests, same day): commit 900, rollback 1000, extra 700; source resumed 2802 ms; inventory check `match: true`.

### F29 · End-to-end acceptance through both clients

- Debit 100 driven through the CLI; debit 125 driven through the web console with Playwright.
- 8 guests per trial.
- All child proofs matched the source checkpoint before decisions.
- No public ports, networks or hosts left after teardown; both inventory checks returned `match: true`.

### F31 · Repeatability and timings

- **6 consecutive live successes** (3 × debit 100, 3 × debit 125) on the same host and image.
- Medians across the 6 trials:

| Timing | Median | Min | Max | Samples |
|---|---:|---:|---:|---:|
| Pause (admission close to verified source resume) | 3.25 s | 3.12 s | 3.60 s | 6 |
| Cold query (fresh source pair) | 25.33 s | 23.78 s | 26.37 s | 6 |
| Restored query (child pair) | 2.43 s | 2.23 s | 2.58 s | 6 |
| Branch latency (accepted fork to matched proof) | 4.89 s | 4.46 s | 5.19 s | 6 |

- **p95 omitted:** fewer than 20 samples per kind, per the [measurement policy](docs/05-prd.md#measurement-and-release-policy).
- Conditions: boxd 16 vCPU / 32 GiB, Virtax 0.1.21 build `8c7846ee18fee6db`, guest image `10.45.225.97:5000/fission-guest:f17` (local registry), 8 guests per trial.
- Restored readiness was faster than cold in these samples, but the claim is **session continuity**, not a speedup: the restored child retains the original nonce, XID and temporary table that a cold start cannot.

## Failure cases and evidence

| Failure | Required and implemented behavior | Local tests | Live evidence |
|---|---|---|---|
| Unarmed EOF, barrier traffic, wrong peer/role/generation/epoch, partial seal, seal timeout | Relay fails closed to a terminal `failed` state; no boundary is reported | `test_relay.py` | — |
| Capture failure at any of 18 injection points | No partial ready group; source resume verified before orphan-point removal; blocked state preserves the source | `server/operations/capture.test.mjs` | `F30-drill-partial-capture-report.json` (failure after DB point: aborted, orphan removed, source observer 1000) |
| Restore isolation: wrong network, reused disk, reused mapping, doubtful point, changed nonce/appPid, egress enabled | Child is quarantined with the first mismatch; siblings remain verified and usable | `server/operations/restore.test.mjs` | — |
| Decision reply lost | Commit and extra are recovered from the observer without a second SQL dispatch; rollback with an ambiguous receipt stays `unknown`/blocked; competing request rejected | `server/operations/decide.test.mjs` | — |
| Coordinator killed mid-capture / restart | Reconcile resumes capture recovery, verifies source, removes owned orphans, or blocks with specific IDs | `server/operations/reconcile.test.mjs`, `server/store/store.test.mjs` | `F30-drill-restart-reconcile-report.json` (killed mid-capture, reconciled, source resumed, orphan removed) |
| Duplicate decision after restart | Rejected because the branch is already decided; no second intent or dispatch | `server/operations/decide.test.mjs`, `reconcile.test.mjs` | `F30-drill-duplicate-decision-report.json` |
| Foreign resource during teardown | Reverse-order removal of owned resources only; foreign resources survive and appear in the inventory diff | `server/operations/reconcile.test.mjs` | `F30-drill-foreign-inventory-diff.json` (foreign network added to diff), `F30-drill-foreign-cleaned-inventory.json` (match true after removal) |

**Note on bad receipts:** rejection of inconsistent or stale receipts is covered by the local relay and capture tests (`test_relay.py`, `capture.test.mjs`, `restore.test.mjs`). A live tamper drill against real Virtax was not run; do not read the live F30 drills as covering that case.

## Limits and contract

- **Workload** — The pair has one synchronous session. Row lock has exactly two registered application sessions and allows only B's verified blocked update at seal. Both workloads use one boot disk per guest and one active run at a time. Exclude asynchronous PostgreSQL notifications, background application traffic, client retries, other writers, external services and extra disks.
- **Network:** every pair uses a private network with egress disabled on each NIC. The guest database accepts trusted loopback connections only.
- **Trust model:** the coordinator and console are local loopback only. The relay ticket prevents accidental cross-wiring and provides **no encryption**; use isolated demo networks only.
- **Storage and recovery:** the journal is a single local SQLite file on one host. Restart reconciliation works on the same intact host. There is no migration, failover, deterministic replay or proof for arbitrary distributed traffic; a worker or host loss can destroy the experiment.
- **Console and CLI:** both use the same HTTP API and the same run, revision and event history. Unknown outcomes disable further decisions, and missing observer readings render as unknown — the console never fabricates values.
- **Cost:** one boxd host, $30 total budget. Removing guests does not stop host billing; delete or hibernate the host when idle.

## Attribution and third-party components

- **Virtax** — [boxd-sh/virtax](https://github.com/boxd-sh/virtax), Apache-2.0, and its TypeScript SDK (`virtax` npm package 0.1.21), used for machine lifecycle, networking, point capture, boot-disk copies and guest exec.
- **PostgreSQL** — the database guest runs PostgreSQL 15 (Debian `postgresql-15` package in the guest image).
- **Psycopg** — `psycopg[binary]==3.3.10` (pinned in `requirements.txt`) for the app and observer.
- **boxd cloud** — host provider for the live Virtax server.
- **Python Playwright + Chromium** — browser tests for the web console.
- The upstream [Virtax fork example](https://github.com/boxd-sh/virtax/blob/main/sdk/typescript/examples/fork.ts) informed the restore path.

**License:** [MIT](LICENSE).

## How to verify the evidence

1. Read [docs/handoff.md](docs/handoff.md) for the live environment, host identity, spend and remaining risks.
2. Open the sanitized reports in [`docs/evidence/`](docs/evidence/): F10 probe and three-branch logs, F29 CLI and web reports with inventory checks, F30 drill reports and inventory diffs, and `F31-summary.json` with per-trial reports.
3. Each report records its `evidenceSource` (`simulated`, `local-postgresql`, `live-virtax` or `unknown`), revision, VM lineage (source VM → point → child boot disk → child VM → network), receipts, proofs, observed outcomes, failures, unknowns, timing samples and inventory baseline/after diff. Missing values are listed under `unknowns`, never filled in.
4. Reproduce locally with the commands above, then reproduce live on a disposable cluster and compare your sanitized report with the recorded fields.

Related documents: [system design](docs/01-system-design.md) · [architecture and implementation map](docs/02-architecture.md) · [application flow](docs/04-application-flow.md) · [wireframes](docs/03-wireframes.html) · [PRD and acceptance policy](docs/05-prd.md) · [demo script](docs/07-demo-script.md).
