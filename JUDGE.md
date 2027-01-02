# Judging FISSION & Raftiverse in 2 minutes

[![Raftiverse Verification](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml/badge.svg)](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml)

**Headline (Raftiverse — zero PostgreSQL, live on Virtax 0.1.21).** Reusable zero-restart TCP-preserving multi-VM consensus & replication fault-space explorer ([mesh/vxlan.mjs](raftiverse/mesh/vxlan.mjs), [engines/index.mjs](raftiverse/engines/index.mjs), [runner.mjs](raftiverse/runner.mjs), [cli.mjs](raftiverse/cli.mjs), [config.mjs](raftiverse/config.mjs), [linearizability.py](raftiverse/linearizability.py), [YAML specs](raftiverse/specs/)) running **three unmodified production engines — Kubernetes `etcd` v3.5.17, Redis 7, and NATS JetStream v2.10.22** — over pure Linux kernel **`VXLAN` + `tc netem` + `iptables`**, plus a static Go Raft KV cluster (`fsync` WAL + CRC32 fault switch). Try the **[live interactive explorer (GitHub Pages)](https://sameerbandaru.github.io/fission/)**, read [raftiverse/README.md](raftiverse/README.md), [Virtax native API audit](docs/virtax-native-audit.md) or [Virtax telemetry finding](docs/virtax-telemetry-finding.md), open [raftiverse/explorer-live.html](raftiverse/explorer-live.html) offline (8-tab dashboard), or inspect CI at [.github/workflows/raftiverse.yml](.github/workflows/raftiverse.yml):

- **11-primitive native Virtax showcase (`docs.virtax.dev`)** — Hypervisor-atomic **`machine.pause()`** (`13.06 ms` across 3 VMs, cut `183.88 ms`, `sameTcp=true`), **3-VM `hibernate` (`434.03 ms`) → `wake` (`217.12 ms`, `samePids=true` + `sameTcp=true`)**, **`machine.tunnel()`** (`egress:false` `etcd:2379`, 0 public ports/exec), **`machine.fs`**, hot-plug **`addBlock` + `disk.copy`**, zero-restart **`addMemory(+128 MiB)`**, **`setEgress`**, **`keep/join`**, **`events.watch()`** (`79` events), **`labels`**, and **`point.pin()`** ([evidence-virtax-native-live.json](raftiverse/evidence-virtax-native-live.json), [virtax-native-audit.md](docs/virtax-native-audit.md)).
- **21-world interactive `2³ − 1` power-cut matrix** — All 7 non-empty node subsets power-cut live across `etcd`, `Redis 7`, and `NATS JetStream` (`etcdQuorumOk=true`, `redisDataOk=true`, `natsQuorumOk=true`, `poolUsed=0`) ([evidence-powercut-matrix-live.json](raftiverse/evidence-powercut-matrix-live.json)).
- **Live closed-loop `Find → Shrink → Fix` minimizer** — Delta-debugged live on Virtax (no mocks): `etcd` term churn **`4 → 1` step** → `--pre-vote=true` **`+0` GREEN**; `Redis 7` silent ACK loss **`4 → 1` step** (`failover_and_rejoin` live async race) → `min-replicas-to-write 1` **`NOREPLICAS` GREEN** ([evidence-find-shrink-fix-live.json](raftiverse/evidence-find-shrink-fix-live.json)).

- **Executable YAML depth-2 runner & asymmetric partitions** — `cli.mjs run --spec` executes `specs/etcd-vxlan.yaml` (**5 branches, depth 2**, `allZeroRestart=true`) and `specs/redis-failover.yaml` (**6 branches, depth 2**, `allZeroRestart=true`) live on Virtax ([evidence-runner-etcd-live.json](raftiverse/evidence-runner-etcd-live.json), [evidence-runner-redis-live.json](raftiverse/evidence-runner-redis-live.json)).
- **Production config showdown + linearizability checker** — `etcd` `--pre-vote=false` term exploded **`2 → 12` (`+10`)** vs `--pre-vote=true` **`2 → 2` (`+0`)**; [linearizability.py](raftiverse/linearizability.py) proved `--consistency=s` **non-linearizable (`False`)** and `--consistency=l` **linearizable (`True`)**; Redis 3-way proved async silent loss vs `WAIT 1 800` (`0`) vs **`min-replicas-to-write 1`** rejecting **before ACK** (`NOREPLICAS`) ([evidence-showdown-live.json](raftiverse/evidence-showdown-live.json)).
- **AOF post-ACK power-cut durability matrix + kernel `tc netem` chaos** — `machine.stop(force=true)` across `3 × 40` ACKed keys/policy: **`always`: `0%` loss**, **`everysec`: `66.67%` loss**, **`no`: `100%` loss**; `etcd` survived kernel **`reorder 20%`**, **`duplicate 10%`**, and **`corrupt 2%`** ([evidence-durability-live.json](raftiverse/evidence-durability-live.json)).
- **3rd unmodified engine — NATS JetStream v2.10.22 (`R3` vs `R1`)** — **`samePids=true` · `sameTcpSockets=true`** (`8/8` route TCP sockets), **`20/20` forks @ `609.51 ms` median**, **R3 quorum survived leader power-cut** vs **R1 lost availability** ([evidence-nats-vxlan-live.json](raftiverse/evidence-nats-vxlan-live.json)).
- **Zero-restart `etcd` v3.5.17 (`VXLAN` TCP preservation)** — **`samePids=true` · `sameMembers=true` · `sameTcpSockets=true`** (all **11/11** open kernel TCP sockets preserved), parallel 3-VM wire-freeze capture **`340.75 ms`**, 4 clusters (15 VMs) forked in **`1.23 s`**, **`20/20` zero-restart forks at `372.25 ms` median (`p95=396.12 ms`)**, live pre-fork `etcdctl watch` continuity, `--consistency=s` stale-read anomaly caught vs `--consistency=l` reject, `tc netem` (`delay 40ms 10ms loss 5%`), and real `machine.stop(force=true)` leader power-cut ([evidence-etcd-vxlan-live.json](raftiverse/evidence-etcd-vxlan-live.json)).
- **Zero-restart Redis 7 (`mesh/vxlan.mjs`, TCP + `SUBSCRIBE`)** — **`samePids=true` · `sameTcpSockets=true`** (all **3/3** sockets preserved), parallel 3-VM capture **`177.55 ms`**, **5 universes (18 VMs) forked in `1.37 s`**, **`20/20` zero-restart forks at `581.01 ms` median (`p95=661.53 ms`, `18.45×` vs cold `10.72 s`)**; caught real **async-replication ACKed write loss** on failover (`OK` → silently truncated to `"new-primary-wins"`), proved counterfactual **same-connection `SET + WAIT 1 800`** returns **`0`** (plus the separate-connection `WAIT` footgun returning **`2`**), primary power-cut (`160.54 ms`), and `tc netem` convergence (`137.98 ms`) ([evidence-redis-vxlan-live.json](raftiverse/evidence-redis-vxlan-live.json)).
- **`20/20` consecutive 4-VM Go Raft forks** — median **`1.93 s`**, `p95=2.00 s`, `p99=2.01 s`, **`8.43×` faster than cold boot (`16.29 s`)** ([evidence-mega-live.json](raftiverse/evidence-mega-live.json), [cold-vs-warm.svg](raftiverse/charts/cold-vs-warm.svg)).
- **`60` simultaneous live microVMs (`15 × 4-VM` clusters)** — **`1,632.5 MiB`** real Linux RAM vs `15,360 MiB` logical (**`9.41×` CoW RAM sharing**), exact `+64 MiB/disk` `poolUsed`, torn down in **`4.35 s`** to `poolUsed=0` ([scaling.svg](raftiverse/charts/scaling.svg)).
- **All 5 formal Raft invariants proven live & across 12,500 explorer schedules** — `election_safety` (live `no-persist-vote` split-brain: **`leader@t1 / leader@t1`** vs `safe` `leader@t1 / candidate@t1`), `linearizability` (`291`), `at_most_once` (`625`), `committed_durability` (`625`), `state_machine_safety` (`625`) including Raft §5.4.2 Figure 8 across real power-cuts + depth-2 recovery (**0 unintended `cut_receipt` errors**); `safe` passed **`2,500/2,500`** local schedules and **`6/6`** live storm branches ([evidence-live-virtax.json](raftiverse/evidence-live-virtax.json), [evidence-explore-12500.json](raftiverse/evidence-explore-12500.json), [minimized-counterexamples.json](raftiverse/minimized-counterexamples.json)).
- **One-command checks:** `npm run judge` runs `verify:evidence` (`236/236`), rebuilds the **8-tab explorer**, and executes standalone `raftiverse/verify_all.py` (**`88/88`**); `node raftiverse/cli.mjs verify` runs `13/13` Node tests + `88/88` verifier; `node raftiverse/cli.mjs status` prints the verified multi-engine scoreboard.
- **Continuous integration:** [FISSION Verification](.github/workflows/fission.yml) runs `npm ci`, `npm test` (**355** tests), the 236-check evidence verifier and the Python relay/framed/real-PostgreSQL suites; [Raftiverse Verification](.github/workflows/raftiverse.yml) runs the VXLAN mesh tests, the Go Raft fault matrix and the 88-check verifier.

---

## Earlier baseline · Phase 7 PostgreSQL framed contention (retained intact)

**Claim.** FISSION branches a live PostgreSQL application across cooperating Virtax microVMs while a row lock is held and one genuine PostgreSQL response frame is still undelivered. Three isolated child universes receive that frame exactly once, choose different endings (600 / 700 / 900), and leave the source blocked at 1,000 with its original wait edge intact.

All FISSION code and evidence in this repository was built during the hackathon. Third-party components (Virtax SDK, PostgreSQL, psycopg, Playwright) remain under their own licenses.

## The path

1. **Read the live result.** [F92-live-virtax-framed.json](docs/evidence/F92-live-virtax-framed.json) is one authorized 12-VM run on Virtax 0.1.21 build `8c7846ee18fee6db` with image `10.45.225.97:5000/fission-guest:f92-framed`.
   - 12 running VMs, 4 isolated networks, 3 ready points.
   - One genuine held `ReadyForQuery(T)` frame on `db → app-a` (seq 40, length 6, digest `312937e680607b0dc6247d76377b2e285da7dcdf987557903c180d8846ebe696`) matched the sender-retained copy.
   - Source released once returning 900; each of three children verified staged state and released once.
   - Child observers **600 / 700 / 900**; source observer **1,000** with wait edge intact (`edgeCount=1`); child wait edges cleared and both backends idle with no XID.
   - Isolation: all 8 own-group probes answered; every cross-network probe rejected; public ports 0, public hosts 0.
   - Cleanup matched baseline with zero unresolved IDs. The first attempt failed safely at init and cleaned to zero; its diagnostic is kept in [F92-live-virtax-framed-failure.json](docs/evidence/F92-live-virtax-framed-failure.json).

2. **Check the evidence.** From the repository root:

   ```sh
   npm ci
   npm run verify:evidence
   ```

   Expected: `236/236` checks pass, including F92 schema, held-frame, outcomes, isolation and cleanup checks.

3. **Run the real local PostgreSQL witness (no cloud spend).** Requires Python 3.11+, `psycopg`, and PostgreSQL 15+ `initdb`/`pg_ctl` on `PATH`:

   ```sh
   python -m pip install -r requirements.txt
   python -m unittest test_framed_witness -v
   ```

   Expected: two tests pass. One holds a genuine `ReadyForQuery(T)` frame while app-b is blocked and releases it exactly once with 900; the negative test rejects a frame already delivered before the hold.

4. **Run the full local framed-contention workflow (real PostgreSQL, simulated VM resources).**

   ```sh
   npm run test:framed
   ```

   Expected: three consecutive clean coordinator runs at 600 / 700 / 900, plus a capture-fault attempt and a quarantine attempt; every attempt cleans up with empty inventory. Output is recorded in [F91-local-framed.json](docs/evidence/F91-local-framed.json).

5. **Read the code.** Each guarantee has a direct entry point:

   | Guarantee | Where |
   |---|---|
   | Genuine held frame, staged vs delivered, resume/duplicate rules | `framed_relay.py`, `framed_transport.py`, `contention_guest.py` |
   | Exact wait edge, PIDs, XIDs, extra-writer exclusion | `lock_graph.py` |
   | Cut/released proof validation, receipt bounds `K ≤ D ≤ S` | `server/domain/framed.mjs` |
   | Four-endpoint capture, source resume, held-frame release, recovery | `server/operations/framed-capture.mjs` |
   | Three-child restore, exactly-once release, quarantine | `server/operations/framed-restore.mjs` |
   | Ordered endings and interrupted-resolution reconciliation | `server/operations/contention-decide.mjs`, `contention-reconcile.mjs`, `framed-reconcile.mjs` |
   | Durable transport/proof versions and journal | `server/store/store.mjs` (migration v4) |
   | Shared coordinator, API, CLI, console and report | `server/coordinator.mjs`, `server/api/server.mjs`, `server/cli/cli.mjs`, `server/console/` |
   | Authorized live runner with dry-run and cleanup guards | `scripts/live_framed_f92.mjs` |

6. **See the architecture and limits.** [docs/11-framed-contention.md](docs/11-framed-contention.md) gives the full contract, rejection tests and F92 runbook; [README.md](README.md) has the architecture diagram and earlier phases.

## What is new beyond the upstream Virtax fork example

The upstream Virtax fork example captures one machine and reconstructs its devices. FISSION adds:

- a coordinated multi-VM cut across **db + two app guests** with per-session generations and a common epoch;
- an **explicitly held PostgreSQL response frame** (`ReadyForQuery(T)`) reconciled against the sender's retained copy by sequence, length, digest and byte gap;
- **row-lock dependency preservation** across capture, source resume and every child;
- **three counterfactual resolutions** from one cut, with ordered per-session steps, exactly-once release and branch-wide ambiguity blocking;
- **fail-closed recovery, quarantine and reconciliation** for interrupted capture, restore and decisions;
- **one shared coordinator** with durable SQLite journal, CLI, API and web console;
- **reproducible evidence**: local real-PostgreSQL suites, an authorized live runner, sanitized live reports and a 236-check evidence verifier.

## Evidence map

| Evidence | What it proves |
|---|---|
| [F92-live-virtax-framed.json](docs/evidence/F92-live-virtax-framed.json) | One live 12-VM framed-contention run: held frame, 4 releases, 600/700/900, source 1,000 with edge, isolation, cleanup |
| [F86-local-witness.json](docs/evidence/F86-local-witness.json) | Real local PostgreSQL held-frame witness plus already-delivered negative case |
| [F91-local-framed.json](docs/evidence/F91-local-framed.json) | Three clean local coordinator runs + capture-fault and quarantine attempts |
| [F85-live-virtax-coordinator.json](docs/evidence/F85-live-virtax-coordinator.json) | One live 12-VM quiet-relay contention run (before framed mode) |
| [F43-live-virtax-contention.json](docs/evidence/F43-live-virtax-contention.json) | Standalone live lock-graph contention and 600/700/900 endings |
| [F10-live-probe-2026-12-26.json](docs/evidence/F10-live-probe-2026-12-26.json), [F29-live-cli-debit100-report.json](docs/evidence/F29-live-cli-debit100-report.json) | Core two-VM open-transaction fork and client acceptance |
| [F53](docs/evidence/F53-live-virtax-inflight.json), [F58](docs/evidence/F58-live-virtax-pg-framed.json), [F61](docs/evidence/F61-live-virtax-psql.json) | Framed in-flight transport research and transparent PostgreSQL proxy |
| [F76-live-discovery.json](docs/evidence/F76-live-discovery.json), [F76-live-replay.json](docs/evidence/F76-live-replay.json) | Live discovery/replay of a duplicate debit after a lost COMMIT reply |

## Honest limits

- Supported workload is bounded: one synchronous PostgreSQL session per registered app, one boot disk per guest, egress-off private networks, one local coordinator, one host. It is not arbitrary application migration or production failover.
- The framed claim is a controlled complete frame retained by a relay at the cut with an outstanding client read — not packets in physical transit, partial frames or arbitrary TCP snapshots.
- F92 is **one** live 12-VM demonstration, not a repeatability claim. The local F91 run is real PostgreSQL with simulated VM resources, not VM-fork continuity.
- The relay ticket prevents cross-wiring; it is not encryption. The coordinator and console are loopback-only.
