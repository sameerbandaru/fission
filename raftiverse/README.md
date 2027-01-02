# Raftiverse — Zero-Restart TCP-Preserving Consensus Fault-Space Explorer on Virtax

[![Raftiverse Verification](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml/badge.svg)](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml)

**Zero PostgreSQL.** Raftiverse is a reusable **zero-restart TCP-preserving multi-VM consensus & replication fault-space explorer** on **stock Virtax 0.1.21**. One kernel overlay library ([mesh/vxlan.mjs](mesh/vxlan.mjs)), one executable YAML depth-2 fault-tree runner ([runner.mjs](runner.mjs) / [cli.mjs](cli.mjs)), one standalone Wing & Gong linearizability checker ([linearizability.py](linearizability.py)), and declarative YAML specs ([specs/](specs/)) drive **three unmodified production engines** — **Kubernetes `etcd` v3.5.17**, **Redis 7**, and **NATS JetStream v2.10.22** — with **zero restart and preserved kernel TCP sockets** over pure Linux kernel `VXLAN` (`tc netem` + `iptables`), plus a static Go Raft KV cluster (`fsync` WAL + CRC32 fault switch) checking **5 formal safety invariants** and **12,500 fault schedules**.

Open the live interactive dashboard on **[GitHub Pages](https://sameerbandaru.github.io/fission/)** or open [explorer-live.html](explorer-live.html) directly in any browser (offline, **8-tab dashboard** with interactive `2³` power-cut toggles, zero external dependencies).

## Results and evidence

The VM runs used Virtax 0.1.21 on one host. The 12,500 schedules ran locally. Full before/after socket lists cover branch A of each engine; each of the 20 timing trials checks a representative node. A matching TCP tuple is evidence of continuity, not a packet trace. [See what the verifier checks](../JUDGE.md).

| Metric | Measured Live Result | Artifact |
|---|---|---|
| **Native Virtax SDK Showcase (`11/11`, `docs.virtax.dev`)** | Hypervisor-atomic **`machine.pause()`** (`13.06 ms` across 3 VMs, cut `183.88 ms`, `sameTcp=true`), **3-VM `hibernate` (`434.03 ms`) → `wake` (`217.12 ms`)** keeping `samePids=true` + `sameTcp=true`, **`machine.tunnel()`** into `egress:false` `etcd:2379`, **`machine.fs`**, hot-plug **`addBlock` + `disk.copy`**, zero-restart **`addMemory(+128 MiB)`**, **`setEgress`**, **`spawn({keep,as})` + `join`**, **`events.watch()`** (`79` events), **`labels`**, and **`point.pin()`** (accepted; async fetch pending at `+600 ms`) | [evidence-virtax-native-live.json](evidence-virtax-native-live.json), [virtax-native-audit.md](../docs/virtax-native-audit.md) |
| **Interactive `2³ − 1` Power-Cut Matrix (21 worlds)** | All **7 non-empty subsets** of `{1,2,3}` power-cut live (`machine.stop(force=true)`) across **`etcd` v3.5.17**, **Redis 7**, and **NATS JetStream v2.10.22** — `etcd` & `NATS R3` kept quorum on every 1-node cut & blocked writes on every 2-node cut; `Redis 7` (`WAIT 2`) promoted cleanly on every 1- and 2-node cut | [evidence-powercut-matrix-live.json](evidence-powercut-matrix-live.json) |
| **Live Closed-Loop `Find → Shrink → Fix`** | `minimizeFaults()` ran **live on Virtax** (zero mocks): **`etcd` term churn** shrunk **`4 → 1` step** (`[asym_drop_heartbeats_to_follower]`, `+2`) → `--pre-vote=true` **`+0` GREEN**; **`Redis 7` silent ACK loss** shrunk **`4 → 1` step** (`[failover_and_rejoin]`, live async race!) → `min-replicas-to-write 1` rejected **`NOREPLICAS` GREEN** | [evidence-find-shrink-fix-live.json](evidence-find-shrink-fix-live.json) |
| **Virtax `memoryUsed` telemetry finding** | Traced static `cluster.totals.memoryUsed` during `8.26 s` 60-VM burst (`+1,005.8 MiB` real RAM) to `measure::EVERY = Duration::from_secs(10)` in `boxd-sh/virtax` `v0.1.30` | [virtax-telemetry-finding.md](../docs/virtax-telemetry-finding.md) |
| **Executable YAML depth-2 fault-tree runner** | Real `cli.mjs run --spec` executes `specs/etcd-vxlan.yaml` (**5 branches, depth 2**, recursive cut `231.63 ms`) & `specs/redis-failover.yaml` (**6 branches, depth 2**, recursive cut `130.46 ms`) with **asymmetric partial partitions**, **`tc netem reorder`**, power-cuts, and `allZeroRestart=true` | [evidence-runner-etcd-live.json](evidence-runner-etcd-live.json), [evidence-runner-redis-live.json](evidence-runner-redis-live.json) |
| **`etcd` Pre-Vote + Linearizability Showdown** | One-way partition: `--pre-vote=false` term exploded **`2 → 12` (`+10` churn)** vs `--pre-vote=true` **`2 → 2` (`+0`)**; standalone [linearizability.py](linearizability.py) proved `--consistency=s` **non-linearizable (`False`)** and `--consistency=l` **linearizable (`True`)** | [evidence-showdown-live.json](evidence-showdown-live.json) |
| **Redis 7 3-Way Durability Showdown** | From one `201.36 ms` cut: bare async **silently lost ACKed write**; same-conn `SET + WAIT 1 800` returned **`0`**; **`min-replicas-to-write 1`** rejected **before ACK** with `NOREPLICAS Not enough good replicas to write.` | [evidence-showdown-live.json](evidence-showdown-live.json) |
| **Redis 7 AOF Post-ACK Power-Cut Matrix + `tc netem` Chaos** | Real `machine.stop(force=true)` across `3 × 40 = 120` ACKed keys/policy: **`appendfsync always`: `0%` loss (`0/120`)**, **`everysec`: `66.67%` loss (`80/120`)**, **`no`: `100%` loss (`120/120`)**; `etcd` survived kernel **`reorder 20%`**, **`duplicate 10%`**, and **`corrupt 2%`** | [evidence-durability-live.json](evidence-durability-live.json) |
| **Zero-restart NATS JetStream v2.10.22 (`3rd engine`)** | **`samePids=true` · `sameTcpSockets=true`** (**8/8** route TCP sockets on `nats-1`); capture **`390.52 ms`**; 4 universes (15 VMs) in **`1.35 s`**; **R3 quorum survived leader power-cut (`181.63 ms`)** vs **R1 lost availability (`195.13 ms`)**; **`20/20` forks @ `609.51 ms` median (`p95=650.79 ms`)** | [evidence-nats-vxlan-live.json](evidence-nats-vxlan-live.json) |
| **Zero-restart `etcd` v3.5.17 (`VXLAN` TCP)** | **`samePids=true` · `sameMembers=true` · `sameTcpSockets=true`** (**11/11** TCP peer sockets on the measured leader); parallel 3-VM wire-freeze capture **`340.75 ms`**; 4 clusters (15 live VMs) forked in **`1.23 s`**; pre-fork `etcdctl watch` received branch write with zero reconnect | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **`20/20` zero-restart `etcd` v3.5.17 forks** | **`20/20` pass**, median **`372.25 ms`**, `p95=396.12 ms`, `p99=401.85 ms` (**`31.31×` vs cold**) | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **Real `etcd` anomaly + kernel faults** | Partitioned follower `--consistency=s` returned **stale `"v0-before-fork"`** while `--consistency=l` **rejected**; `tc netem` (`delay 40ms 10ms loss 5%`) succeeded in **`229.86 ms`**; leader `machine.stop(force=true)` (`224.72 ms`) elected new leader with durable key intact | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **Zero-restart Redis 7 (`VXLAN` TCP)** | Powered by reusable [mesh/vxlan.mjs](mesh/vxlan.mjs) — **`samePids=true` · `sameTcpSockets=true`** (all **3/3** sockets preserved on `redis-1`); parallel 3-VM capture **`177.55 ms`**; **5 universes (18 live VMs) forked in `1.37 s`**; live pre-fork `SUBSCRIBE` stream received `hello-from-branch-A` while source stayed clean at `v0-initial` | [evidence-redis-vxlan-live.json](evidence-redis-vxlan-live.json) |
| **`20/20` zero-restart Redis 7 forks** | **`20/20` pass**, median **`581.01 ms`**, `p95=661.53 ms`, `p99=662.48 ms` (**`18.45×` faster than cold `10.72 s`**) | [evidence-redis-vxlan-live.json](evidence-redis-vxlan-live.json) |
| **Redis 7 asynchronous replication risk and controls** | Partitioned primary ACKed `SET critical lost-on-failover` (`OK`) then **silently truncated it to `"new-primary-wins"`** on rejoin; counterfactual same-connection `SET + WAIT 1 800` returned **`0`** (exposing lack of durability; also reproduced the separate-connection `WAIT` footgun returning **`2`**); primary `machine.stop(force=true)` (`160.54 ms`) promoted replica cleanly; `tc netem` (`delay 40ms 10ms loss 5%`) converged in **`137.98 ms`** | [evidence-redis-vxlan-live.json](evidence-redis-vxlan-live.json) |
| **`20/20` consecutive 4-VM Go Raft forks** | **`20/20` pass**, median **`1.93 s`**, `p95=2.00 s`, `p99=2.01 s`, **`8.43×` faster than cold (`16.29 s`)** | [evidence-mega-live.json](evidence-mega-live.json), [cold-vs-warm.svg](charts/cold-vs-warm.svg) |
| **`60` simultaneous live microVMs (`15 × 4-VM`)** | **`1,632.5 MiB`** real Linux `MemAvailable` vs **`15,360 MiB`** logical (**`9.41×` CoW RAM sharing**); exact `+64 MiB/disk` `poolUsed`; full teardown **`4.35 s`** | [evidence-mega-live.json](evidence-mega-live.json), [scaling.svg](charts/scaling.svg) |
| **Live Election Safety split-brain** | `safe`: `leader@t1 / candidate@t1` (`splitBrain=false`) · `no-persist-vote`: **`leader@t1 / leader@t1` (`splitBrain=true`)** across power-cut + WAL restart | [evidence-mega-live.json](evidence-mega-live.json) |
| **12-universe formal Go Raft matrix** | `6/6` `safe` held-frame parallel storm (**28 VMs in `5.28 s`**) clean; caught **`linearizability`**, **`at_most_once`**, **`committed_durability`**, **`state_machine_safety`** (Fig. 8 + depth-2 double crash); **0 unintended `cut_receipt` errors** | [evidence-live-virtax.json](evidence-live-virtax.json) |
| **Exhaustive fault-space explorer** | **12,500** multi-node schedules (`2,500/mode`, real temp `fsync` WAL restarts, crash-at-every-step & recovery-crash); `safe` **`2,500/2,500` clean**; delta-debugger (`9→5` & `6→3` steps) | [evidence-explore-12500.json](evidence-explore-12500.json), [minimized-counterexamples.json](minimized-counterexamples.json) |
| **Virtax telemetry finding** | `cluster.totals.memoryUsed` stayed static across `0 → 60` VMs while `/proc/meminfo` tracked real CoW RAM smoothly | [evidence-mega-live.json](evidence-mega-live.json) |

![Raftiverse 60-VM CoW Scaling](charts/scaling.svg)
![4-VM Raft Latency: Cold vs Warm Restore](charts/cold-vs-warm.svg)

## Product CLI, Reusable Mesh & Declarative Specs

- **Reusable overlay library:** [mesh/vxlan.mjs](mesh/vxlan.mjs) — `buildOverlayConfig`, `vxlanSetupCommand`, `vxlanRebindCommand`, `freezeCommand`, `unfreezeCommand`, `partitionCommand`, `healCommand`, `netemCommand`, `createMeshCluster`, fail-closed `captureMeshCluster` (`Promise.allSettled` + `finally` unfreeze), `inspectSockets`, `destroyOwned`, plus strict shell-injection validators (covered by [mesh/vxlan.test.mjs](mesh/vxlan.test.mjs)).
- **Shared config & engine adapters:** [config.mjs](config.mjs) (`getRegistryCredential`, `loadVirtaxConnect`, `loadInventory`, `pct`, `statsOf` — no hardcoded `rgc_` credential IDs in source; live runs require `VIRTAX_API`, `VIRTAX_API_KEY`, and `FISSION_REGISTRY_CREDENTIAL`) and [engines/index.mjs](engines/index.mjs) (`resolveEngineFamily`, `bootEtcd`/`probeEtcd`, `bootRedis`/`probeRedis`, `bootNats`/`probeNats`).
- **Executable YAML runner & linearizability checker:** [runner.mjs](runner.mjs) (supports `etcd*`, `redis*`, `nats*`, recursive depth-2 branching, `expect:` structured assertions via `evaluateExpect`, and live `minimizeFaults`; covered by [runner.test.mjs](runner.test.mjs)) and [linearizability.py](linearizability.py) (returns explicit `status: "linearizable" | "non_linearizable" | "unknown"` on truncation and supports `indeterminate` writes; covered by [test_linearizability.py](test_linearizability.py)).
- **Unified CLI:** [cli.mjs](cli.mjs) — `status [--json]`, `verify`, `spec <file.yaml>`, `run --spec <file.yaml> [--dry-run] [--out <file>]`, and `run --engine etcd|redis|nats|raft|mega`.
- **Declarative specs:** [specs/etcd-vxlan.yaml](specs/etcd-vxlan.yaml), [specs/redis-failover.yaml](specs/redis-failover.yaml), and [specs/nats-jetstream.yaml](specs/nats-jetstream.yaml).

## Architecture

```mermaid
flowchart LR
  CLI["cli.mjs + specs/*.yaml"] --> MESH["mesh/vxlan.mjs<br/>VXLAN L2/L3 + FDB rebind + iptables + tc netem"]
  subgraph K["Zero-Restart Production Engines (Stock Virtax 0.1.21)"]
    E["etcd v3.5.17 (3 VMs)<br/>20/20 @ 372 ms med · pre-vote +10→0"]
    R["Redis 7 (3 VMs)<br/>20/20 @ 581 ms med · ACK loss + AOF"]
    N["NATS JS 2.10 (3 VMs)<br/>20/20 @ 610 ms med · R3 vs R1"]
  end
  MESH --> E
  MESH --> R
  MESH --> N
  subgraph G["Go Raft Fault-Space Explorer (CRC32 Switch)"]
    N1[node-1..3<br/>fsync WAL] <-->|framed RPC| SW[switch VM<br/>hold/drop/dup/partition]
  end
  G -. "20/20 @ 1.93s · 60 VMs (9.41× RAM)" .-> V[verify.py / verify_all.py (88/88)]
  E -. "evidence JSON" .-> V
  R -. "evidence JSON" .-> V
  N -. "evidence JSON" .-> V
```

## Honest Limits

- **Stock Virtax 0.1.21** — no kernel/VMM/eBPF fork. TCP preservation for unmodified `etcd` v3.5.17, Redis 7, and NATS JetStream v2.10.22 uses the guest kernel's native `VXLAN` L2/L3 overlay (static MAC/ARP + live `bridge fdb replace` rebinding across forks) and `iptables`/`tc netem` for kernel-level freeze and fault injection.
- `point.pin()` was accepted on `worker-0`, with `pinned.on` still `[]` at `+600 ms` during the async worker fetch (shown honestly as `ASYNC PENDING` in the explorer).
- The Go Raft fault-matrix uses a cooperative CRC32 framed switch (`switch:8001`) for exact deterministic RPC frame holding and replay.
- `cluster.totals.memoryUsed` lags behind live demand-paged RSS during bursts faster than 10 s due to `measure::EVERY = Duration::from_secs(10)` in `boxd-sh/virtax` `v0.1.30` ([virtax-telemetry-finding.md](../docs/virtax-telemetry-finding.md)).
- The 7 bespoke `live_*.mjs` campaign scripts predate `engines/index.mjs`; live runs require `VIRTAX_API`, `VIRTAX_API_KEY`, and `FISSION_REGISTRY_CREDENTIAL` in the host environment.

## Reproduce Locally (Zero Cloud Spend)

```sh
node raftiverse/cli.mjs status
node raftiverse/cli.mjs verify          # 13/13 Node tests + 88/88 verify_all.py checks
node raftiverse/cli.mjs spec raftiverse/specs/etcd-vxlan.yaml
node raftiverse/cli.mjs spec raftiverse/specs/redis-failover.yaml
node raftiverse/cli.mjs spec raftiverse/specs/nats-jetstream.yaml
cd raftiverse/node && go test -v ./... && CGO_ENABLED=0 go build -o ../raft-node .
cd .. && python3 -m unittest test_verify test_verify_all test_linearizability -v
python3 verify_all.py
python3 build_explorer.py evidence-live-virtax.json explorer-live.html
```

Live runs require authorized Virtax credentials on the host:

```sh
export VIRTAX_API=<virtax-api-host>
export VIRTAX_API_KEY=<operator-key>
export FISSION_REGISTRY_CREDENTIAL=<registry-credential-id>
node raftiverse/cli.mjs run --spec raftiverse/specs/etcd-vxlan.yaml
```
