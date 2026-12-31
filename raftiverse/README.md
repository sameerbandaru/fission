# Raftiverse — Zero-Restart TCP-Preserving Consensus Fault-Space Explorer on Virtax

[![Raftiverse Verification](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml/badge.svg)](https://github.com/sameerbandaru/fission/actions/workflows/raftiverse.yml)

**Zero PostgreSQL.** Raftiverse branches live **multi-VM consensus clusters** on **stock Virtax 0.1.21** — including **unmodified production Kubernetes `etcd` v3.5.17** with **zero restart and preserved kernel TCP sockets** over a pure Linux kernel `VXLAN` L2/L3 overlay (`tc netem` + `iptables` faults), plus a static Go Raft KV cluster (`fsync` WAL + CRC32 fault switch) checking **5 formal safety invariants** and **12,500 fault schedules**.

Open [explorer-live.html](explorer-live.html) directly in any browser (offline, 3-tab dashboard, zero external dependencies).

## Live Virtax 0.1.21 Headlines (All Zero-Leak, Zero-Asterisk Verified)

| Metric | Measured Live Result | Artifact |
|---|---|---|
| **Zero-restart `etcd` v3.5.17 (`VXLAN` TCP)** | **`samePids=true` · `sameMembers=true` · `sameTcpSockets=true`** (all **11/11** open kernel TCP peer sockets preserved); parallel 3-VM wire-freeze capture **`340.75 ms`**; 4 clusters (15 live VMs) forked in **`1.23 s`**; pre-fork `etcdctl watch` received branch write with zero reconnect | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **`20/20` zero-restart `etcd` v3.5.17 forks** | **`20/20` pass**, median **`372.25 ms`**, `p95=396.12 ms`, `p99=401.85 ms` (**`25×` faster than 9.38 s group forks**) | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **Real `etcd` anomaly + kernel faults** | Partitioned follower `--consistency=s` returned **stale `"v0-before-fork"`** while `--consistency=l` **rejected**; `tc netem` (`delay 40ms 10ms loss 5%`) succeeded in **`229.86 ms`**; leader `machine.stop(force=true)` (`224.72 ms`) elected new leader with durable key intact | [evidence-etcd-vxlan-live.json](evidence-etcd-vxlan-live.json) |
| **`20/20` consecutive 4-VM Go Raft forks** | **`20/20` pass**, median **`1.93 s`**, `p95=2.00 s`, `p99=2.01 s`, **`8.43×` faster than cold (`16.29 s`)** | [evidence-mega-live.json](evidence-mega-live.json), [cold-vs-warm.svg](charts/cold-vs-warm.svg) |
| **`60` simultaneous live microVMs (`15 × 4-VM`)** | **`1,632.5 MiB`** real Linux `MemAvailable` vs **`15,360 MiB`** logical (**`9.41×` CoW RAM sharing**); exact `+64 MiB/disk` `poolUsed`; full teardown **`4.35 s`** | [evidence-mega-live.json](evidence-mega-live.json), [scaling.svg](charts/scaling.svg) |
| **Live Election Safety split-brain** | `safe`: `leader@t1 / candidate@t1` (`splitBrain=false`) · `no-persist-vote`: **`leader@t1 / leader@t1` (`splitBrain=true`)** across power-cut + WAL restart | [evidence-mega-live.json](evidence-mega-live.json) |
| **12-universe formal Go Raft matrix** | `6/6` `safe` held-frame parallel storm (**28 VMs in `5.28 s`**) clean; caught **`linearizability`**, **`at_most_once`**, **`committed_durability`**, **`state_machine_safety`** (Fig. 8 + depth-2 double crash); **0 unintended `cut_receipt` errors** | [evidence-live-virtax.json](evidence-live-virtax.json) |
| **Exhaustive fault-space explorer** | **12,500** multi-node schedules (`2,500/mode`, real temp `fsync` WAL restarts, crash-at-every-step & recovery-crash); `safe` **`2,500/2,500` clean**; delta-debugger (`9→5` & `6→3` steps) | [evidence-explore-12500.json](evidence-explore-12500.json), [minimized-counterexamples.json](minimized-counterexamples.json) |
| **Virtax telemetry finding** | `cluster.totals.memoryUsed` stayed static across `0 → 60` VMs while `/proc/meminfo` tracked real CoW RAM smoothly | [evidence-mega-live.json](evidence-mega-live.json) |

![Raftiverse 60-VM CoW Scaling](charts/scaling.svg)
![4-VM Raft Latency: Cold vs Warm Restore](charts/cold-vs-warm.svg)

## Architecture

```mermaid
flowchart LR
  subgraph K["Zero-Restart etcd v3.5.17 (Pure Linux Kernel VXLAN)"]
    E1["etcd-1 (10.99.0.1)<br/>same PID + open TCP"] <-->|VXLAN + tc netem| E2["etcd-2 (10.99.0.2)<br/>same PID + open TCP"]
    E2 <-->|VXLAN + tc netem| E3["etcd-3 (10.99.0.3)<br/>same PID + open TCP"]
    E1 <-->|VXLAN + tc netem| E3
  end
  K -. "freeze 341ms -> FDB rebind -> 20/20 @ 372ms med" .-> EK["Isolated Child etcd Clusters<br/>(egress: false, live watch intact)"]
  subgraph G["Go Raft Fault-Space Explorer (CRC32 Switch)"]
    N1[node-1..3<br/>fsync WAL] <-->|framed RPC| SW[switch VM<br/>hold/drop/dup/partition]
  end
  G -. "20/20 @ 1.93s · 60 VMs (9.41× RAM)" .-> V[Standalone Python verifier<br/>verify.py / verify_all.py]
```

## Honest Limits

- **Stock Virtax 0.1.21** — no kernel/VMM/eBPF fork. TCP preservation for unmodified `etcd` v3.5.17 uses the guest kernel's native `VXLAN` L2/L3 overlay (static MAC/ARP + live `bridge fdb replace` rebinding across forks) and `iptables`/`tc netem` for kernel-level freeze and fault injection.
- The Go Raft fault-matrix uses a cooperative CRC32 framed switch (`switch:8001`) for exact deterministic RPC frame holding and replay.
- `cluster.totals.memoryUsed` lags behind live demand-paged RSS on Virtax 0.1.21; host `/proc/meminfo` `MemAvailable` is used for real CoW RAM measurements.

## Reproduce Locally (Zero Cloud Spend)

```sh
cd raftiverse/node && go test -v ./... && CGO_ENABLED=0 go build -o ../raft-node .
cd .. && ./raft-node --explore evidence-explore-12500.json --explore-per-mode 2500
python3 -m unittest test_verify -v
python3 verify_all.py
python3 -u local_sim.py
python3 build_explorer.py evidence-live-virtax.json explorer-live.html
```
