# Raftiverse — Multi-VM Consensus Fault-Space Explorer on Virtax

**Zero PostgreSQL.** Raftiverse branches live **multi-VM consensus clusters** on **Virtax 0.1.21** — both a static Go Raft KV cluster (with `fsync`'d WAL, CRC32-framed programmable fault switch, and 5 formal safety modes) **and** unmodified production **Kubernetes `etcd` v3.5.17** — across isolated egress-off private networks.

Open [explorer-live.html](explorer-live.html) directly in any browser (offline, zero external dependencies).

## Live Virtax 0.1.21 Headlines (All Zero-Leak Verified)

| Metric | Measured Live Result | Artifact |
|---|---|---|
| **20/20 consecutive 4-VM Raft forks** | **`20/20` pass**, median **`1.93 s`**, `p95=2.00 s`, `p99=2.01 s`, **`8.43×` faster than cold (`16.29 s`)** | [evidence-mega-live.json](evidence-mega-live.json) |
| **60 simultaneous live microVMs (`15 × 4-VM`)** | **`1,632.5 MiB`** real Linux `MemAvailable` vs **`15,360 MiB`** logical (**`9.41×` CoW RAM sharing**); linear `+64 MiB/disk` `poolUsed`; full teardown **`4.35 s`** | [evidence-mega-live.json](evidence-mega-live.json), [scaling.svg](charts/scaling.svg) |
| **Unmodified `etcd` v3.5.17 (3-VM clusters)** | Capture **`283.1 ms`**, **3 isolated clusters (12 VMs) forked in `971.35 ms`** (`529–678 ms` each); diverge, leader power-cut (`231.8 ms`), `iptables` partition & heal | [evidence-etcd-live.json](evidence-etcd-live.json) |
| **Real `machine.stop(force=true)` kills** | **22+ power-cut kills** in mega-campaign (+ Figure 8 & depth-2 double crashes), every recovery checked | [evidence-mega-live.json](evidence-mega-live.json), [evidence-live-virtax.json](evidence-live-virtax.json) |
| **Live Election Safety split-brain** | `safe`: `leader@t1 / candidate@t1` (`splitBrain=false`) · `no-persist-vote`: **`leader@t1 / leader@t1` (`splitBrain=true`)** across power-cut + WAL restart | [evidence-mega-live.json](evidence-mega-live.json) |
| **Live formal fault matrix (12 universes)** | `6/6` `safe` held-frame parallel storm (`28 VMs` in **`5.12 s`**) clean; caught **`linearizability`**, **`at_most_once`**, **`committed_durability`**, **`state_machine_safety`** | [evidence-live-virtax.json](evidence-live-virtax.json) |
| **Exhaustive fault-space explorer** | **12,500** multi-node schedules (`2,500/mode`, real temp `fsync` WAL restarts, crash-at-every-step & recovery-crash); `safe` **`2,500/2,500` clean** | [evidence-explore-12500.json](evidence-explore-12500.json) |
| **Delta-debugging minimizer** | `stale-leader-read` **`9 → 5` steps** (23 trials); `duplicate-retry-no-dedup` **`6 → 3` steps** (11 trials) | [minimized-counterexamples.json](minimized-counterexamples.json) |
| **Virtax telemetry finding** | `cluster.totals.memoryUsed` stayed static across `0 → 60` VMs while `/proc/meminfo` tracked real CoW RAM smoothly | [evidence-mega-live.json](evidence-mega-live.json) |

![Raftiverse 60-VM CoW Scaling](charts/scaling.svg)
![4-VM Raft Latency: Cold vs Warm Restore](charts/cold-vs-warm.svg)

## Architecture

```mermaid
flowchart LR
  C[Virtax Coordinator<br/>live_virtax.mjs / live_mega_campaign.mjs / live_etcd.mjs]
  C -->|exec, arm/seal, capture, power-cut| SW[switch VM<br/>CRC32 framed TCP fault switch]
  C -->|exec, arm/seal, capture, power-cut| N1[node-1 VM<br/>Go Raft + fsync WAL]
  C -->|exec, arm/seal, capture, power-cut| N2[node-2 VM<br/>Go Raft + fsync WAL]
  C -->|exec, arm/seal, capture, power-cut| N3[node-3 VM<br/>Go Raft + fsync WAL]
  N1 <-->|framed RPC| SW
  N2 <-->|framed RPC| SW
  N3 <-->|framed RPC| SW
  SW -. "20/20 forks (1.93s med) · 60 VMs (9.41× RAM)" .-> U[Isolated Child Universes<br/>egress: false]
  U --> V[Standalone Python verifier<br/>verify.py]
```

## Honest Limits & Disclosed Findings

- **Stock Virtax 0.1.21:** Raftiverse uses stock Virtax APIs (no kernel/eBPF/VMM fork). Its fault switch is cooperative (`switch:8001` CRC32 framed TCP); the separate `etcd` proof runs unmodified `etcd` v3.5.17 using `/etc/hosts` peer-IP rebinding on fork and `iptables` for guest-level partitions.
- **Depth-2 cut receipt gap (left strict, not masked):** In `figure8:depth2-crash-recovery`, `verify.py` flags a real **3-frame `switch → node-3` gap** (`10` vs `7`, `413` bytes; `node-3 → switch` matched at `15/2490`) because `node-3` was captured armed in Term 3 while earlier frames remained unreceived across the power-cut.
- **Volatile `commitIndex`:** On cold WAL restart, `safe` Raft holds `commitIndex=0` until a current-term entry commits (textbook Raft §5.4.2 behavior).

## Reproduce Locally (Zero Cloud Spend)

Automated on every push via [`.github/workflows/raftiverse.yml`](../.github/workflows/raftiverse.yml):

```sh
cd raftiverse/node && go test -v ./... && CGO_ENABLED=0 go build -o ../raft-node .
cd .. && ./raft-node --explore evidence-explore-12500.json --explore-per-mode 2500
python3 -m unittest test_verify -v
python3 -u local_sim.py
python3 minimize.py
python3 build_explorer.py evidence-live-virtax.json explorer-live.html
python3 generate_charts.py evidence-mega-live.json
```

## Files

- `node/raft.go`, `node/main.go`, `node/explore_cmd.go`, `node/raft_test.go` — Go Raft KV (`safe`, `stale-read`, `no-dedup`, `figure8`, `no-persist-vote`), `fsync` WAL, CRC32 framed TCP, 12,500-schedule explorer.
- `switch.py` — Programmable multi-VM fault switch.
- `verify.py`, `test_verify.py` — Standalone zero-dependency verifier (Election Safety, Log Matching, State Machine Safety, At-Most-Once, Durability, Wing & Gong Linearizability, cut-receipt conservation).
- `etcd/Dockerfile.etcd`, `etcd/start_etcd.sh`, `etcd/live_etcd.mjs` — Unmodified `etcd` v3.5.17 3-VM live branching & fault proof.
- `live_virtax.mjs`, `live_mega_campaign.mjs`, `clean_orphans.mjs`, `Dockerfile`, `start.sh` — Virtax 0.1.21 coordinators & image.
- `local_sim.py`, `minimize.py`, `build_explorer.py`, `generate_charts.py`, `explorer-live.html`, `charts/*.svg`.
