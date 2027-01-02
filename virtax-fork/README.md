# FISSION Virtax `v0.1.30` Core Fork (`rules 17`)

This directory contains the reproducible patch, diffstat, and live verification runners for our extension to upstream [`boxd-sh/virtax`](https://github.com/boxd-sh/virtax) tagged at **`v0.1.30`** (`ffa62d95`), built and verified live on Linux `6.18.0-boxd6` (`/dev/kvm`, `virtax_host` ABI 2 DKMS, cluster build `a9700d1708154b62`, `rules 17`).

## What was extended inside Virtax (`43 files, +2,752 / -39`)

| Layer | Files | What it adds to Virtax |
|---|---|---|
| **Cluster Raft state machine (`rules 17`)** | `cluster/src/{lib,rules,apply,apply/fabric,apply/place,state/networks}.rs`, `machine/proto/.../model.proto`, `cluster/proto/.../{changes,cluster}.proto` | `Extern::Isolated { vni }` private per-VNI address scopes (identical CIDRs across forks with no BGP/EVPN fabric or `Reach::Fabric` requirement) and atomic `Change::CaptureGroup` (all-or-nothing multi-VM point creation, simultaneous readiness in `settle_points`, cascading failure in `fail_point`). |
| **Worker kernel eBPF tap plane** | `worker/ebpf/src/{cut,connected,decision,main}.rs`, `worker/network/maps/src/lib.rs`, `worker/network/src/{network,cut}.rs` | Three pinned maps in `/sys/fs/bpf/virtax-net/`: `VIRTAX_LINK_FAULTS` (tap-level asymmetric drop/loss with atomic kernel counters), `VIRTAX_CUT_GATES` (`PASS` / `HOLD_ALL` / `ARMED_TRIGGER` TCP payload prefix/suffix protocol signature matcher), and `VIRTAX_CUT_RING` (1 MiB `RingBuf` capturing full raw Ethernet frames in flight without spilling onto the 512B BPF stack). |
| **Worker rendezvous barrier & `AF_PACKET` injector** | `worker/bin/src/work/group_cut.rs`, `worker/bin/src/{work,reach,main,net,real,state,control}.rs` | Two-phase worker-owned rendezvous (`arrive_before_pause` → simultaneous `vmm.pause` → save + memory/disk freeze → `arrive_before_resume` + `VIRTAX_CUT_RING` drain → `vmm.resume` + zero-loss source re-injection) with an RAII drop guard that unconditionally disarms eBPF gates and resumes VMs if the caller dies (`kill -9`). Raw `AF_PACKET` `SOCK_RAW` tap frame injector finalizes RFC 1071 IPv4 + TCP/UDP checksums to handle `virtio-net` `CHECKSUM_PARTIAL` TX offload. |
| **Control API, Rust SDK & `vx` CLI** | `control/api/proto/.../{machine,network}.proto`, `control/bin/src/{api,machine,network,reach}.rs`, `cli/src/{group,main,storage,words}.rs`, `sdk/rust/src/{network,machine,json}.rs` | First-class gRPC RPCs and CLI commands: `vx network create --isolated-vni <N>`, `vx group capture` (with `--trigger-port`, `--trigger-hex`, `--trigger-end`, `--trigger-src`, `--trigger-dst`), `vx group inspect`, `vx group inject` (`deliver` / `drop` / `reorder`), `vx group fault`, and `vx group gate`. |
| **Host telemetry burst fix** | `worker/bin/src/{measure,work}.rs` | Lifecycle-triggered `measure::notify_change()` wake (250 ms coalesce) on active VM count transitions, fixing the 10-second `cluster.totals.memoryUsed` burst-blindness documented in [`docs/virtax-telemetry-finding.md`](../docs/virtax-telemetry-finding.md). |

## Reproducing the fork from pristine upstream `v0.1.30`

```bash
git clone --depth 1 --branch v0.1.30 https://github.com/boxd-sh/virtax.git virtax-fission
cd virtax-fission
git apply --check /path/to/virtax-fork/virtax-v0.1.30-fission-rules17.patch
git apply /path/to/virtax-fork/virtax-v0.1.30-fission-rules17.patch

# Run all 1,269 upstream + FISSION rules-17 cluster tests and RFC 1071 checksum test
cargo test --locked -p virtax-cluster --lib
cargo test --locked -p virtax-network --lib cut::tests

# Build control, worker (with embedded Aya eBPF programs), ingress, and vx CLI
cargo build --release --locked -p virtax-control -p virtax-worker -p virtax-ingress -p virtax-cli
```

## Live & unit verification evidence

- **[`docs/evidence/F94-A-live-ebpf-pg15-10x.json`](../docs/evidence/F94-A-live-ebpf-pg15-10x.json)** — **10/10** consecutive live trials on unmodified PostgreSQL 15 + two unmodified `psql` processes (zero custom Python proxy, zero VXLAN): kernel eBPF intercepts the exact 133-byte Ethernet / 67-byte wire-v3 `ReadyForQuery('T')` frame (`5a0000000554`, SHA-256 `afc9de5fb6766e1d...`), holds strict simultaneous hypervisor standstill (`16.3–34.4 ms`, median `20.3 ms`), passes `2/2` `hold_vs_inject` negative proofs (`6` TCP retransmits per proof, `12` total dropped by `VIRTAX_LINK_FAULTS` while forked `app-a` stays blocked until `AF_PACKET` delivers the captured frame), branches `600 / 700 / 900` with source intact at `1,000`, and passes the caller `SIGKILL` (`-9`) mid-cut resilience test (`0/3` stranded pauses).
- **[`docs/evidence/F94-BC-live-ebpf-redis-etcd.json`](../docs/evidence/F94-BC-live-ebpf-redis-etcd.json)** — Unmodified `Redis 7` in-flight RESP `SET` replication frame (`*3\r\n$3\r\nSET\r\n$13\r\nwire:critical\r\n$18\r\ncaptured-in-flight\r\n`, SHA-256 `4ae77880...`) branched at the same microsecond into `SURVIVED` (`deliver` + power-cut) vs `LOST` (`drop` + `5` eBPF-dropped packets + power-cut); unmodified `etcd v3.5.17` zero-VXLAN native same-IP fork preserving all **28 established peer TCP sockets** (`same_pids=true`, `same_tcp_sockets=true`), pre-fork `etcdctl watch` divergence, and kernel eBPF leader isolation (**71 Raft packets dropped**, term `2 → 3`, stale serializable read vs rejected linearizable read); plus `F94-C` telemetry fix detecting a **`+685.17 MiB`** 6-fork burst in **`700 ms`**.
- **[`docs/evidence/F94-D-rust-tests.txt`](../docs/evidence/F94-D-rust-tests.txt)** — **`1,269 / 1,269`** `virtax-cluster` unit & architectural-invariant tests passing (`0` failed, including `points_cost_tests`, `only_the_state_layer_reads_bytes`, `only_taken_order_walks`, and `fission_rules17_tests`) plus **`1 / 1`** `virtax-network cut::tests` passing.

## Files in this directory

- [`virtax-v0.1.30-fission-rules17.patch`](virtax-v0.1.30-fission-rules17.patch) — Unified git diff cleanly applicable to `boxd-sh/virtax` tag `v0.1.30`.
- [`diffstat.txt`](diffstat.txt) — Per-file diff summary (`43 files changed, 2752 insertions(+), 39 deletions(-)`).
- [`run_f94a_pg.py`](harness/run_f94a_pg.py) — Live harness for the 10x unmodified PostgreSQL 15 + `psql` eBPF `ReadyForQuery('T')` capture, hold-vs-inject proof, and 4-way same-IP fork.
- [`run_f94bc.py`](harness/run_f94bc.py) — Live harness for the unmodified Redis 7 wire-frame counterfactual, unmodified etcd v3.5.17 zero-VXLAN + eBPF partition proof, and 700 ms burst telemetry test.
