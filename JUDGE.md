# Two minutes with FISSION

[2:43 voiced demo (MP4)](docs/F35-demo.mp4) · [Virtax `v0.1.30` core fork](virtax-fork/README.md) · [Interactive replay](https://sameerbandaru.github.io/fission/) · [Architecture](README.md#architecture)

## 0:00 · Verify everything offline

```sh
npm run judge
```

Node 22+, npm and Python 3.11+ (`python`). **No install, credentials or cloud spend.** Expect **250/250** FISSION + F94 checks, **88/88** Raftiverse checks, **18** Node negative tamper tests (`verify_f92.test.mjs` + `verify_f94.test.mjs`), **11** Python negative tamper tests (`test_verify_all.py`), and a non-mutating explorer consistency check.

## 0:20 · Inside Virtax `v0.1.30` (`rules 17`)

We forked [`boxd-sh/virtax`](https://github.com/boxd-sh/virtax) `v0.1.30` ([reproducible patch](virtax-fork/virtax-v0.1.30-fission-rules17.patch), **43 files, +2,752/−39**, applies cleanly with `git apply --check`, re-applied and diffstat-checked against upstream `v0.1.30` in CI, **`1,269/1,269`** `virtax-cluster` unit & invariant tests passing in [`F94-D-rust-tests.txt`](docs/evidence/F94-D-rust-tests.txt)):

1. **Native scoped same-IP private networks (`Extern::Isolated { vni }`, `rules 17`):** routes each forked cluster in its own VNI inside Virtax's `VIRTAX_SNETS`/`VIRTAX_STAPS` eBPF maps with no BGP/EVPN fabric (`Reach::Anywhere`). `guest/init` sees `same_link == true`, preserving every open TCP socket on pure `eth0` with zero VXLAN, zero guest NAT, and zero guest changes.
2. **Worker-owned atomic `CaptureGroup` (`rules 17`):** one Raft change creates all member points together, settles `ready` atomically in `settle_points`, and cascades failure in `fail_point`. A worker rendezvous barrier (`worker/bin/src/work/group_cut.rs`) proves `max(stilled_at_us) < min(resumed_at_us)` and carries an RAII drop guard so caller `kill -9` never strands a paused VM.
3. **Kernel eBPF Chandy-Lamport capture, `AF_PACKET` injection & link faults (`worker/ebpf/src/cut.rs`, `worker/network/src/cut.rs`):** `VIRTAX_CUT_GATES` + `VIRTAX_CUT_RING` (1 MiB `RingBuf`) intercept TCP payload signatures leaving a VM tap and freeze the network atomically; `AF_PACKET` injection finalizes RFC 1071 IPv4/TCP checksums (for `virtio-net` `CHECKSUM_PARTIAL` offload); `VIRTAX_LINK_FAULTS` drops asymmetric links in eBPF with zero guest `iptables`.
4. **Burst memory telemetry fix (`worker/bin/src/measure.rs`):** wakes sampling on VM lifecycle transitions, reporting `+685.17 MiB` across 6 forked VMs within **`700 ms`** instead of 10 s.

## 0:50 · Live unmodified PostgreSQL 15 + `psql` (10/10 trials)

In [`F94-A-live-ebpf-pg15-10x.json`](docs/evidence/F94-A-live-ebpf-pg15-10x.json) (zero custom relay, zero VXLAN):

- `app-a` debits 100 from 1,000; `app-b` blocks on the row lock for `-300`; `app-a` runs `SELECT balance`.
- `VIRTAX_CUT_GATES` matches trailing **`5a0000000554`** (`ReadyForQuery('T')`) leaving `db`'s tap (`133 B` Ethernet / `67 B` TCP payload, SHA-256 `afc9de5f…`), holds it in `VIRTAX_CUT_RING`, and pauses all 3 VMs simultaneously (**10/10** `strict_overlap=true`, median **20.31 ms**, range **16.34–34.39 ms**).
- **Hold-vs-inject proof (2/2):** with `VIRTAX_LINK_FAULTS` dropping 6 TCP retransmits per proof (12 total across 2/2 proofs) from `db → app-a`, forked `app-a` stays blocked at `41|725` until `vx group inject` writes that single checksum-finalized raw frame via `AF_PACKET` → `app-a` immediately outputs **`900`** and commits to **`600`**.
- **10/10 divergent identical-IP forks:** `600 / 700 / 900`, `same_psql_pid=true`, source untouched at **`1,000`**.
- **Caller `SIGKILL` (`-9`) mid-cut:** worker aborts cleanly after timeout, clears the eBPF gate, leaves **3/3** VMs running and responsive, and marks **0/3** points ready.

## 1:25 · Live unmodified Redis 7 + etcd 3.5.17 (zero VXLAN, zero `iptables`)

In [`F94-BC-live-ebpf-redis-etcd.json`](docs/evidence/F94-BC-live-ebpf-redis-etcd.json):

- **Redis 7 in-flight wire counterfactual:** eBPF captures one live 58-byte RESP replication frame (`*3\r\n$3\r\nSET\r\n$13\r\nwire:critical\r\n$18\r\ncaptured-in-flight\r\n`, `13.91 ms` overlap, `same_pids=true`, `same_tcp_sockets=true`). Fork A (`deliver` + `machine stop --force`) → **`captured-in-flight`** (survived). Fork B (`drop` + `5` eBPF-dropped packets + power-cut) → **`""`** (lost).
- **etcd 3.5.17 zero-VXLAN + eBPF leader partition:** all **28 established peer TCP sockets** survive on pure `eth0` (`20.76 ms` overlap, live pre-fork `etcdctl watch` diverges), and `VIRTAX_LINK_FAULTS` drops **71** Raft packets to isolate leader `e2` (term `2 → 3`, stale `--consistency=s` vs rejected `--consistency=l`).
- Prior stock `v0.1.21` evidence remains verified alongside: [Redis 3-policy showdown](raftiverse/evidence-showdown-live.json), [60 VXLAN restores](raftiverse/README.md), [21 power cuts](raftiverse/evidence-powercut-matrix-live.json), [F92 12-VM relay run](docs/evidence/F92-live-virtax-framed.json) + [first failure](docs/evidence/F92-live-virtax-framed-failure.json), and [12,500 local Go Raft schedules](raftiverse/evidence-explore-12500.json).

## 1:50 · Try to disprove it

The [F94 verifier tests](scripts/verify_f94.test.mjs) falsify member pause overlap even while `strict_overlap` claims `true`, tamper with `hold_vs_inject` (`before_inject == 900`), contradict the Redis wire counterfactual, mismatch etcd's eBPF drop sum, and inject a Rust test failure — every altered copy is rejected alongside [F92](scripts/verify_f92.test.mjs) and [Raftiverse](raftiverse/test_verify_all.py) negative tests.

<details>
<summary>Run the local PostgreSQL protocol witness and trace the code</summary>

```sh
python -m pip install -r requirements.txt
python framed_witness.py
python -m unittest test_framed_witness -v
```

[Virtax fork patch](virtax-fork/virtax-v0.1.30-fission-rules17.patch) · [F94 verifier](scripts/verify_f94.mjs) · [F92 verifier](scripts/verify_f92.mjs) · [Raftiverse verifier](raftiverse/verify_all.py) · [Native Virtax audit](docs/virtax-native-audit.md) · [Live prerequisites](README.md#run-live)

</details>
