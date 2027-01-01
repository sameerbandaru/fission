# Virtax 0.1.21 Platform Observations

Empirical observations recorded while running FISSION live proofs on a single-server
Virtax 0.1.21 cluster (`build 8c7846ee18fee6db`, Ubuntu 24.04.5, kernel `6.18.0-boxd6`,
16 vCPU / 31.4 GiB RAM / 48 GiB local pool file).

## 1. Static `cluster.totals.memoryUsed` during 0 → 18 VM scaling

- **Evidence:** [`docs/evidence/F56-live-virtax-cow-scaling.json`](evidence/F56-live-virtax-cow-scaling.json),
  [`docs/evidence/F49-live-virtax-cow.json`](evidence/F49-live-virtax-cow.json)
- **Observation:** During F56 (`baseline` → 2 → 4 → 6 → 8 → 10 → 12 → 14 → 16 → 18 live VMs
  plus a 73.2 MiB PostgreSQL bulk table write + `CHECKPOINT`), `cluster.totals.memoryUsed`
  remained exactly **`3,513,630,720` bytes** on every sample, then jumped to
  **`4,645,531,648` bytes** only **after** cleanup completed.
- **Contrast with Linux host accounting:** On the same samples, `/proc/meminfo` `MemAvailable`
  tracked real per-branch physical memory consumption smoothly (~70–87 MiB per added 2-VM
  branch, vs 1,024 MiB logical RAM, plus ~314.6 MiB after the 73.2 MiB bulk write + cache).
- **Root cause (source-verified in `boxd-sh/virtax` `v0.1.30`):** Worker memory reporting reads `/proc/meminfo` correctly, but only on a fixed 10-second timer (`measure::EVERY = Duration::from_secs(10)` in `worker/bin/src/measure.rs`). See [`docs/virtax-telemetry-finding.md`](virtax-telemetry-finding.md) for the full 60-VM wave table and upstream improvement note.
- **Reproduction:** `node scripts/live_cow_f56.mjs`

## 2. Clean CoW storage accounting in `cluster.totals.poolUsed`

- **Observation:** Unlike `memoryUsed`, `poolUsed` tracked storage allocations synchronously
  and accurately:
  - Exactly **+134,217,728 bytes (+128 MiB = 64 MiB/disk)** for every added restored 2-VM branch
    (`branches 2–8`).
  - Exactly **+201,326,592 bytes (+192 MiB = 64 MiB/disk)** for every added restored 3-VM branch
    (F49).
  - Returned to exactly **`0` bytes** immediately after reverse-order teardown.

## 3. Restore latency flatness under scaling

- Cold 2-VM pair boot: **26.37 s**.
- Sequential restored 2-VM pair boot across branches 1 → 8 (up to 18 live VMs):
  **1.50 s – 1.83 s** with no measurable degradation as branch count grew.

## 4. `VIRTAX_API` format strictness

- Passing a scheme or port (`http://10.45.225.97:7400` or `10.45.225.97:7400`) fails DNS lookup
  in both `vx` CLI and `virtax` Node SDK; the expected format is the bare IP/hostname
  (`10.45.225.97`).

## 5. High-density wave inflection at 25 → 29 simultaneous microVMs (F63)

- **Evidence:** [`docs/evidence/F63-live-virtax-density.json`](evidence/F63-live-virtax-density.json),
  [`docs/evidence/F63-density-stress.svg`](evidence/F63-density-stress.svg)
- **Observation:** Restoring 64 PostgreSQL 15 microVMs (256 MiB logical each, 65 live total)
  from one base point in concurrent waves of 4 succeeded **64/64** with `balance=1000`,
  `p50=4.09 s`, `p95=5.53 s`, `p99=5.99 s`, and `9.46 s` full teardown back to `poolUsed=0`.
- **Inflection:** Waves 1–6 (5 → 25 VMs) ran in **`1.77–2.21 s`** (~39 MiB real Linux RAM/VM).
  At **Wave 7 (25 → 29 VMs)** wave latency jumped **`2.7×`** to **`5.99 s`** (then settled at
  **`4.19–4.98 s`**) and real Linux RAM jumped to **`~62–66 MiB/VM`**, while Virtax `poolUsed`
  stayed dead-linear at exact **`+64 MiB/disk`**.
- **Likely cause:** Host vCPU overcommit / KVM thread scheduling contention around ~25 active
  PostgreSQL microVMs on a 16-vCPU single worker (zero failures, graceful slowdown).
