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
- **Likely cause:** Worker memory reporting appears to update on a slow periodic cadence
  rather than reflecting synchronous point-in-time demand-paged RSS after machine start/stop.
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
