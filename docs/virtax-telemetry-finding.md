# Virtax `cluster.totals.memoryUsed` Burst-Blindness Finding (`v0.1.21` → `v0.1.30`)

## Summary

During Raftiverse's 60-VM live Copy-on-Write (CoW) scaling benchmark on **Virtax 0.1.21** (`build 8c7846ee18fee6db`, [evidence-mega-live.json](../raftiverse/evidence-mega-live.json)), `cluster.totals().memoryUsed` reported the **exact same byte count (`5,046,730,752` B)** across all 7 waves (`4 → 60` live microVMs, `15,360 MiB` logical RAM), while `/proc/meminfo` (`MemTotal - MemAvailable`) on the same host climbed **`+1,005.8 MiB`** (`626.7 MiB → 1,632.5 MiB`).

## Root Cause (Verified in `boxd-sh/virtax` `v0.1.30` Source)

Inspecting upstream `boxd-sh/virtax` (`v0.1.30`, released `2027-01-01`):

1. `control/bin/src/cluster.rs` sums `member.memory_in_use` across workers to compute `totals.memory_used`.
2. `worker/bin/src/measure.rs` computes `memory_in_use` correctly from `/proc/meminfo` (`MemTotal - MemAvailable`), **but only polls on a fixed 10-second timer**:
   ```rust
   pub const EVERY: Duration = Duration::from_secs(10);
   ```
3. All 6 scaling waves in `evidence-mega-live.json` finished in **`8.26 s` total** (`1090.8 + 1261.62 + 1359.84 + 1284.09 + 1607.94 + 1658.25 = 8262.54 ms`) — **shorter than `measure::EVERY` (`10 s`)**.

## Impact

- Rapid fork storms (e.g., launching 15 × 4-VM consensus clusters in `< 9 s`) complete with **zero visible change** in `cluster.totals().memoryUsed`, `nodes().list()[].memoryInUse`, or placement feedback until the next 10-second tick.
- `poolUsed` updates synchronously (`1,856 → 5,440 MiB`, exact `+64 MiB/disk`), so disk telemetry reflects the burst immediately while RAM telemetry lags up to 10 s.
- **Note:** This is a **10 s sampling cadence limitation**, not a miscalculation of `/proc/meminfo`. We did not file a duplicate or sensationalized bug issue on `boxd-sh/virtax` (there are no open `memoryUsed` issues on `v0.1.30`); this note serves as an accurate engineering observation and reproducible reference.

## Exact Measured Table (`runId: rvm-58eeab`)

| Wave | Live VMs | Logical RAM | Real Host RAM (`MemAvailable`) | `poolUsed` | `cluster.totals.memoryUsed` | Wave Duration |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 4 | 1,024 MiB | 626.7 MiB | 1,856 MiB | `5,046,730,752` B | 0 ms |
| 1 | 12 | 3,072 MiB | 749.7 MiB | 2,368 MiB | `5,046,730,752` B | 1,090.80 ms |
| 2 | 20 | 5,120 MiB | 915.9 MiB | 2,880 MiB | `5,046,730,752` B | 1,261.62 ms |
| 3 | 28 | 7,168 MiB | 1,093.4 MiB | 3,392 MiB | `5,046,730,752` B | 1,359.84 ms |
| 4 | 36 | 9,216 MiB | 1,233.7 MiB | 3,904 MiB | `5,046,730,752` B | 1,284.09 ms |
| 5 | 48 | 12,288 MiB | 1,449.3 MiB | 4,672 MiB | `5,046,730,752` B | 1,607.94 ms |
| 6 | 60 | 15,360 MiB | 1,632.5 MiB | 5,440 MiB | `5,046,730,752` B | 1,658.25 ms |

## Suggested Upstream Improvement

Sample/push `memory_in_use` on machine lifecycle events (or coalesce at e.g. 1–2 s during active starts/forks) in addition to the 10 s idle timer, and/or document the 10 s staleness window on `Totals.memoryUsed` in the SDK JSDoc.

## Reproduce

Run `node raftiverse/live_mega_campaign.mjs` on an authorized Virtax host with `VIRTAX_API` and `VIRTAX_API_KEY`, or inspect the recorded JSON at [raftiverse/evidence-mega-live.json](../raftiverse/evidence-mega-live.json).
