# 09 / How FISSION Compares (vs Neon, Ephemeral Envs & Raw VM Snapshots)

A common first question from infrastructure engineers is: *"Isn't this just database branching like Neon, or VM snapshots?"*

No — they solve different layers of the state stack. This note documents the architectural differences honestly, using **only measured FISSION data** from [`docs/evidence/`](evidence/) (no unmeasured external latency claims).

## Capability matrix

| Capability | Cold ephemeral env | DB-at-rest branching (e.g. Neon / PlanetScale) | Single-VM snapshot (raw `machine.capture`) | **FISSION on Virtax** |
|---|---|---|---|---|
| Committed tables & schema | Fresh seed | ✅ Yes (CoW pages) | Single guest only | ✅ Yes (CoW disks, +64 MiB/disk measured) |
| In-flight / uncommitted SQL transaction | ❌ Lost | ❌ Lost (new session) | Only if app+DB share 1 VM | ✅ **Preserved across separate VMs** (XID, backend PID, temp UUID) |
| Active row locks & `pg_blocking_pids` wait graph | ❌ Lost | ❌ Lost | Single VM only | ✅ **Preserved across 3–4 VMs** ([F43](evidence/F43-live-virtax-contention.json), [F57](evidence/F57-live-virtax-deadlock.json)) |
| In-memory app state (PID, nonce, buffers) | ❌ New process | ❌ DB only | Single VM only | ✅ **Preserved on every app VM** |
| Cross-VM TCP session cut & re-link | ❌ N/A | ❌ N/A | ❌ Stranded socket ([F55](evidence/F55-live-virtax-negative.json)) | ✅ **Cooperative barrier + CRC32 framed replay** ([F58](evidence/F58-live-virtax-pg-framed.json)) |
| Divergent endings leaving source untouched | Manual re-run | ✅ Data only | Single VM only | ✅ **Yes (`600`/`700`/`900`, `40P01`, `800` vs `900`)** |
| Recursive execution trees (depth ≥ 2) | ❌ No | Data lineage only | Manual per VM | ✅ **Live depth-2 contention tree** ([F45](evidence/F45-live-virtax-recursive.json)) |
| Built-in failure matrix & invariant checks | Manual tests | Manual tests | ❌ No | ✅ **5-branch live explorer** ([F54](evidence/F54-live-virtax-explore.json)) |

## What FISSION actually measured live on Virtax 0.1.21

- **Restore latency:** `1.50–1.83 s` per 2-VM branch (flat across 1 → 8 branches, up to 18 simultaneous VMs) vs **`26.37 s`** cold boot ([F56](evidence/F56-live-virtax-cow-scaling.json)).
- **Parallelism:** `4.53×` faster capture (`758 ms → 167 ms`) and `2.44×` faster 4-pair concurrent restore storm (`11.05 s → 4.54 s`) ([F59](evidence/F59-live-virtax-parallel.json)).
- **Copy-on-write efficiency:** `+128 MiB` Virtax `poolUsed` (`64 MiB/disk`) and `~70–87 MiB` real Linux `MemAvailable` per added 2-VM branch (1,024 MiB logical RAM) ([F56](evidence/F56-live-virtax-cow-scaling.json)).
- **Why barriers are required:** An uncoordinated raw Virtax capture without FISSION's relay rebind failed SQL execution (`inspectFailed=true`, `commitFailed=true`, `exit=128`), and a tampered byte count failed closed with `0` points created ([F55](evidence/F55-live-virtax-negative.json)).

## Where Neon fits post-hackathon (not inside guest VMs)

Putting the guest workload database on Neon would break `egress: false` isolation and defeat live transaction/lock-graph capture. Where managed Postgres like Neon **does** fit in a post-hackathon SaaS version of FISSION is:

1. **External control-plane metadata database** — replacing single-file SQLite (`server/store/store.mjs`) for multi-user run history, PR failure-matrix results, checkpoint lineage trees, and audit logs.
2. **Optional seed layer** — branching a realistic dataset at rest and loading it into Virtax guests before FISSION forks the *live* compute, lock, and network state.

See [PRODUCT-ROADMAP.md](PRODUCT-ROADMAP.md) for the full v0.2 expansion plan.
