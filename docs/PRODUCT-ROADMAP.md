# FISSION · Post-Hackathon Product Roadmap

FISSION's hackathon release proves one core primitive live on Virtax 0.1.21: **counterfactual branching for live multi-VM systems** — preserving open PostgreSQL transactions, active lock graphs, app memory, recursive depth-2 trees, and framed TCP streams at ~35–43 MiB real RAM and 64 MiB CoW disk per VM.

This roadmap focuses on the single strongest commercial wedge: **Distributed CI / Failure-Matrix Lab for stateful services**, starting with payments and ledger teams.

## Wedge: `fission test --spec fission.yaml`

Every pull request against a stateful backend runs:

1. Boot the multi-service app + database on Virtax from [`examples/fission.yaml`](../examples/fission.yaml).
2. Drive the service to a critical mid-flight point (open payment tx, row lock held, ACK pending).
3. Capture one coordinated multi-VM checkpoint (parallel Virtax capture: ~167 ms in [F59](evidence/F59-live-virtax-parallel.json)).
4. Fork N isolated universes in parallel (~4.5 s for 4 pairs in [F59](evidence/F59-live-virtax-parallel.json)).
5. Inject failures (`disconnect-client`, `terminate-backend`, `drop-commit-response`, `competing-transaction`, `deadlock-cycle`).
6. Assert invariants via independent observers; fail CI on violations (like the live double-debit `800` caught in [F54](evidence/F54-live-virtax-explore.json)) and keep a shareable branch pointer for debugging.

## Phased architecture upgrades

### v0.2 · Unmodified applications (next)
- **Declarative manifest (`fission.yaml`):** Arbitrary directed service graphs (`web → api → worker → postgres`), explicit in-scope (captured) vs mocked/egress-blocked boundaries. See [`examples/fission.yaml`](../examples/fission.yaml).
- **Transparent proxy sidecar:** Replace opt-in Python relays (`relay.py`, `pg_framed_guest.py`) with a transparent protocol-aware sidecar supporting PostgreSQL wire protocol first, then HTTP/gRPC and Redis RESP — so unmodified apps get CRC32 framing, epoch barriers, and duplicate suppression automatically.
- **Unify Phase 2–4 into the main coordinator:** Bring multi-session lock-graph inspection, recursive checkpoint trees, framed channel state, and failure exploration into `server/coordinator.mjs`, the SQLite journal, and the web console.

### v0.3 · Hosted team platform & security
- **External control-plane metadata DB:** Migrate the single-file SQLite journal to managed PostgreSQL (e.g. Neon) strictly for *control-plane metadata* (multi-user teams, run history, PR comments, lineage indexes, audit logs) — while keeping guest workload DBs inside isolated Virtax networks.
- **Encrypted inter-VM relay:** Upgrade one-use hex relay tickets to mutual TLS (mTLS) per session.
- **CoW-aware placement & TTL GC:** Drive admission control from real host `/proc/meminfo` `MemAvailable` + `poolUsed` (see [virtax-observations.md](virtax-observations.md)) with automatic branch expiration and dependency-safe GC (`server/phase2/tree.mjs`).

### v0.4 · Ecosystem extensions
- **Live incident time-travel:** Capture a stuck staging/prod-replica cluster and hand engineers forked copies to test hotfixes against the live lock state.
- **Speculative schema migrations:** Run `ALTER TABLE` / backfills on forked live lock-contention branches before touching production.
- **Multi-service AI agent sandboxes:** Spawn N pre-warmed, stateful multi-VM sandboxes per agent task, score invariants, keep the winner, GC losers in ~4 s.

## Explicit non-goals

- General kernel-level deterministic replay across arbitrary unframed sockets.
- Replacing data-at-rest DB branching (Neon/PlanetScale) for pure schema preview workflows.
- Running guest workload databases outside Virtax private networks during checkpoint/fork proofs.
