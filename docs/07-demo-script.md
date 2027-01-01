# 07 / Video demo script (≤ 180 seconds)

## Headline Script — Raftiverse (use this for F35 submission)

**Live site:** `https://sameerbandaru.github.io/fission/` (no install, 8 tabs, all recorded from Virtax 0.1.21 with `poolUsed after = 0 B`).

| Time | On screen | Narration |
|---|---|---|
| **0:00–0:20** | GitHub Pages **Overview** tab: title + 6 KPI cards + inline architecture SVG. | "Raftiverse runs unmodified etcd, Redis 7, and NATS JetStream clusters over a reusable kernel VXLAN mesh on stock Virtax. Every fork keeps the exact same PIDs and open kernel TCP sockets with zero restarts." |
| **0:20–0:55** | Click the **Interactive 2³ Power-Cut Matrix** presets (`1 node` → `2 nodes (quorum loss)` → `All 3 down`). | "From one zero-restart cut per engine, we power-cut all 7 non-empty node subsets — 21 live Virtax worlds. etcd and NATS R3 survive every 1-node cut and block writes on every 2-node cut; Redis with WAIT 2 promotes cleanly even down to 1 survivor." |
| **0:55–1:30** | Scroll to **Find → Shrink → Fix** trace pills (`4 → 1` step, `RED → GREEN`). | "Our delta debugger runs live Virtax forks to shrink noisy faults down to the minimal reproducer, then replays it against the fixed config — etcd `--pre-vote=true` drops term churn from +2 to +0, and Redis `min-replicas-to-write 1` rejects with NOREPLICAS before ACK." |
| **1:30–2:05** | Click **Virtax Native APIs (11/11)** tab. | "Beyond capture and fork, we proved 11 native `docs.virtax.dev` primitives live on unmodified etcd: 13 ms hypervisor pause-capture, 3-VM hibernate in 434 ms and wake in 217 ms keeping TCP sockets open, direct gRPC tunnel into an egress-off VM, machine.fs, hot-plug CoW block copy, +128 MiB live RAM hot-plug, dynamic egress rules, keep/join exec, events.watch, and labels." |
| **2:05–2:35** | Click **Depth-2 YAML Runner** + **Charts · 60-VM · 12,500** (`scaling.svg` + `cold-vs-warm.svg`). | "Declarative YAML specs run recursive depth-2 trees straight through `cli.mjs`, and 60 simultaneous microVMs share RAM 9.41× over real Linux MemAvailable." |
| **2:35–2:55** | Terminal: `node raftiverse/cli.mjs status` + `node raftiverse/cli.mjs verify` (`13/13` + `88/88`). | "Everything verifies offline with zero cloud spend: 88/88 Raftiverse checks, 236/236 baseline checks, green CI on ubuntu-latest, and poolUsed back to zero." |

---

## Earlier Phase 7 Baseline Script (PostgreSQL framed contention — retained for history)

**Goal** — In under three minutes, show FISSION's strongest claim: a genuine PostgreSQL response frame is held while another transaction waits on a row lock, then three isolated child universes receive it exactly once and resolve to 600 / 700 / 900 while the source stays blocked at 1,000. Show the live F92 evidence, one reproducible local check, isolation/cleanup, and the limits.

**Evidence this script mirrors:** `docs/evidence/F92-live-virtax-framed.json`, `docs/evidence/F86-local-witness.json`, `docs/evidence/F91-local-framed.json`, `docs/evidence/F85-live-virtax-coordinator.json`, `docs/evidence/F10-live-probe-2026-12-26.json`.

**Rules for the recording**

- Use a disposable, authorized Virtax cluster and synthetic data only for live steps. Local steps need no cloud spend.
- Never show `VIRTAX_API_KEY`, `BOXD_API_KEY`, the session secret, a relay ticket, a registry credential or a private key on screen. Keep terminals with secrets off camera.
- Do not edit outputs or replay old output as if live. If a step fails, show the failure and the report.
- The host bills while running. Hibernate or delete the boxd machine after recording; removing guests alone does not stop billing.

## Option A — live recording (needs authorization)

```sh
# On the host with the authorized Phase 7 image built and pushed
export VIRTAX_API=<virtax-api-host>
export VIRTAX_API_KEY=<operator-key>
export FISSION_PHASE7_IMAGE=<registry>/<repo>:f92-framed
export FISSION_REGISTRY_CREDENTIAL=<credential-id-or-name>
export FISSION_F92_AUTHORIZED=1
node scripts/live_framed_f92.mjs --dry-run --run-id framed-live
node scripts/live_framed_f92.mjs --run-id framed-live --confirm-live framed-live
```

The runner refuses missing authorization/env, a non-empty baseline or an existing evidence path. It writes `docs/evidence/F92-live-virtax-framed.json` on success and a new `-failure.json` on failure.

## Option B — local recording (no cloud spend)

```sh
npm ci
python -m pip install -r requirements.txt
python -m unittest test_framed_witness -v     # ~20 s: real PostgreSQL held-frame witness
npm run verify:evidence                        # 236/236 evidence checks
```

`npm run test:framed` runs the full local coordinator workflow (3 clean runs + capture-fault + quarantine, real PostgreSQL, simulated VM resources); it takes a few minutes, so record its completed output or show a short clip of the run.

## Timed script

| Time | On screen | Narration |
|---|---|---|
| **0:00–0:18** | Title card: **FISSION — branch a blocked PostgreSQL transaction on Virtax**. Subtitle: source 1,000 · app-a holds the row · app-b waits. | "This is FISSION. A live PostgreSQL application has two sessions: app-a holds a row lock after debiting 100, and app-b is blocked trying to debit 300. FISSION cuts this state across cooperating Virtax microVMs and lets three children choose different futures while the source stays untouched." |
| **0:18–0:48** | Architecture slide: db + app-a + app-b in one private network; a genuine `ReadyForQuery(T)` response on `db → app-a` is staged before local delivery; app-b's wait edge is proven with `pg_blocking_pids`. | "The hard part is not copying one VM. Two independent captures can split a TCP message or strand a lock wait. FISSION uses a framed relay: it holds one genuine final ReadyForQuery(T) frame before it reaches app-a's client, while app-b's backend is provably waiting on app-a's row lock. Four endpoint receipts must satisfy K ≤ D ≤ S, with one retained sender frame and one matching staged copy on db → app-a." |
| **0:48–1:28** | Open `docs/evidence/F92-live-virtax-framed.json` or a summary card: 12 running VMs, 4 networks, 3 points, held frame seq 40 len 6, releases 4/4, observers 600/700/900, source 1,000 edge 1, isolation 8/8, cleanup match true. | "This is one authorized live run on Virtax 0.1.21: 12 running VMs, four isolated networks, three ready points. The held frame matched the sender's retained copy by sequence, length, digest and byte gap. The source released it once and read 900; each child verified staged state and released once. A committed to 600, B rolled back to 700, C cancelled B and committed A to 900. The source observer stayed 1,000 with its wait edge intact. Every cross-network probe was rejected, public exposure was zero, and teardown matched baseline with no unresolved IDs." |
| **1:28–2:05** | Terminal: `python -m unittest test_framed_witness -v` → 2 tests OK. Then `npm run verify:evidence` → 236/236. | "You can reproduce the core witness locally on real PostgreSQL with no cloud spend: the test holds a genuine ReadyForQuery(T) frame while app-b is blocked, releases it exactly once for 900, and rejects a frame that was already delivered. The evidence verifier checks all 236 claims, including the F92 live run and negative fixtures." |
| **2:05–2:35** | Terminal/console: show `npm run test:framed` summary (3 clean runs 600/700/900 + capture-fault + quarantine) and the CLI/console framed transport view. | "The shared coordinator drives the same workflow locally with real PostgreSQL and simulated VM resources: three clean runs, a capture fault that aborts without publication, and a quarantine case. The CLI, API and web console all expose the opt-in framed transport and show held-frame and release evidence without filling unknown values." |
| **2:35–2:50** | Code slide: `framed_transport.py` staged write/ACK ordering, `framed.mjs` receipt bounds, `framed-restore.mjs` release-once/quarantine, `framed-reconcile.mjs` ambiguity blocking. | "Fail-closed rules are in the code: delivery state advances only after a successful local write, duplicate releases are rejected, a lost ACK quarantines the child, and an ambiguous mutation blocks the branch instead of being retried." |
| **2:50–3:00** | Limits card: controlled complete frame, bounded workload, one local coordinator, one live demonstration (not repetition), relay ticket not encryption. | "Limits: the held frame is a controlled complete frame at a relay, not packets in physical transit; the workload is bounded to one synchronous session per app and one host; F92 is one live demonstration, not a repeatability claim. The relay ticket prevents cross-wiring, not eavesdropping." |

**Total: 180 seconds.** Keep the final limits card up while the video ends.

## Exact commands and expected output

### Local witness

```sh
python -m unittest test_framed_witness -v
```

Expected: `test_held_frame_witness_releases_once_while_waiter_stays_blocked` and `test_already_delivered_frame_is_rejected` pass. The witness reports held frame length 6, release count 1, duplicate release rejected, waiter still blocked, aligned offsets, observer 1,000.

### Evidence verifier

```sh
npm run verify:evidence
```

Expected: `{"totalChecks":236,"passed":236,"failed":0,"failures":[]}`.

### Local framed coordinator run

```sh
npm run test:framed
```

Expected: `F91 local framed clean run 1..3 [600,700,900]` and `F91 passed: 3 clean runs, capture fault and quarantine attempts, cleanup empty`.

### Live runner (only after separate authorization)

```sh
node scripts/live_framed_f92.mjs --dry-run --run-id framed-live
node scripts/live_framed_f92.mjs --run-id framed-live --confirm-live framed-live
```

Expected success line: `{"ok":true,"report":"docs/evidence/F92-live-virtax-framed.json","runId":"framed-live","decisions":[["a-commit-b-commit",600],["a-rollback-b-commit",700],["cancel-b-a-commit",900]],"cleanup":true}`.

After a live run: hibernate/delete the boxd host, record `boxd manage usage` spend and host state, and keep sanitized evidence only. Never overwrite historical evidence.
