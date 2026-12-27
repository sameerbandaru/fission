# 07 / Video demo script (≤ 180 seconds)

**Goal** — In under three minutes, show the single-VM Virtax baseline, what FISSION adds, one live run from both clients, the three outcomes, one failure drill, cleanup against inventory, and the limits.

**Live evidence this script mirrors:** `docs/evidence/F10-live-probe-2026-12-26.json`, `docs/evidence/F29-live-cli-debit100-report.json`, `docs/evidence/F29-live-web-debit125-report.json`, `docs/evidence/F30-drill-partial-capture-report.json` (filename: `F30-drill-partial-capture-report.json`), `docs/evidence/F31-summary.json`.

**Rules for the recording**

- Use a disposable, authorized Virtax cluster and synthetic data only.
- Never show `VIRTAX_API_KEY`, the session secret, a relay ticket or a private key on screen. Do not paste the secret into a URL; keep the terminal where you export it off camera.
- Do not edit outputs. If a step fails, show the failure and the report; the failure drill is part of the story.
- The host bills while allocated. Delete the boxd machine after recording; removing guests alone does not stop billing.

## Before recording (not counted)

```sh
# Terminal 1: coordinator against a disposable live cluster
export VIRTAX_API=<virtax-api-host>
export VIRTAX_API_KEY=<operator-key>
export FISSION_IMAGE=<registry>/<repo>:<tag>
export FISSION_STORE=./fission-demo.db
export FISSION_REGISTRY_CREDENTIAL=<credential-id-or-name>
export FISSION_EVIDENCE_SOURCE=live-virtax
export FISSION_PORT=7800
export FISSION_SECRET=<random-session-secret>
node scripts/run_service.mjs
# -> {"url":"http://127.0.0.1:7800","secret":"…","store":"./fission-demo.db","image":"…"}

# Terminal 2: CLI environment
export FISSION_URL=http://127.0.0.1:7800
export FISSION_SECRET=<secret from the startup line>

# Baseline inventory before any run
node scripts/inventory.mjs snapshot baseline.json

# Browser: open the service URL (console) in a second tab
```

Keep a second terminal or pre-started service with `FISSION_CAPTURE_FAIL_AT=after-point-db` ready for the drill, or restart the service during the cut.

## Timed script

| Time | On screen | Narration |
|---|---|---|
| **0:00–0:12** | Title card: **FISSION — fork an open PostgreSQL transaction on Virtax**. Subtitle: source balance 1,000, uncommitted debit 100. | "This is FISSION. A two-guest Virtax application holds an uncommitted debit. We fork it while the transaction stays open, and give three children three different endings." |
| **0:12–0:30** | Slide: upstream Virtax `forkAll` (one VM) vs FISSION (app + PostgreSQL, barrier relay, reciprocal receipts, isolated children). | "The upstream Virtax fork example restores one machine. FISSION keeps two machines agreeing on one live TCP session across the cut. A cooperative barrier drains both directions and records reciprocal byte counts; each child then gets its own network and boot copies." |
| **0:30–0:45** | Architecture diagram (README). Highlight: single coordinator, SQLite journal, CLI and console on one API, two guests per pair on egress-off networks. | "One local coordinator owns all side effects and journals every step in SQLite. The CLI and the web console drive the same API and the same run." |
| **0:45–1:05** | Terminal: `init` then `inspect`. Cut to console **Source evidence**: inside transaction **900**, independent observer **1,000**. | "We initialize a run with debit 100. The app debits 100 and holds the transaction open, so inside it reads 900. The observer on the database guest still reads 1,000." |
| **1:05–1:25** | Terminal: `capture`. Cut to console **Capture** panel: two guest receipts, DB point then app point, source VM → point → boot disk mapping, source-resumed timing. | "Capture arms both relays at one epoch, seals them and drains both directions. The receipts are reciprocal: app sent 453, received 910; db sent 910, received 453. DB is captured, then app. The source reconnects with a fresh ticket, and its proof must match before the checkpoint is ready." |
| **1:25–1:45** | Terminal: `fork --copies 3`. Console **Fork** panel: three branches, each with its own network, two boot disks, two child VMs and matched proof. | "Fork creates three children. Each pair gets a new private network with egress disabled, fresh writable boot copies and a fresh relay ticket. Before a child can decide, its proof must match the source: app PID, memory nonce, backend PID, XID 727, temporary UUID and balance." |
| **1:45–2:15** | Terminal: three `decide` commands, then `verify`. Console **Compare** panel: source 1,000; A 900; B 1,000; C 700. | "Three endings from one cut. A commits: 900. B rolls back: 1,000. C debits another 200 and commits: 700. Verify rechecks the source and every sibling: the source is still open at 1,000. With debit 125 the same run gives 875, 1,000 and 675." |
| **2:15–2:38** | Terminal with the `after-point-db` service: `init drill`, `capture drill`, `report drill`. Console/report shows failed capture, aborted checkpoint, source resumed, no branches, `checkpoint.1.mapping` listed as unknown. | "What if capture fails after the database point? The capture aborts. No partial group is published. The source resumes and is verified before the orphan point is removed. The report marks the missing mapping as unknown instead of guessing." |
| **2:38–2:50** | Terminal: `report payments`, `destroy payments --confirm payments`, `inventory check baseline.json` → `match: true`. | "Teardown removes owned resources in reverse dependency order — child VMs, disks, networks, points, then the source. The inventory check matches the baseline. Removing guests does not stop host billing; delete the boxd machine to release it." |
| **2:50–3:00** | Limits card: one synchronous session; one boot disk per guest; egress-off private networks; single local coordinator; relay ticket is not encryption; continuity, not production failover. | "FISSION supports one synchronous session, one boot disk per guest, egress-off private networks and one local coordinator. The relay ticket prevents mis-wiring, not eavesdropping. It proves continuity; it is not a production replica." |

**Total: 180 seconds.** Keep the last card up while the video ends.

## Exact commands and expected output

### 0:45–1:05 · Init and inspect

```sh
node server/cli/cli.mjs init payments --debit 100 --image <image> --cluster <build>
node server/cli/cli.mjs inspect payments
```

Expected:

- `run payments phase source revision 0`
- `checkpoint none`, `branches none`
- In the console **Source evidence**: application inside transaction **900**, independent observer **1,000**.
- Proof fields to point at: `appPid 1`, `nonce <fresh 32-hex>`, `backendPid <pid>`, `xid "727"`, `tempUuid <uuid>`, `balance 900`.

### 1:05–1:25 · Capture

```sh
node server/cli/cli.mjs capture payments --name before-commit
```

Expected:

- Operation accepted, then succeeded; checkpoint epoch 1 status `ready`.
- Receipts are reciprocal, e.g. app `{epoch 1, generation 1, sent 453, received 910}` and db `{sent 910, received 453}` in the recorded service runs. The F10 probe recorded 333/696. Values vary with query timing; point at **reciprocity**, not the absolute numbers.
- Mapping: `app` and `db` each have `point`, `sourceVm`, `disk` (the point's boot disk), `of`.
- Source resumed timing sample (F31 median 3.25 s).

### 1:25–1:45 · Fork

```sh
node server/cli/cli.mjs fork before-commit --copies 3 --run payments
```

Expected:

- Three branches (`br-<fork-request-id>-1`, `-2`, `-3`).
- Each branch has a distinct `network`, two child `vms`, two child `disks`, the two checkpoint `points`, and a `matchedProof` identical to the checkpoint `sourceProof`.
- Point at: independent boot disks, distinct networks per branch, egress disabled, proof match before any decision.

### 1:45–2:15 · Decide and verify

```sh
node server/cli/cli.mjs decide A commit --run payments
node server/cli/cli.mjs decide B rollback --run payments
node server/cli/cli.mjs decide C extra --run payments
node server/cli/cli.mjs verify payments
```

Expected for debit 100:

| Environment | Action | Observer balance |
|---|---|---:|
| Source | Transaction stays open | 1,000 |
| A | Commit | 900 |
| B | Rollback | 1,000 |
| C | Extra debit 200 + commit | 700 |

For debit 125: source 1,000, A **875**, B **1,000**, C **675**.

`verify` prints `run payments phase ready revision 6 consistent true` with each branch `state decided`, its `decision`, `finalObserver` and `proofMatchesSource true`. Exit code `0`.

### 2:15–2:38 · Failure drill (partial capture)

Start a service with `FISSION_CAPTURE_FAIL_AT=after-point-db` (all 18 injection points are listed in `server/operations/capture.mjs`), then:

```sh
node server/cli/cli.mjs init drill --debit 100 --image <image> --cluster <build>
node server/cli/cli.mjs capture drill --name bad-capture
node server/cli/cli.mjs report drill
```

Expected (matches `docs/evidence/F30-drill-partial-capture-report.json`):

- Capture operation state `failed`, error `injected failure: after-point-db`.
- Checkpoint epoch 1 status `aborted`, `publicationTime: null`, `mapping: null`; no branches.
- Event order shows `point.requested` for DB, `capture.failed`, `source.resumed` with the original proof, `capture.aborted` with `resumed: true`.
- The DB point is removed in the resource list; source observer remains 1,000.
- Report `unknowns` includes `checkpoint.1.mapping`, `timings.branch`, `timings.restored-query`, `inventory.after`, `inventory.diff` — missing values stay unknown.

### 2:38–2:50 · Report, teardown and inventory

```sh
node server/cli/cli.mjs report payments
node server/cli/cli.mjs destroy payments --confirm payments
node scripts/inventory.mjs check baseline.json
```

Expected:

- Report: `redacted true`, `evidenceSource live-virtax`, run revision, checkpoints/branches/operations/events/resources counts, branch outcomes 900/1000/700, no secret or ticket.
- Destroy: operation `succeeded`; resources removed in reverse order (child VMs, disks, networks, points, then source).
- Inventory check: `match: true` with empty `added`/`removed` lists for machines, disks, networks and points.
- Then delete the boxd machine (outside the recording) to stop host billing; removing guests does not.

### 2:50–3:00 · Closing limits

State these limits on the card and in the narration:

- One synchronous session; one boot disk per guest; no async traffic or extra writers.
- Private networks with egress disabled; loopback-only coordinator and console.
- Single local SQLite journal on one host; no migration or failover.
- Relay ticket prevents mis-wiring, not eavesdropping.
- The claim is **session continuity**, not speedup: restored readiness was faster than cold in the F31 samples, but the point is that the child retains the original nonce, XID and temporary table.

## Optional alternate take: debit 125 in the web console

If showing the console path instead of the CLI for the decisions, enter debit **125** in the console **Source** form, then capture, fork three, and confirm A commit / B rollback / C extra. Expected observer readings: source **1,000**, A **875**, B **1,000**, C **675**. This mirrors `docs/evidence/F29-live-web-debit125-report.json`.
