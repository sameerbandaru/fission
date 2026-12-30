# Phase 5 · Finding duplicate payments

The earlier runner executes a supplied scenario. The [search engine](../server/discovery/search.mjs) generates schedules, stops at the first broken payment invariant, removes optional steps one at a time, repeats the reduced case and tests other policies within the same trial budget.

## What failed

One logical payment of 100 should leave exactly one committed effect and 900 in the account. Both disconnects give the application the same psycopg OperationalError. An independent SQL observer waits for the original backend to exit and records state before allowing a new connection.

| Disconnect | Before recovery | Blind retry | Unique key checked | Read marker then check key |
|---|---:|---:|---:|---:|
| COMMIT withheld | 1000 | 900 | 900 | 900 |
| COMMIT reply withheld | 900 | **800** | 900 | 900 |

The [ten local trials](evidence/F72-local-discovery.json) show two distinct transaction IDs for one payment key after the lost reply. The blind client ignores whether its marker insert won. The other clients check it in the same transaction as the debit. This is an intentionally faulty synthetic payment client. The finding concerns its recovery logic.

## Reproduce locally

Use Node 22+, Python 3.11+ with the repository requirements, and PostgreSQL 15+ with `pg_ctl` and `initdb` on PATH. Run as a regular user with loopback ports 7811 and 7812 free. Use an active virtual environment or set FISSION_PYTHON to the interpreter path. Run one experiment at a time.

```sh
npm ci
python -m pip install -r requirements.txt
npm run explore -- --budget 12 --report trial.json --witness case.json
npm run explore -- --replay docs/evidence/F74-local-witness.json
npm run explore -- --policy keyed --budget 15
npm run explore -- --debit 125 --policy reconcile --fault request-loss --fault response-loss
npm run verify:evidence
```

The first two exploration commands should exit 1. Output files must be new. The [witness](evidence/F74-local-witness.json) contains inputs and the expected failure class. Replay starts a fresh experiment. It does not reproduce OS timing or restore a previous machine by ID.

| Exit | Meaning |
|---|---|
| 0 | BOUNDED. No violation in the trials run. |
| 1 | VIOLATED. Inspect the witness, reproduced flag and comparisons. |
| 2 | Invalid invocation, setup failure or inconclusive evidence, including cleanup errors. |
| 3 | REPLAY_DIVERGED. The expected failure changed or disappeared. |

The grammar uses zero, one or both of read and savepoint in either order, then one normal COMMIT or one disconnect. That gives 15 schedules. The budget counts every attempt including reduction and comparisons. A small budget can leave reproduction untested and comparisons incomplete. Reduction preserves the failure class without claiming global minimality. A bounded result says nothing about concurrent clients, arbitrary SQL, pipelining or repeated disconnects.

## Evidence boundaries

- **Local PostgreSQL** uses fresh schemas inside a temporary cluster. The guest pair seals and replaces its relay connection before each trial. The [gate](../commit_gate.py) accepts only a simple COMMIT and checks CommandComplete and idle ReadyForQuery before suppressing the reply. No application SQL is replayed by the relay.
- **Linux containers** exercise separate application and database roles. The image check covers blind retry at both cuts and keyed retry at response loss. It requires Docker and uses synthetic data.
- **Virtax SDK test server** uses synthetic guest replies. The [driver test](../server/discovery/search.test.mjs) checks source point reuse, independent child networks, rejection of changed memory proof before a decision and cleanup.
- **Live Virtax** passed discovery and replay on 28 December 2026. Run `npm run verify:evidence` to check the recorded histories offline.

## F76 live results

On Virtax 0.1.21 build `8c7846ee18fee6db`, the [discovery run](evidence/F76-live-discovery.json) used ten child pairs in sequence. It reduced read → savepoint → response-loss to [response-loss alone](evidence/F76-live-witness.json). The first failure recorded payment-1 under XIDs 729 and 731. A [fresh run](evidence/F76-live-replay.json) used six child pairs and a new source nonce, temporary UUID and pair of points. Both runs reproduced 800 under blind retry and 900 under both corrected policies at both cuts. Each trial verified the original session proof, 900 inside the source transaction and 1000 in its independent observer.

The [baseline](evidence/F76-live-baseline.json) was empty. Snapshots during [discovery](evidence/F76-live-active.json) and [replay](evidence/F76-live-replay-active.json) show four running VMs, two pair networks and two ready points. The [first teardown](evidence/F76-live-discovery-after.json) and [second teardown](evidence/F76-live-replay-after.json) each show zero machines, disks, networks, points and pool bytes in use.

The private image tag was `f76-discovery`, digest `sha256:3020a1b434ef13d01f02f3d3b5db971d8b733c0b40da37b78caaa7cecc740429`. An initial launch with the registry credential name failed before creating guests. Inventory matched baseline before retrying with its ID.

```sh
python -m unittest test_commit_gate
npm test
docker build -f Dockerfile.phase5 -t fission-local:phase5 .
python scripts/check_image.py fission-local:phase5 --phase5
```

## F76 · Authorized live run only

Confirm owner approval for the image and disposable host, tariff, remaining credit, stop time, cluster identity and inventory. Use only synthetic data. Set VIRTAX_API, VIRTAX_API_KEY and FISSION_PHASE5_IMAGE to the approved endpoint, key and published Phase 5 image in the host environment. Set FISSION_REGISTRY_CREDENTIAL to the credential ID when authentication is required. Keep secrets out of artifacts.

```sh
npm run explore -- --driver virtax --budget 12 --report F76-discovery.json --witness F76-witness.json
npm run explore -- --driver virtax --replay F76-witness.json --report F76-replay.json
```

Review the first result and teardown before replay. The [driver](../server/discovery/drivers.mjs) captures two sealed source VMs once per invocation, resumes and verifies them, and restores one isolated child pair at a time. Require unchanged source proof, distinct writable disks and networks, the expected ledger histories and both corrected policies across both losses. Compare the final provider inventory to baseline. If interrupted, reconcile exact owned IDs before starting another run. There is no persistent crash journal for this driver. Guest cleanup leaves the host allocated. Record billing status and spend separately.
