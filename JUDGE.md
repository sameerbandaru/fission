# Two minutes with FISSION

[2:07 demo (MP4)](docs/F35-demo.mp4) · [Interactive replay](https://sameerbandaru.github.io/fission/) · [Code and setup](README.md#architecture)

## 0:00 · Check the records

```sh
npm run judge
```

From the repository root with Node 22+, npm and Python 3.11+ as `python`. No install, credentials or cloud access. Expect **238/238** FISSION and **88/88** Raftiverse checks, negative tests and an explorer comparison. `[OK] … ok=False` means a deliberately faulty Go Raft branch violated the expected invariant. The [12,500 schedules](raftiverse/evidence-explore-12500.json) ran locally.

## 0:20 · Could the client have known?

[This Redis checkpoint](raftiverse/evidence-showdown-live.json#L158-L179) took **201.36 ms**. [The runner](raftiverse/live_showdown.mjs#L199-L240) forks three clusters from the same points and isolates each primary. Only the first forces failover.

| Fork | What changes | Actual reply |
|---|---|---|
| 1 | `SET acct lost-async`; promote a replica, write a competing value, rejoin | `OK`, then **`new-primary-wins`**. The ACK did not guarantee replication. |
| 2 | `SET` then `WAIT 1 800` on the **same connection** | **`0`** replicas confirmed in time. No rollback. |
| 3 | `min-replicas-to-write 1`, max lag 1 s; wait 2.2 s | **`NOREPLICAS`**. A lag guard, not a durability guarantee. |

## 0:45 · What survived the fork?

The [upstream example](https://github.com/boxd-sh/virtax/blob/main/sdk/typescript/examples/fork.ts) forks one VM. Raftiverse [blocks overlay traffic and captures each machine](raftiverse/mesh/vxlan.mjs#L243-L291), then [copies boot disks and rebinds VXLAN peers](raftiverse/mesh/vxlan.mjs#L181-L239) on a private network before resuming traffic. This is not an atomic multi-VM snapshot.

In a [separate run](raftiverse/evidence-redis-vxlan-live.json#L13-L86), compare `before` and `afterBranchA`: PID 16, three matching TCP tuples on `redis-1`, and a pre-existing subscriber that receives only its fork’s event. The [20 restore trials](raftiverse/evidence-redis-vxlan-live.json#L96-L249) sample one node each.

In the [explorer](https://sameerbandaru.github.io/fission/), select **1 node** then **2 nodes (quorum loss)**. With two down, etcd and NATS R3 stop accepting writes; Redis promotes the survivor. These are [recorded runs](raftiverse/evidence-powercut-matrix-live.json).

## 1:15 · What if a reply is still pending?

In [F92](docs/evidence/F92-live-virtax-framed.json), A debits 100 from 1,000. B’s debit of 300 waits on A’s lock. A’s next read waits for a complete `ReadyForQuery(T)` frame held by a relay.

- `report.receipts[0]`: sent **40**, delivered **39**, acknowledged **39**. **829 − 823 = 6** bytes, matching `5a 00 00 00 05 54`.
- `report.vmLineage`: three points, 12 VMs, 12 writable disks, four networks. One release per group. A sees **900**; the observer sees **1,000**.
- `final`: commit both → **600**; roll A back and commit B → **700**; cancel B and commit A → **900**. Only the source retains the wait and **1,000**. Cleanup matched baseline.

**One successful live F92 run**, not a repeatability claim. [First failure](docs/evidence/F92-live-virtax-framed-failure.json) · [Rejected cut](docs/evidence/F55-live-virtax-negative.json) · [Limits](docs/11-framed-contention.md)

## 1:45 · Try to disprove it

The [F92 tests](scripts/verify_f92.test.mjs) change a frame digest and reuse a disk. The [Raftiverse tests](raftiverse/test_verify_all.py) remove a socket and contradict the `WAIT` count. The verifiers must reject each altered copy. This checks internal consistency, not the authenticity of a remote run.

<details>
<summary>Run the protocol on real local PostgreSQL and trace the code</summary>

Use a Python virtual environment as a regular user, with PostgreSQL 15+ `initdb` and `pg_ctl` on `PATH`:

```sh
python -m pip install -r requirements.txt
python framed_witness.py
python -m unittest test_framed_witness -v
```

Look for `duplicateRejected: true`, `waiterStillBlocked: true`, `readResult: 900` and `observerAfter: 1000`. Sequence numbers can vary. For all three endings and fault drills, `npm ci` then `npm run test:framed` uses real SQL but **simulated** VM resources.

[Capture](server/operations/framed-capture.mjs) · [Restore](server/operations/framed-restore.mjs) · [Decision reconciliation](server/operations/contention-reconcile.mjs) · [F92 verifier](scripts/verify_f92.mjs) · [Raftiverse verifier](raftiverse/verify_all.py) · [Virtax API audit](docs/virtax-native-audit.md) · [Live prerequisites](README.md#run-live)

</details>
