# 01 / System design

## Decision to prove first

Can a second pair of real Virtax machines resume a transaction already open across the first pair? The first milestone ends with **four live machines**. Commit in the child, confirm 900 through its own observer, then prove the original still sees 900 inside the transaction and 1,000 outside. Save both point IDs, distinct boot disks, networks and before/after proof. This is the go/no-go test for the rest of the product.

Local PostgreSQL transport checks have passed. SDK tests use synthetic guest replies. Neither establishes that guest memory, loopback TCP, timeouts and private networking work after restore. Keep these evidence sources separate in reports.

## Design review against the judging criteria

Use the [PRD evidence table](05-prd.md#judging-criteria-and-release-evidence) for each change to the supported topology.

| Criterion | Baseline and design choice | Test that distinguishes them |
|---|---|---|
| V · Virtax use | A single-machine fork preserves one guest. FISSION composes two point restores and rebuilds one private network per pair. | Trace the two distinct parent points through both boot copies. Verify that only the intended peer is reachable. |
| D · Problem difficulty | If the sender is captured before a send and the receiver after receipt, independent points can contain an impossible receive. The barrier prevents communication during the cut. | Inject late traffic or unequal offsets and require rejection before publication. |
| Q · Build quality | A cold restart can recreate a balance. A verified restore must retain process and session evidence. | Compare cold and restored readiness and nonce continuity. Interrupt capture after the first point and audit source health and residual inventory. |

## Boundary

```mermaid
flowchart LR
  U[Operator] --> W[Local web console]
  U --> C[CLI]
  W --> K[Single coordinator]
  C --> K
  K --> J[(Local SQLite journal)]
  K --> V[Virtax API]
  subgraph H[One boxd worker]
    subgraph S[Source network]
      A[App and relay] <-->|replaceable TCP| B[Relay and Postgres]
    end
    subgraph N[New network per branch]
      X[Restored app and relay] <-->|fresh TCP| Y[Restored relay and Postgres]
    end
  end
  V -->|exec and capture| A
  V -->|exec and capture| B
  A -. point and boot copy .-> X
  B -. point and boot copy .-> Y
```

One operator controls one synthetic payments run at a time. Run the coordinator outside the guests on the operator machine or an admin host. Keep the console on loopback. The Linux server runs the Virtax installation, storage and guests. A worker loss can destroy the experiment. No failover claim.

## Consistency contract

The application issues one synchronous operation at a time. The only application channel is the instrumented relay. PostgreSQL listens on loopback. The observer is read-only and local to the database guest. Exclude asynchronous notifications, idle transaction expiry during the test, client retries, other writers, external services and background application messages. PostgreSQL may perform normal internal maintenance. Do not generalize this guarantee to arbitrary VM groups.

**Approved contention exception (F77–F85).** The [contention specification](10-contention.md) admits a three-VM workload with exactly `db`, `app-a` and `app-b` and two registered sessions. It is the only workload allowed to seal with an unfinished query: app-b has delivered its single registered update and is blocked on app-a's row lock, verified under R20 before arming, at seal, on source resume and in every child. The v1 pair rule above still applies to every other run, and the exception does not relax reciprocal receipts, isolation, decision safety or cleanup.

**Framed contention exception (F86–F92).** The opt-in `transport=framed` mode in [Phase 7](11-framed-contention.md) additionally permits one registered read-only response frame on app-a to be staged at the app-a relay before local delivery while app-b waits on app-a's row lock. All four endpoint receipts must reconcile K ≤ D ≤ S with exactly one retained sender frame and one matching staged receiver copy on db → app-a; release is exactly once per universe and ambiguous delivery blocks the branch. Pair and quiet contention defaults are unchanged.

| Invariant | Enforcement | Evidence that would falsify it |
|---|---|---|
| Same logical cut | Finish the query, close admission, require two acknowledgements at the same capture epoch and link generation. Keep both sealed until capture settles. | Late traffic, any in-flight query, unexpected EOF, stale acknowledgement or offset mismatch |
| Session continuity | Compare app PID and memory nonce, backend PID, XID, temporary UUID and transactional balance at source, source resume and every child before choosing | Any mismatch, cold-start initialization, lost transaction or missing temporary table |
| Independent outcomes | Dedicated network and boot copies per pair, egress off before start, fresh connection ticket, observer per database | Shared writable disk, cross-network reachability, source changes or sibling balance changes |
| Atomic visibility | Publish the manifest in one coordinator transaction after two valid ready points and verified source resume | A fork request can consume a partial, stale or doubtful group |
| One decision per branch | Persist intent and expected revision before guest dispatch. Reject competing decisions. | Retried extra debit or second terminal action |
| Owner-scoped cleanup | Journal creation and exact IDs. Reconcile against remote inventory. | An unrelated object is selected or an unresolved resource is reported as deleted |

### Why the cut works within this workload

An application query has completed before sealing, except for the approved contention workload where app-b's registered update is provably waiting on app-a's lock. In both cases the application relay half-closes the inter-guest stream, the peer drains until FIN and returns its FIN. Both workers join and check local sockets for unexpected traffic. Match cumulative app TX to DB RX and DB TX to app RX. Count successful socket writes, never infer SQL completion from byte counts alone. The acknowledged completed query plus a quiet protocol supply that condition; for contention, the independently inspected wait edge and unchanged counters since request delivery supply the unfinished-query condition. A post-restore query over the original connection tests it.

A bare FIN can also mean peer failure. Arm both guests for the same capture before initiating drain. An unarmed close or unprovable boundary fails closed. During sequential point creation the workload cannot exchange messages, so the two captures can occur at different wall times. Guest hooks alone do not establish this barrier.

## Capacity and credit envelope

| Stage | Pairs | vCPU requested | Guest RAM requested | Networks |
|---|---:|---:|---:|---:|
| Source | 1 | 2 | 1 GiB | 1 |
| First live proof | 2 | 4 | 2 GiB | 2 |
| Full comparison | 4 | 8 | 4 GiB | 4 |

Plan for 1 vCPU and 512 MiB per guest on the offered 16 vCPU / 32 GB host. These are configured allocations. Measure worker overhead, image size, pool headroom and physical memory separately. The full run uses eight writable boot disks plus two source points and their storage. Delete between trials.

Spend ceiling **$30**. Record the displayed rate, billing increment, idle charges, storage and network charges before provisioning. Reserve $6 for the final recording. Allocate at most $8 for feasibility and $16 for integration. Available hours per phase equal (phase allowance − other projected fees) / observed hourly rate, rounded down to billable blocks. Set an earlier stop alarm and verify the provider has stopped charging after each session. A guest teardown does not release the host. Keep the image and sanitized evidence off-host before release.

## Decision points

- If nested virtualization or host prerequisites fail, save diagnostics and ask the organizer for support before buying more time. Keep local tests running.
- If single-VM state fails, isolate image startup, guest lifecycle and point restore before testing the relay.
- If the cross-guest test fails after two focused debugging sessions or the feasibility allowance, preserve the logs. Choose a clearly labeled single-VM live-session demo if verified. Otherwise demonstrate only verified checkpoint capabilities. Drop distributed continuity claims.
- If eight guests exceed measured headroom, run children sequentially from the same pair of points. Keep source checks and disclose that the children were observed sequentially.
