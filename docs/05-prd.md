# 05 / Product requirements · FISSION v0.1

**Goal** — Let a systems engineer choose different endings for one unfinished PostgreSQL transaction across isolated Virtax VM pairs, inspect continuity and verify that the source survived.

**Primary user** — A developer running a synthetic experiment on one server. A judge should be able to reproduce it from a fresh checkout, change the initial debit and independently verify the result.

**Success** — A live run earns the distributed branching claim only when a new app VM and database VM resume the same session, choose a different outcome and leave the source transaction intact. The full release demonstrates three children and one rejected capture.

## Judging criteria and release evidence

The [hackathon rules](https://virtax.dev/hackathon/) identify three technical criteria. Presentation and business idea are excluded. The rules supplied for this project give no scoring weights. V, D and Q are internal tracking codes. The tests and thresholds below are FISSION's own acceptance policy.

| Code | What the judges assess | What a reviewer must be able to verify | Tasks |
|---|---|---|---|
| V | What the entry does with Virtax | Trace each source VM to a ready point, copied boot disk, new VM and private network. Read back NIC policy and demonstrate isolation with a reachable same-network control. | F08, F10, F19, F29 |
| D | How hard the problem is | Explain why two independent captures can split a message or strand a TCP session. Show reciprocal drain receipts, the same unfinished transaction after rebind, and divergent decisions. Reject a bad cut. | F09, F10, F17–F20, F29–F30 |
| Q | How well it is built | Reproduce both debit values, inject a partial failure, restart safely, audit cleanup and report measured results including failures. | F21, F26–F27, F29–F34 |

**Feature decisions.** Record the applicable criteria, the improvement over the current baseline, the failure that would disprove the claim and the check that exposes it. Defer work without a concrete contribution unless it enables a required task or hand-in. Label logistical work Support. Differentiation and reproducible evidence are internal checks. A difficult problem deserves the simplest reliable solution.

**Release review.** At F32, attach a row per claim with criterion, task ID, revision, evidence source, reproduction command, expected result, observation and sanitized artifact location. Mark each verified, failed or unverified. A full distributed release requires verified live evidence across all three rows above. A fallback must narrow its claims. Keep the CLI reproduction path usable without the console in case judges request a rerun.

## Requirements

| ID | Priority | Observable acceptance |
|---|---|---|
| R1 | Required | Preflight reports cluster, image, capacity and errors before provisioning. A clean setup starts two isolated guests. |
| R2 | Required | Integer debit D from 1 to 800 gives app 1,000 − D and observer 1,000. Invalid input creates nothing. |
| R3 | Required | An explicit two-party barrier rejects a stale, missing, mismatched or noisy participant. No partial manifest is forkable. |
| R4 | Required | A ready group references two distinct source machines, healthy points, boot mappings, network policy, epoch and proof. Publication follows source verification. |
| R5 | Required | Each child uses independent writable disks, a unique private network and fresh channel. Proof matches before decisions. A tampered field blocks that child. |
| R6 | Required | For D = 100, independent readings are source 1,000, A 900, B 1,000, C 700. For D = 125 they are 1,000, 875, 1,000, 675. Original transaction stays open. |
| R7 | Required | Interactive console and CLI share one run, revision and event history. Concurrent actions produce at most one decision per branch. |
| R8 | Required | Failure after DB capture resumes the source and removes or identifies the orphan. Restart reconciles known work or blocks with specific unresolved IDs. Unknown decisions never replay. |
| R9 | Required | Export redacted proof and timings, preview cleanup scope and confirm zero owned resources after teardown. A foreign test resource survives. |
| R10 | Required | Fresh setup instructions, hackathon contribution statement, public repository and a video at most three minutes, submitted by the owner. |
| R11 | Stretch | Re-capture a still-open child under a fresh epoch and verify its child. A terminal branch cannot demonstrate an unfinished transaction. |
| R12 | Required | Compare time to a successful query for a cold pair and a restored pair under matching conditions. Record which session state each retained. |
| R13 | Stretch | Measure physical memory and storage deltas where observable. Separate allocated capacity from measured consumption. |
| R14 | Stretch | Persist independently measured source observer evidence rather than defaulting to the opening amount. |
| R15 | Stretch | Support multi-session active PostgreSQL lock contention across two app sessions and one DB session, preserving lock graph and resolving three divergent endings (600, 700, 900). |
| R16 | Stretch | Support recursive checkpoint-to-branch execution trees with independent epochs, resource reference counting and dependency-aware garbage collection. |
| R17 | Stretch | Automate failure scenario execution and invariant checking across independent branches, including lost commit acknowledgement. |
| R18 | Stretch | Research framed relay protocol with monotonic sequence numbers, acknowledgements, bounded retransmission, duplicate suppression and channel-state capture across concurrent traffic. |
| R19 | Required | Discover, reduce and replay duplicate payments across COMMIT disconnects. Compare recovery policies using independent SQL observations and validate checkpoint reuse on live Virtax before claiming live discovery. |
| R20 | Stretch | Admit the three-VM contention workload only with two registered sessions, an independently verified A-blocks-B edge and unchanged relay counters since delivery of B's request. Verify the same state on resume and in every child. |
| R21 | Stretch | Reserve one ordered resolution per child. Journal each session step, reconcile interrupted work and block the entire branch on uncertainty. Prove the three endings and unchanged source through the shared API. |
| R22 | Stretch | Add an opt-in framed contention transport that preserves one genuine held PostgreSQL response frame on app-a while app-b waits on app-a's row lock, with four endpoint receipts, exact sequence/byte reconciliation and atomic publication only after verified source resume. |
| R23 | Stretch | Release each held frame exactly once per universe from staged or sender state, suppress duplicates, block ambiguous delivery, and preserve ordered decisions and reconciliation across restore, restart and failure. |

## Contention capture contract

R20 extends the standalone R15 experiment to the coordinator. The v1 pair still requires a completed query. Only the approved contention workload may seal with unfinished SQL. A holds the row after debiting 100. B has delivered its single debit of 300 and waits on A. Before arming, independently match both backend PIDs and XIDs, confirm the exact wait with `pg_blocking_pids`, exclude extra writers and prove both sessions stayed quiet since request delivery. Require the same evidence through seal, source resume and child verification. Byte counts establish transport agreement only.

## Multi-session decisions

R21 gives the branch one immutable ending and each mutating step its own durable intent and receipt. A missing outcome blocks all later steps and competing endings until reconciled. Independent observers must read 600, 700 and 900 in the three children while the source remains blocked at 1,000. See the [ordered steps, rejection tests and evidence requirements](10-contention.md). F85 gates any integrated live claim.

## Framed contention contract

R22 and R23 extend the contention workload only through an opt-in `transport=framed` mode specified in [Phase 7](11-framed-contention.md). A completed debit proof on app-a is preserved while one genuine read-only balance response is staged at the app-a relay before local delivery; app-b is blocked on app-a's row lock. The four endpoint receipts must satisfy K ≤ D ≤ S with exactly one retained sender frame and one matching staged receiver copy on db → app-a. The pair and quiet contention defaults remain unchanged, and no combined live result is claimed until F92 is separately authorized.

## Measurement and release policy

Require three consecutive successful full live trials including two debit values and one separate injected failure. Record all attempts and failures, environment, image digest and SDK version. Measure pause from admission close to verified source resume and branch latency from accepted fork to matched proof, using a monotonic clock. Report individual durations and median. Only show p95 with at least 20 comparable samples and disclose the sample size. A single real success is a feasibility result.

For R12 reuse the cold source creation and first child in each trial. Start each clock immediately before network creation and stop at the first successful application evidence query after linking. Use the same host, guest sizing, image digest, debit and query. Record cache state if known, competing guest count and initialization differences. Report checkpoint creation separately. A fresh session may be faster and still lose the original nonce and temporary table. No speedup is required or implied.

The operator can stop after the four-VM proof to investigate issues. Under deadline pressure, cut optional features, then simplify visuals and run children sequentially if needed. Never waive proof checks, isolation, cleanup accounting or sample labeling. Document any unmet release criteria.

## Non-goals

Arbitrary applications, transparent preservation of external sockets, replicated control planes, deterministic replay, Redis, production secrets, public multi-user access and a separate SDK are out of scope. The supported workload owns a single synchronous channel and boot disk per guest.

## Constraints and unanswered questions

One human owner and Codex. One unprovisioned boxd server, $30 total. Preserve Node, Python and the existing local probes. Verify actual host rate, storage, installation prerequisites, registry access and restored network behavior in the feasibility phase. Decide final styling after reviewing the walkthrough.
