# 04 / Application flow

[Open the offline walkthrough](03-wireframes.html) · [Desktop](preview-1440.png) · [Mobile](preview-390.png)

The walkthrough uses sample data. It starts with an already provisioned source. Links navigate between examples. The failure screen shows an alternate run. No controls contact a server. The commands below specify the intended CLI. Today the prototype entry point is `npm run demo`.

## Operator journey

| Stage | Console | CLI equivalent | When the next step becomes available |
|---|---|---|---|
| Prepare | Start local service, show endpoint health, cluster identity, image and capacity. Enter debit. | `fission serve` then `fission init payments --debit 100` | Preflight passes and two guests have verified roles. |
| Source | Show both balances, process IDs, XID, nonce and temporary UUID. | `fission inspect payments` | Observer reads 1,000 and the app reads 900 in one open transaction. |
| Capture | Name checkpoint, review pause, watch two acknowledgements and point states. | `fission capture payments --name before-commit` | Source proof matches and ready manifest is committed. |
| Fork | Choose one to three copies. Show network, disk, guest and session checks per pair. | `fission fork before-commit --copies 3` | Only verified children accept decisions. |
| Decide | Review one action per child, then confirm. Submit in order, stop on uncertainty. | `fission decide A commit`, `fission decide B rollback`, `fission decide C extra` | Observer confirms each action and all previous outcomes remain stable. |
| Compare | Show lineage, current observer results, evidence collected before decisions and last refresh. | `fission verify payments` | Report distinguishes unknowns, failures and verified outcomes. |
| Recover | Show failed phase and inventory. Disable actions until reconciled. | `fission reconcile payments` | Verified source and unambiguous resource state. |
| Finish | Export a redacted report, preview exact resources, type run ID to confirm removal. | `fission report payments` then `fission destroy payments --confirm r7` | Inventory confirms zero owned resources. Host release is a separate provider action. |

## Inspect the engineering

The [review criteria](05-prd.md#judging-criteria-and-release-evidence) determine what the operator needs to see. Use the same observations in the console, CLI and exported report.

1. **Virtax use.** From a branch, expand both guest lineages. Follow the point IDs back to the capture screen. Show the network, copied boot IDs and egress readback.
2. **Problem difficulty.** Compare the two byte directions and pre-decision proof. When a receipt is stale or inconsistent, show the mismatched values and keep fork disabled.
3. **Build quality.** Show the evidence source, observed balances, recovery state, cold and restore timings, and inventory delta. Keep missing readings unknown. Demonstrate the same checks from the CLI during rehearsal.

The walkthrough illustrates the intended interactions with fixed samples. Production review requires real observations. Cut cosmetic flourishes before removing access to failure details or proof.

## Successful capture

```mermaid
sequenceDiagram
  actor U as Console or CLI
  participant C as Coordinator
  participant J as Journal
  participant A as App guest
  participant D as DB guest
  participant V as Virtax
  U->>C: Capture with request ID and revision
  C->>J: Claim run and allocate epoch
  C->>A: Inspect and arm
  C->>D: Arm same epoch
  C->>A: Seal
  A->>D: Drain and send FIN
  D-->>A: Drain and return FIN
  A-->>C: App receipt
  C->>D: Collect DB receipt
  D-->>C: DB receipt
  C->>C: Match both receipts
  loop DB then app
    C->>J: Record intent
    C->>V: Capture machine
    V-->>C: Point ID
    C->>J: Record point ownership
    C->>V: Wait and verify ready
  end
  C->>D: Listen with fresh ticket
  C->>A: Join and inspect
  C->>D: Read observer
  C->>J: Commit manifest and ready event together
  C-->>U: Fork enabled
```

## Failure transitions

```mermaid
stateDiagram-v2
  [*] --> Open
  Open --> Arming
  Arming --> Sealed
  Sealed --> Capturing
  Capturing --> Resuming
  Resuming --> Ready: proof matches and both points valid
  Arming --> Aborting: no acknowledgement
  Sealed --> Aborting: mismatch
  Capturing --> Aborting: point failed
  Resuming --> Blocked: proof unknown
  Aborting --> Open: verified resume and cleanup
  Aborting --> Blocked: ambiguous state
  Blocked --> Open: reconcile and verify
  Ready --> Restoring
  Restoring --> Verified: proof matches
  Restoring --> Quarantined: mismatch
  Verified --> Deciding
  Deciding --> Decided: confirmed
  Deciding --> Unknown: reply lost
  Unknown --> Decided: receipt and observer agree
```

After Ready, transitions describe one child. The source stays open. Quarantined children can be inspected and removed. Unknown outcomes never enable another decision. A browser refresh reads the latest revision and reconnects the event stream. The web client never synthesizes progress or fills a missing observer value with an expected amount.

## Wireframe design review

Proposed visual direction pending owner review. Warm ivory #fcfaf5, ink #1c1a17, orange #d7470a for active paths, green #16673d for confirmed text. Georgia headings, monospace identifiers, ruled evidence tables and one primary action per step. Use visible keyboard focus, textual states, 12–26 px gaps and a 1120 px maximum container. No animation is required.

| Difference | [Concept](concept.png) | Browser render | Treatment |
|---|---|---|---|
| Context | Sample run | Wireframe / Sample data | Keep explicit provenance until connected. |
| Navigation | Four tabs | Five tabs | Add Fork for decision review. |
| Tree alignment | Wide horizontal origin | Root stacks at 700 px | Preserve all four numeric outcomes on mobile. |
| Evidence semantics | XID appears in PID column | Separate field and value rows | Label IDs by type. |
| Match status | Checkmark only | 3/3 matched | Include denominator and text. |
| Sensitive detail | Only numeric IDs | Expandable synthetic values | Abbreviate identifiers in overview. |

Playwright Chromium checked all six screens at 1440×900, 1280×720, 390×844 and 320×700. Production UX must add real forms, loading, stale revision, connection loss, error focus and a typed teardown confirmation.
