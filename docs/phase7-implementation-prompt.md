# Master implementation prompt · FISSION Phase 7

Implement W3 in this repository according to [docs/11-framed-contention.md](11-framed-contention.md). Work through the local gates F86–F91 in order. Prepare F92 for a separately authorized live run. The goal is one coordinator workflow that branches a real PostgreSQL lock wait with one real response frame withheld from its client, then proves independent delivery and resolution.

## Start here

1. Read AGENTS.md, PLANS.md, README.md, docs/05-prd.md, docs/06-engineering-backlog.md, docs/tasks.csv, docs/10-contention.md, docs/11-framed-contention.md and the sanitized F85 evidence. Inspect git status and preserve all existing edits and untracked work. Do not reset, stash, stage or commit unrelated work.
2. Verify the proposed IDs are free. Register F86–F92 and R22–R23 in the plan, backlog, CSV and PRD using repository conventions. Update the scoped correctness rules to permit only the specified framed exception. Keep the pair and quiet contention rules intact. Run `python scripts/check_plan.py`. Track one active implementation task at a time.
3. Trace the current guest, relay, framed endpoint, proxy, adapter, coordinator, journal, recovery, report and both clients. Compare F53/F58/F61 with F85. Identify the baseline, hard failure and observable test for each task. Report concrete discrepancies and correct the plan where necessary. Do not broaden the supported claim.

## First gate

Build the smallest local real-PostgreSQL experiment first. Preserve A's completed debit proof. Run the one registered read on A and hold the genuine final ReadyForQuery(T) frame after it crosses the framed link and before local delivery. Start B's registered debit and prove the exact wait edge, original identities, idle-in-transaction blocker, outstanding client read, one matching staged frame, unchanged delivery counters and independent observer balance together. Release it and prove exactly one read result of 900 with B still blocked. Include a negative test where the frame has already been delivered.

If that witness cannot be observed, stop dependent work, record the failing check and explain the smallest contract revision needed. Do not substitute a delayed ACK, synthetic payload, extra writer, second SQL execution, unproven sleep, forced checkpoint or quiet fallback.

## Implementation sequence

- F87. Integrate bounded framed transport for both sessions. Handle segmented messages and combined reads. Separate staged bytes from delivered bytes, validate replay bounds, finish resume negotiation before DATA, and prove worker quiescence. Test guest packaging.
- F88. Persist transport and proof versions compatibly. Implement the four-endpoint barrier and recovery from the first arm. Recheck graph and witness before points. Preserve source-first verification and atomic publication.
- F89. Restore onto isolated resources with fresh credentials. Validate each staged witness before release. Prove one delivery per universe, suppress duplicates, block ambiguous writes and retain ordered branch-step reconciliation. Exercise interruption and restart at each unsafe boundary.
- F90. Expose the opt-in transport through the shared API, CLI and console. Read docs/04-application-flow.md and review docs/03-wireframes.html first. Use existing client patterns and show proof failures clearly. Test both clients against the same coordinator. No separate demonstration path.
- F91. Exercise real local SQL through the API with labeled simulated VM resources. Retain every attempt, including quarantines. Run three consecutive clean attempts, fault injections and regression suites. Add a reproducible framed test command. Extend evidence checks with negative fixtures. Keep prior live artifacts unchanged. Document the exact live commands and stop conditions.
- F92. Leave open until live authorization and successful live evidence. Never wake or provision a host, spend credits, publish an image, release a repository or submit an entry based on this prompt alone. Earlier F85 authorization does not carry forward. If separately authorized, confirm tariff, balance, stop time, capacity, cluster identity and baseline first. Track owned IDs, verify cleanup and report billing and host state even on failure.

## Verification and handoff

Run targeted tests after each increment. Report the result before advancing. At the local gate run the following from the repository root with the documented prerequisites, plus every new framed suite and the new local command.

```sh
python scripts/check_plan.py
python -m unittest test_relay test_contention test_framed_relay test_pg_v3_proxy -v
python probe.py
python smoke.py
python -c "from contention_probe import run_all; assert run_all()['allPassed']"
npm test
npm run test:contention
python -m unittest scripts.test_console scripts.test_concurrent -v
npm run verify:evidence
git diff --check
```

Use temporary loopback clusters as a regular user. Clean up only proven test-owned processes and resources. Preserve secrets, raw payloads and relay tickets outside reports, fixtures, console output and commits. Keep simulated, local SQL and live evidence distinct. Never hide a failed attempt behind a retry.

Keep the spec, tracker and runbook current. Close each task only with passing acceptance evidence. If blocked, finish independent checks and give the exact failing test, observed state and next diagnostic. At handoff list task status, changed files, schema and API compatibility, commands and pass counts, skipped checks, remaining risks and links to sanitized evidence. State precisely which claim is supported. Leave W4–W6 and publication outside this assignment.
