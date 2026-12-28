#!/usr/bin/env node
// F60: Automated evidence verifier for FISSION.
// Validates every JSON file in docs/evidence/: valid JSON, zero leaked secrets,
// clean teardown accounting, and exact invariant balance/outcome assertions.

import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'

const EVIDENCE_DIR = join(process.cwd(), 'docs', 'evidence')
const SECRET_PATTERN = /bxd_[A-Za-z0-9_-]{8,}|gho_[A-Za-z0-9]{12,}|ghp_[A-Za-z0-9]{12,}|BEGIN [A-Z ]*PRIVATE KEY/

const checks = []
const ok = (name, cond, detail = '') => checks.push({ name, pass: Boolean(cond), detail })

const files = readdirSync(EVIDENCE_DIR).sort()
const jsonFiles = files.filter(f => f.endsWith('.json'))
const parsed = {}

for (const file of jsonFiles) {
  const raw = readFileSync(join(EVIDENCE_DIR, file), 'utf8')
  ok(`no-secret:${file}`, !SECRET_PATTERN.test(raw), 'secret scan')
  try {
    parsed[file] = JSON.parse(raw)
    ok(`valid-json:${file}`, true)
  } catch (err) {
    ok(`valid-json:${file}`, false, err.message)
  }
}

// Check Phase 2 / 3 / 4 live Virtax evidence invariants when present
function checkCleanup(file) {
  const d = parsed[file]
  if (!d) return
  ok(`cleanup:${file}`, d.cleanup?.ok === true && (d.cleanup?.errors?.length ?? 0) === 0, JSON.stringify(d.cleanup?.errors ?? []))
}

if (parsed['F43-live-virtax-contention.json']) {
  const d = parsed['F43-live-virtax-contention.json']
  const byEnd = Object.fromEntries(d.branches.map(b => [b.ending, b.finalBalance]))
  ok('F43:source', d.source.postAllBranchesObserver === 1000 && d.source.postAllBranchesEdgeCount === 1)
  ok('F43:endings', byEnd['a-commit-b-commit'] === 600 && byEnd['a-rollback-b-commit'] === 700 && byEnd['cancel-b-a-commit'] === 900, JSON.stringify(byEnd))
  checkCleanup('F43-live-virtax-contention.json')
}

if (parsed['F45-live-virtax-recursive.json']) {
  const d = parsed['F45-live-virtax-recursive.json']
  ok('F45:lineage', d.lineage.source.observer === 1000 && d.lineage.universeA.observer === 1000 && d.lineage.universeA1.finalBalance === 600 && d.lineage.universeA2.finalBalance === 900)
  checkCleanup('F45-live-virtax-recursive.json')
}

if (parsed['F53-live-virtax-inflight.json']) {
  const d = parsed['F53-live-virtax-inflight.json']
  ok('F53:br1', d.branches[0].staleEpochRejected === true && d.branches[0].duplicateSuppressed === 1 && d.branches[0].delivered.length === 7)
  ok('F53:br2', d.branches[1].delivered.join(',') === 'msg-1,msg-2,msg-3,msg-4,msg-5,branch2-6,branch2-7')
  checkCleanup('F53-live-virtax-inflight.json')
}

if (parsed['F54-live-virtax-explore.json']) {
  const d = parsed['F54-live-virtax-explore.json']
  const byName = Object.fromEntries(d.experiments.map(e => [e.name, e]))
  ok('F54:naive-caught', byName['response-loss-naive-retry']?.observerBalance === 800 && byName['response-loss-naive-retry']?.passed === false)
  ok('F54:idempotent-pass', byName['response-loss-idempotent-recovery']?.observerBalance === 900 && byName['response-loss-idempotent-recovery']?.passed === true)
  ok('F54:source-intact', d.sourceFinalObserver === 1000)
  checkCleanup('F54-live-virtax-explore.json')
}

if (parsed['F55-live-virtax-negative.json']) {
  const d = parsed['F55-live-virtax-negative.json']
  ok('F55:uncoordinated-failed', d.uncoordinatedCapture.commitFailed === true)
  ok('F55:tamper-rejected', d.tamperedReceiptRejection.rejected === true && d.tamperedReceiptRejection.pointsCreated === 0 && d.tamperedReceiptRejection.sourceResumedIntact === true)
  checkCleanup('F55-live-virtax-negative.json')
}

if (parsed['F56-live-virtax-cow-scaling.json']) {
  const d = parsed['F56-live-virtax-cow-scaling.json']
  ok('F56:18vms', d.maxSimultaneousVms === 18)
  ok('F56:isolation', d.dirtyWriteDivergence.siblingHasBloatTable === false && d.dirtyWriteDivergence.siblingObserverBalance === 1000)
  ok('F56:pool-reclaimed', d.cleanup?.afterPoolUsedBytes === 0)
  checkCleanup('F56-live-virtax-cow-scaling.json')
}

if (parsed['F57-live-virtax-deadlock.json']) {
  const d = parsed['F57-live-virtax-deadlock.json']
  const byLbl = Object.fromEntries(d.branches.map(b => [b.label, b]))
  ok('F57:deadlock-40P01', byLbl['trigger-deadlock']?.saw40P01 === true)
  ok('F57:ordered', byLbl['ordered-commit']?.balances.row1 === 600 && byLbl['ordered-commit']?.balances.row2 === 800)
  ok('F57:cycle-breaker', byLbl['cycle-breaker']?.balances.row1 === 600 && byLbl['cycle-breaker']?.balances.row2 === 1000)
  ok('F57:source-intact', d.source.finalBalances.row1 === 1000 && d.source.finalBalances.row2 === 1000 && d.source.finalEdgeCount === 1)
  checkCleanup('F57-live-virtax-deadlock.json')
}

if (parsed['F58-live-virtax-pg-framed.json']) {
  const d = parsed['F58-live-virtax-pg-framed.json']
  ok('F58:commit-rollback', d.branches[0].finalObserver === 900 && d.branches[0].staleEpochRejected === true && d.branches[0].duplicateSuppressed === 1 && d.branches[1].finalObserver === 1000)
  ok('F58:source-intact', d.source.finalObserver === 1000)
  checkCleanup('F58-live-virtax-pg-framed.json')
}

if (parsed['F59-live-virtax-parallel.json']) {
  const d = parsed['F59-live-virtax-parallel.json']
  ok('F59:unique-storm', d.forkStorm.uniqueDisks === d.stormPairs * 2 && d.forkStorm.uniqueNetworks === d.stormPairs)
  checkCleanup('F59-live-virtax-parallel.json')
}

if (parsed['F61-live-virtax-psql.json']) {
  const d = parsed['F61-live-virtax-psql.json']
  ok('F61:unmodified-psql', d.source.txStateAtCut === 'T' && d.branches[0].psqlPid === d.source.psqlPid && d.branches[0].finalObserver === 900 && d.branches[1].finalObserver === 1000 && d.source.finalObserver === 1000)
  checkCleanup('F61-live-virtax-psql.json')
}

if (parsed['F62-live-virtax-spec-run.json']) {
  const d = parsed['F62-live-virtax-spec-run.json']
  ok('F62:yaml-21vms', d.maxSimultaneousVms === 21 && d.passedCount === 5 && d.violatedCount === 1)
  checkCleanup('F62-live-virtax-spec-run.json')
}

if (parsed['F63-live-virtax-density.json']) {
  const d = parsed['F63-live-virtax-density.json']
  ok('F63:65-live-vms', d.maxSimultaneousVms === 65 && d.restoredVmsVerified === 64 && d.latencySummary.p95Ms !== null && d.cleanup?.afterPoolUsedBytes === 0)
  checkCleanup('F63-live-virtax-density.json')
}

const failed = checks.filter(c => !c.pass)
console.log(JSON.stringify({ totalChecks: checks.length, passed: checks.length - failed.length, failed: failed.length, failures: failed }, null, 2))
if (failed.length > 0) process.exitCode = 1
