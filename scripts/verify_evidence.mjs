#!/usr/bin/env node
// F60: Automated evidence verifier for FISSION.
// Validates every JSON file in docs/evidence/: valid JSON, zero leaked secrets,
// clean teardown accounting, and exact invariant balance/outcome assertions.

import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import { judge } from '../server/discovery/search.mjs'
import { compareContentionStates } from '../server/domain/contention.mjs'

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

const discovery = parsed['F72-local-discovery.json']
const witness = parsed['F74-local-witness.json']
ok('F72:local-only', discovery?.evidenceSource === 'local-postgresql' &&
  discovery.cleanup === 'completed' && discovery.verdict === 'VIOLATED')
if (discovery) {
  const trials = discovery.trials
  for (const [index, trial] of trials.entries()) {
    try {
      const failure = judge(trial, discovery.debit)
      ok('F72:trial-' + index, trial.failure === failure &&
        trial.verdict === (failure ? 'VIOLATED' : 'OBSERVED'))
    } catch { ok('F72:trial-' + index, false) }
  }
  ok('F73:reduced', trials.some(t => t.purpose === 'search' && t.schedule.length === 3 &&
    t.failure === witness?.failure) && trials.some(t => t.purpose === 'shrink' &&
    t.schedule.length === 1 && t.failure === witness?.failure))
  ok('F74:reproduced', isDeepStrictEqual(witness, discovery.witness) &&
    witness?.failure === 'payment_applied_more_than_once' && witness.debit === discovery.debit &&
    isDeepStrictEqual(witness.schedule, ['response-loss']) && discovery.reproduced &&
    trials.some(t => t.purpose === 'reproduce' && t.policy === witness.policy &&
      isDeepStrictEqual(t.schedule, witness.schedule) && t.failure === witness.failure))
  for (const policy of ['keyed', 'reconcile']) {
    for (const cut of ['request-loss', 'response-loss']) {
      ok('F75:' + policy + '-' + cut, trials.some(t => t.purpose === 'compare' &&
        t.policy === policy && isDeepStrictEqual(t.schedule, [cut]) && t.failure === null &&
        t.after.balance === 1000 - discovery.debit))
    }
  }
}

const live = name => parsed['F76-live-' + name + '.json']
const baseline = live('baseline')
const seen = new Set()
function fresh(id) {
  if (!id || seen.has(id)) return false
  seen.add(id)
  return true
}
ok('F76:witness', isDeepStrictEqual(live('witness'), witness))
for (const name of ['discovery', 'replay']) {
  const report = live(name)
  const active = live(name === 'discovery' ? 'active' : 'replay-active')
  const end = live(name + '-after')
  const check = (label, pass) => ok('F76:' + name + ':' + label, pass)
  check('live', report?.evidenceSource === 'live-virtax' && report.verdict === 'VIOLATED' &&
    report.reproduced && report.debit === 100 && report.cleanup === 'completed' &&
    isDeepStrictEqual(report.witness, live('witness')))
  if (!report || !active || !baseline || !end) {
    check('artifacts', false)
    continue
  }
  const { trials } = report
  const { parent, copy, sourceBefore } = trials[0].lineage
  const ids = pair => [pair.network, ...Object.values(pair.vms), ...Object.values(pair.disks)]
  check('fresh source', [...ids(parent), ...Object.values(copy.points), sourceBefore.nonce].every(fresh))
  const expectedVMs = [...Object.values(parent.vms), ...Object.values(copy.vms)]
  check('four running VMs', expectedVMs.length === 4 && active.resources.machines.length === 4 &&
    expectedVMs.every(id => active.resources.machines.some(m => m.id === id && m.phase === 'running')))
  check('points', ['db','app'].every(role => active.resources.points.some(p =>
    p.ready && p.of === parent.vms[role] && p.id === copy.points[role])))
  check('cleanup', end.cluster.build === baseline.cluster.build && end.cluster.totals.poolUsed === 0 &&
    isDeepStrictEqual(baseline.resources, {machines: [], disks: [], networks: [], points: []}) &&
    isDeepStrictEqual(end.resources, baseline.resources))
  for (const [i, t] of trials.entries()) {
    const l = t.lineage
    check('lineage ' + i, isDeepStrictEqual(l.parent, parent) &&
      isDeepStrictEqual(l.copy.points, copy.points) && ids(l.copy).every(fresh) &&
      isDeepStrictEqual(l.sourceBefore, sourceBefore) && isDeepStrictEqual(t.proof, sourceBefore) &&
      isDeepStrictEqual(l.sourceAfter, { proof: sourceBefore, ledger: {balance: 1000, effects: [], markers: []} }))
    try {
      const expected = t.policy === 'blind' && t.schedule.at(-1) === 'response-loss' ? witness.failure : null
      check('payment ' + i, judge(t, report.debit) === expected && t.failure === expected &&
        t.after.balance === (expected ? 800 : 900))
    } catch { check('payment ' + i, false) }
  }
  check('search', trials.some(t => t.purpose === 'search' && t.failure === witness.failure &&
    t.schedule.length === (name === 'discovery' ? 3 : 1)))
  check('repeat', trials.some(t => t.purpose === 'reproduce' && t.failure === witness.failure &&
    isDeepStrictEqual(t.schedule, witness.schedule)))
  for (const policy of ['keyed', 'reconcile']) {
    for (const cut of ['request-loss', 'response-loss']) {
      check(policy + '-' + cut, trials.some(t => t.purpose === 'compare' &&
        t.policy === policy && isDeepStrictEqual(t.schedule, [cut]) && t.failure === null))
    }
  }
}

// F85 is required. Compare independent guest reads with the coordinator journal.
try {
  const e = parsed['F85-live-virtax-coordinator.json']
  const { report, beforeDecisions, final, cleanup, isolation } = e
  const active = e.active.resources
  const groups = [report.vmLineage.source, ...report.vmLineage.branches.map(b => b.mapping)]
  const ids = key => groups.flatMap(g => Object.values(g[key]))
  ok('F85 live lineage', report.evidenceSource === 'live-virtax' &&
    groups.length === 4 && new Set(groups.map(g => g.network)).size === 4 &&
    new Set(ids('vms')).size === 12 && new Set(ids('disks')).size === 12 &&
    active.machines.length === 12 && active.points.length === 3 &&
    active.machines.every(m => m.phase === 'running' && ids('vms').includes(m.id)) &&
    ids('disks').every(id => active.disks.some(d => d.id === id)))
  const { epoch, sourceProof } = report.proofs.checkpoints[0]
  const receipts = report.receipts[0].receipts
  ok('F85 reciprocal receipts', ['app-a', 'app-b'].every(id => {
    const a = receipts.app[id], db = receipts.db[id]
    return a.epoch === epoch && db.epoch === epoch && a.generation === db.generation &&
      a.generation === receipts.generations[id] && a.sent === db.received && a.received === db.sent
  }))
  const blocked = proof => proof.graph.summary.edgeCount === 1 && proof.observerBalance === 1000 &&
    proof.blocker.insideBalance === 900 && compareContentionStates(sourceProof, proof).match
  ok('F85 restored wait edges', beforeDecisions.length === 3 && blocked(sourceProof) &&
    beforeDecisions.every(b => b.state === 'verified' && blocked(b.matchedProof)))
  ok('F85 source after decisions', blocked(final.source))
  const endings = ['a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit']
  ok('F85 outcomes', [600, 700, 900].every((balance, i) => {
    const b = report.outcomes.branches[i], child = final.children[i]
    return b.branchId === beforeDecisions[i].branchId && b.branchId === child.branchId &&
      b.decision === endings[i] && b.finalObserver === balance && child.balance === balance &&
      child.graph.edgeCount === 0 && child.backends.length === 2 &&
      child.backends.every(p => p.state === 'idle' && p.backendXid === null)
  }))
  ok('F85 console', e.browser.branchId === beforeDecisions[1].branchId && e.browser.observed === 700)
  ok('F85 isolation', isolation.publicPorts === 0 && isolation.publicHosts === 0 &&
    groups.every((g, i) => isolation.ips[i] === g.ip && ['app-a', 'app-b'].every(app => {
      const test = isolation.tests.find(t => t.i === i && t.app === app)
      return test?.answers.length === 4 &&
        test.answers.every((v, j) => v === (i === j ? 'group' + i : 'TimeoutError'))
    })))
  ok('F85 baseline restored', cleanup.destroy.state === 'succeeded' && cleanup.check.match &&
    cleanup.unresolved.length === 0 && ['machines', 'disks', 'networks', 'points'].every(key =>
      e.baseline.resources[key].length === 0 && cleanup.after.resources[key].length === 0))
} catch (err) {
  ok('F85 required artifacts', false, err.message)
}

const f86 = parsed['F86-local-witness.json']
try {
  const w = f86?.witness
  const n = f86?.negative
  ok('F86 local witness', f86?.evidenceSource === 'local-postgresql' && w?.ok === true &&
    w.frameMatches === true && w.unchangedWhileHeld === true && w.readResult === 900 &&
    w.release?.count === 1 && w.release?.duplicateRejected === true &&
    w.waiterStillBlocked === true && w.alignedAfter === true &&
    w.observerBefore === 1000 && w.observerAfter === 1000 &&
    w.heldFrame?.seq === w.senderUndelivered?.[0]?.seq &&
    w.heldFrame?.digest === w.senderUndelivered?.[0]?.digest)
  ok('F86 negative delivered frame', n?.ok === false &&
    n.reason === 'frame already delivered before hold' && n.readResult === 900 && n.staged === null)
} catch (err) {
  ok('F86 required artifacts', false, err.message)
}

const f91 = parsed['F91-local-framed.json']
try {
  const clean = f91?.attempts ?? []
  const negative = f91?.negative ?? []
  ok('F91 local framed clean runs', f91?.task === 'F91' &&
    f91?.evidenceSource === 'local-postgresql' && f91?.providerResources === 'simulated' &&
    clean.length === 3 && clean.every(a => a.kind === 'clean' && a.transport === 'framed' &&
      a.proofVersion === 2 && a.readResult === 900 && a.cleanup === 'empty' &&
      isDeepStrictEqual(a.outcomes, [600, 700, 900]) &&
      a.heldFrame?.length === 6 && /^[0-9a-f]{64}$/.test(a.heldFrame?.digest ?? '')))
  ok('F91 local framed negative attempts', negative.some(a => a.kind === 'capture-fault' &&
      a.captureFailAt === 'after-seal-app-a' && a.checkpointStatus !== 'ready' &&
      a.cleanup === 'empty') &&
    negative.some(a => a.kind === 'quarantine' &&
      isDeepStrictEqual(a.branches, ['verified', 'quarantined', 'verified']) &&
      a.cleanup === 'empty'))
} catch (err) {
  ok('F91 required artifacts', false, err.message)
}

// F92 is optional until the separately authorized live run saves evidence.
const f92 = parsed['F92-live-virtax-framed.json']
if (f92) {
  try {
    const cleanDecisions = f92.decisions ?? []
    const cleanChildren = f92.final?.children ?? []
    ok('F92 live framed run', f92.task === 'F92' && f92.evidenceSource === 'live-virtax' &&
      f92.ok === true && f92.cleanup?.check?.match === true &&
      (f92.cleanup?.unresolved ?? []).length === 0 &&
      f92.cleanup?.publicPortsAfter === 0 && f92.cleanup?.publicHostsAfter === 0 &&
      f92.baseline?.resources && ['machines', 'disks', 'networks', 'points'].every(kind =>
        f92.baseline.resources[kind].length === 0))
    const active = f92.active?.resources ?? {}
    ok('F92 live lineage', (active.machines ?? []).length === 12 &&
      active.machines.every(m => m.phase === 'running') &&
      (active.networks ?? []).length === 4 && (active.points ?? []).length === 3 &&
      active.points.every(p => p.ready === true) &&
      f92.sourceProof?.transport === 'framed' && f92.sourceProof?.heldFrame?.length === 6 &&
      f92.sourceRelease?.readResult === 900 &&
      (f92.beforeDecisions ?? []).length === 3 &&
      f92.beforeDecisions.every(b => b.readResult === 900 && b.releaseCount === 1 &&
        b.observerBalance === 1000 && b.proof?.blocker?.readState === 'done'))
    ok('F92 live isolation', f92.isolation?.publicPorts === 0 && f92.isolation?.publicHosts === 0 &&
      (f92.isolation?.tests ?? []).length === 8 &&
      f92.isolation.tests.every(t => t.answers?.[t.i] === 'group' + t.i &&
        t.answers.every((a, j) => j === t.i || (a !== 'group' + j && a !== 'group' + t.i))))
    ok('F92 live outcomes', cleanDecisions.length === 3 &&
      isDeepStrictEqual(cleanDecisions.map(d => d.ending),
        ['a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit']) &&
      isDeepStrictEqual(cleanDecisions.map(d => d.observer), [600, 700, 900]) &&
      cleanDecisions.every(d => d.graphEdgeCount === 0 && d.sourceBalance === 1000 &&
        d.sourceEdgeCount === 1 &&
        d.backends.every(b => b.state === 'idle' && b.backendXid === null)) &&
      f92.final?.source?.balance === 1000 && f92.final?.source?.edgeCount === 1 &&
      cleanChildren.length === 3 &&
      isDeepStrictEqual(cleanChildren.map(c => c.balance), [600, 700, 900]) &&
      cleanChildren.every(c => c.graphEdgeCount === 0 &&
        c.backends.every(b => b.state === 'idle' && b.backendXid === null)))
    ok('F92 live report', f92.report?.run?.transport === 'framed' &&
      f92.report?.run?.proofVersion === 2 &&
      f92.report?.outcomes?.source?.observer === 1000 &&
      isDeepStrictEqual(f92.report?.outcomes?.branches?.map(b => b.finalObserver), [600, 700, 900]))
  } catch (err) {
    ok('F92 required artifacts', false, err.message)
  }
}

const failed = checks.filter(c => !c.pass)
console.log(JSON.stringify({ totalChecks: checks.length, passed: checks.length - failed.length, failed: failed.length, failures: failed }, null, 2))
if (failed.length > 0) process.exitCode = 1
