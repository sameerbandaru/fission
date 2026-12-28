import test from 'node:test'
import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'
import { LineageConflictError, openExecutionTree } from './tree.mjs'
import { checkInvariant, evaluateInvariants } from './invariants.mjs'
import {
  createSimulatedExplorationDriver,
  loadScenarioFile,
  parseScenarioYaml,
  runExploration,
} from './explore.mjs'
import {
  createTreeBenchmarkRunner,
  parseBranchesArg,
  runBenchmark,
  summarizeMetric,
} from './benchmark.mjs'

const HERE = dirname(fileURLToPath(import.meta.url))
const SCENARIO_FILE = join(HERE, '..', '..', 'scenarios', 'payment-failures.yaml')

// ---------------------------------------------------------------------------
// F45 & F46: Recursive execution trees and lineage-aware GC
// ---------------------------------------------------------------------------

test('F45: recursive branching builds arbitrary-depth tree with independent epochs', () => {
  const tree = openExecutionTree(':memory:')
  try {
    tree.initProject('payments', {
      resources: [{ id: 'disk:root-db', kind: 'disk', providerId: 'd-root', logicalBytes: 1000 }],
    })
    const cp1 = tree.captureCheckpoint('payments', 'checkpoint-01', {
      pointResources: [{ id: 'point:cp1-db', kind: 'point', providerId: 'p-1', logicalBytes: 500 }],
      sharedResourceIds: ['disk:root-db'],
    })
    assert.equal(cp1.epoch, 1)
    assert.equal(cp1.depth, 0)

    const [envA, envB, envC] = tree.forkCheckpoint(cp1.id, {
      names: ['universe-A', 'universe-B', 'universe-C'],
    })
    assert.equal(envA.depth, 1)

    const cp2 = tree.captureCheckpoint(envA.id, 'checkpoint-02', {
      pointResources: [{ id: 'point:cp2-db', kind: 'point', providerId: 'p-2', logicalBytes: 500 }],
      sharedResourceIds: ['disk:root-db'],
    })
    assert.equal(cp2.epoch, 1) // Independent epoch counter on universe-A
    assert.equal(cp2.depth, 1)

    const [a1, a2] = tree.forkCheckpoint(cp2.id, { names: ['universe-A1', 'universe-A2'] })
    assert.equal(a1.depth, 2)
    assert.equal(a2.depth, 2)

    const cp3 = tree.captureCheckpoint(envB.id, 'checkpoint-03', {
      pointResources: [{ id: 'point:cp3-db', kind: 'point', providerId: 'p-3', logicalBytes: 500 }],
    })
    assert.equal(cp3.epoch, 1)
    tree.forkCheckpoint(cp3.id, { copies: 2 })

    const ascii = tree.formatTree('payments')
    assert.match(ascii, /payments/)
    assert.match(ascii, /checkpoint-01 \[epoch=1, ready\]/)
    assert.match(ascii, /universe-A/)
    assert.match(ascii, /checkpoint-02 \[epoch=1, ready\]/)
    assert.match(ascii, /universe-A1/)
    assert.match(ascii, /universe-C/)

    const amp = tree.cowAmplification('payments')
    assert.equal(amp.length, 3)
    assert.equal(amp[1].envCount, 3)
    assert.ok(amp[1].sharingRatio > 1)
    assert.equal(envC.state, 'active')
  } finally {
    tree.close()
  }
})

test('F46: refcounts block unsafe checkpoint deletion and GC runs reverse-dependency order', () => {
  const tree = openExecutionTree(':memory:')
  try {
    tree.initProject('payments', {
      resources: [{ id: 'disk:root', kind: 'disk', providerId: 'd-0', logicalBytes: 1000 }],
    })
    const cp1 = tree.captureCheckpoint('payments', 'cp-1', {
      pointResources: [{ id: 'point:cp1', kind: 'point', providerId: 'p-1', logicalBytes: 500 }],
      sharedResourceIds: ['disk:root'],
    })
    const [branchA] = tree.forkCheckpoint(cp1.id, {
      names: ['branch-A'],
      resourceFactory: () => [
        { id: 'vm:a-db', kind: 'vm', providerId: 'vm-a', logicalBytes: 200 },
        { id: 'disk:a-db', kind: 'disk', providerId: 'd-a', logicalBytes: 300 },
        { id: 'network:a', kind: 'network', providerId: 'n-a', logicalBytes: 0 },
      ],
    })
    const cp2 = tree.captureCheckpoint(branchA.id, 'cp-2', {
      pointResources: [{ id: 'point:cp2', kind: 'point', providerId: 'p-2', logicalBytes: 500 }],
    })
    const [leaf] = tree.forkCheckpoint(cp2.id, { names: ['leaf-1'] })

    // Cannot delete cp1 while branchA is active
    assert.throws(() => tree.deleteCheckpoint(cp1.id), LineageConflictError)
    // Cannot delete cp2 while leaf is active
    assert.throws(() => tree.deleteCheckpoint(cp2.id), LineageConflictError)

    // Destroying intermediate branchA retains cp2 and keeps cp2 point pinned!
    const destroyMid = tree.destroyEnvironment(branchA.id)
    assert.deepEqual(destroyMid.retainedCheckpoints, [cp2.id])
    const dry = tree.gc({ dryRun: true })
    assert.deepEqual(dry.reclaimed.map(r => r.kind), ['vm', 'disk', 'network'])
    assert.equal(tree.refCounts()['point:cp2'].refs, 2) // cp2 + leaf

    // Execute GC; only branchA's unreferenced VM/disk/network are reclaimed
    const gc1 = tree.gc({ dryRun: false })
    assert.deepEqual(gc1.reclaimed.map(r => r.id), ['vm:a-db', 'disk:a-db', 'network:a'])
    assert.equal(tree.refCounts()['point:cp2'].lifecycle, 'live')

    // Now remove leaf, cp2, cp1, root -> everything becomes reclaimable
    tree.destroyEnvironment(leaf.id)
    tree.deleteCheckpoint(cp2.id)
    tree.deleteCheckpoint(cp1.id)
    tree.destroyEnvironment('payments')
    const gc2 = tree.gc()
    assert.deepEqual(gc2.reclaimed.map(r => r.kind), ['disk', 'point', 'point'])
  } finally {
    tree.close()
  }
})

// ---------------------------------------------------------------------------
// F47 & F48: Invariants and failure scenario exploration
// ---------------------------------------------------------------------------

test('F47: invariant checker reports pass, fail and unknown honestly', () => {
  assert.equal(checkInvariant('balance_non_negative', { observerBalance: -1 }).status, 'fail')
  assert.equal(checkInvariant('debit_applied_at_most_once', { openingBalance: 1000, debit: 100, observerBalance: 800 }).status, 'fail')
  assert.equal(checkInvariant('committed_transaction_visible', { openingBalance: 1000, debit: 100, committed: true, observerBalance: 1000 }).status, 'fail')
  assert.equal(checkInvariant('source_unchanged', { openingBalance: 1000, sourceObserverBalance: 900 }).status, 'fail')
  assert.equal(checkInvariant('source_unchanged', { openingBalance: 1000, sourceObserverBalance: null }).status, 'unknown')

  const ok = evaluateInvariants(
    ['balance_non_negative', 'debit_applied_at_most_once', 'committed_transaction_visible', 'source_unchanged'],
    { openingBalance: 1000, debit: 100, committed: true, observerBalance: 900, sourceObserverBalance: 1000 },
  )
  assert.equal(ok.ok, true)
})

test('F48: YAML exploration catches naive lost-ACK double debit while idempotent recovery passes', async () => {
  const scenario = loadScenarioFile(SCENARIO_FILE)
  const report = await runExploration(scenario, createSimulatedExplorationDriver({ debit: 100 }))
  assert.equal(report.evidenceSource, 'simulated')
  assert.equal(report.total, 6)
  assert.equal(report.violatedCount, 1)

  const naive = report.experiments.find(e => e.name === 'response-loss-naive-retry')
  assert.equal(naive.passed, false)
  assert.equal(naive.violations[0].name, 'debit_applied_at_most_once')

  const idem = report.experiments.find(e => e.name === 'response-loss-idempotent-recovery')
  assert.equal(idem.passed, true)

  assert.throws(() => parseScenarioYaml('bad: line'), SyntaxError)
})

// ---------------------------------------------------------------------------
// F49: Physical resource benchmarks
// ---------------------------------------------------------------------------

test('F49: benchmark separates logical vs physical accounting and omits p95 below 20 samples', async () => {
  assert.deepEqual(parseBranchesArg('4, 1, 2, 2'), [1, 2, 4])
  const report = await runBenchmark({
    branches: [1, 2, 4],
    depth: 3,
    workload: 'postgres',
    evidenceSource: 'local-sqlite-tree',
    runner: createTreeBenchmarkRunner(openExecutionTree),
  })
  assert.equal(report.points.length, 3)
  for (const pt of report.points) {
    assert.ok(pt.logical.memoryBytes > 0)
    assert.equal(pt.physical.memoryBytes, null)
    assert.equal(pt.physical.memoryPerBranchBytes, null)
  }
  assert.equal(report.summary.forkLatencyMs.p95, undefined)

  const twenty = Array.from({ length: 20 }, (_, i) => i + 1)
  assert.equal(summarizeMetric(twenty).p95, 19)
})
