import test from 'node:test'
import assert from 'node:assert/strict'
import {
  EVIDENCE_SOURCES,
  KINDS,
  TimingRecorder,
  buildReport,
  buildRunReport,
  redactReport,
  summarizeTimings,
} from './report.mjs'
import { openStore } from '../store/store.mjs'

const PROOF = {
  version: 1,
  appPid: 1234,
  nonce: 'a'.repeat(32),
  backendPid: 5678,
  xid: '100',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 900,
}

const TOPOLOGY = {
  network: 'net-source',
  vms: { app: 'source-app', db: 'source-db' },
  disks: { app: 'disk-app', db: 'disk-db' },
  ip: '10.0.0.10',
}

const RECEIPTS = {
  app: { role: 'app', epoch: 2, generation: 4, sent: 5, received: 5 },
  db: { role: 'db', epoch: 2, generation: 4, sent: 5, received: 5 },
}

const MAPPING = {
  app: { point: 'pnt-app', sourceVm: 'source-app', disk: 'disk-app', of: 'source-app' },
  db: { point: 'pnt-db', sourceVm: 'source-db', disk: 'disk-db', of: 'source-db' },
}

function fixtureRun(overrides = {}) {
  return {
    id: 'run-7',
    revision: 7,
    phase: 'ready',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'source-app', db: 'source-db' },
    nextEpoch: 3,
    openingAmount: 1000,
    debit: 100,
    createdAt: '2026-12-26T00:00:00.000Z',
    updatedAt: '2026-12-26T00:05:00.000Z',
    ...overrides,
  }
}

function completeSnapshot() {
  return {
    run: fixtureRun(),
    operations: [
      {
        requestId: 'op-capture',
        runId: 'run-7',
        state: 'succeeded',
        revision: 1,
        expectedRevision: 0,
        payload: { version: 1, requestId: 'op-capture', runId: 'run-7', expectedRevision: 0, type: 'capture', name: 'p1' },
        error: null,
        createdAt: '2026-12-26T00:00:01.000Z',
        updatedAt: '2026-12-26T00:00:02.000Z',
      },
      {
        requestId: 'op-failed',
        runId: 'run-7',
        state: 'failed',
        revision: 2,
        expectedRevision: 1,
        payload: { type: 'capture', name: 'p2' },
        error: 'injected',
        createdAt: '2026-12-26T00:00:03.000Z',
        updatedAt: '2026-12-26T00:00:04.000Z',
      },
      {
        requestId: 'op-blocked',
        runId: 'run-7',
        state: 'blocked',
        revision: 3,
        expectedRevision: 2,
        payload: { type: 'fork' },
        error: 'source unreachable',
        createdAt: '2026-12-26T00:00:05.000Z',
        updatedAt: '2026-12-26T00:00:06.000Z',
      },
      {
        requestId: 'op-unknown',
        runId: 'run-7',
        state: 'unknown',
        revision: 4,
        expectedRevision: 3,
        payload: { type: 'decision' },
        error: 'lost reply',
        createdAt: '2026-12-26T00:00:07.000Z',
        updatedAt: '2026-12-26T00:00:08.000Z',
      },
      {
        requestId: 'op-queued',
        runId: 'run-7',
        state: 'queued',
        revision: 5,
        expectedRevision: 4,
        payload: { type: 'reconcile' },
        error: null,
        createdAt: '2026-12-26T00:00:09.000Z',
        updatedAt: '2026-12-26T00:00:09.000Z',
      },
    ],
    checkpoints: [
      {
        runId: 'run-7',
        epoch: 1,
        status: 'aborted',
        sourceProof: PROOF,
        receipts: RECEIPTS,
        mapping: null,
        topology: TOPOLOGY,
        publicationTime: null,
        createdAt: '2026-12-26T00:00:10.000Z',
        updatedAt: '2026-12-26T00:00:11.000Z',
      },
      {
        runId: 'run-7',
        epoch: 2,
        status: 'ready',
        sourceProof: PROOF,
        receipts: RECEIPTS,
        mapping: MAPPING,
        topology: TOPOLOGY,
        publicationTime: '2026-12-26T00:02:00.000Z',
        createdAt: '2026-12-26T00:01:00.000Z',
        updatedAt: '2026-12-26T00:02:00.000Z',
      },
    ],
    branches: [
      {
        branchId: 'br-verified',
        runId: 'run-7',
        checkpointId: 'run-7:2',
        networkId: 'net-br-verified',
        mapping: { network: 'net-br-verified', ip: '10.0.0.11', vms: { app: 'b1-app', db: 'b1-db' }, disks: { app: 'b1-app-disk', db: 'b1-db-disk' } },
        matchedProof: PROOF,
        decisionIntent: null,
        decisionReceipt: null,
        finalObserver: null,
        state: 'verified',
        createdAt: '2026-12-26T00:03:00.000Z',
        updatedAt: '2026-12-26T00:03:00.000Z',
      },
      {
        branchId: 'br-commit',
        runId: 'run-7',
        checkpointId: 'run-7:2',
        networkId: 'net-br-commit',
        mapping: { network: 'net-br-commit', ip: '10.0.0.12', vms: { app: 'b2-app', db: 'b2-db' }, disks: { app: 'b2-app-disk', db: 'b2-db-disk' } },
        matchedProof: PROOF,
        decisionIntent: { requestId: 'op-decide-commit', decision: 'commit' },
        decisionReceipt: { acknowledged: true },
        finalObserver: 900,
        state: 'decided',
        createdAt: '2026-12-26T00:03:01.000Z',
        updatedAt: '2026-12-26T00:03:02.000Z',
      },
      {
        branchId: 'br-quarantined',
        runId: 'run-7',
        checkpointId: 'run-7:2',
        networkId: 'net-br-quarantined',
        mapping: { network: 'net-br-quarantined', ip: '10.0.0.13', vms: { app: 'b3-app', db: 'b3-db' }, disks: { app: 'b3-app-disk', db: 'b3-db-disk' } },
        matchedProof: null,
        decisionIntent: null,
        decisionReceipt: null,
        finalObserver: null,
        state: 'quarantined',
        createdAt: '2026-12-26T00:03:03.000Z',
        updatedAt: '2026-12-26T00:03:04.000Z',
      },
      {
        branchId: 'br-unknown',
        runId: 'run-7',
        checkpointId: 'run-7:2',
        networkId: 'net-br-unknown',
        mapping: { network: 'net-br-unknown', ip: '10.0.0.14', vms: { app: 'b4-app', db: 'b4-db' }, disks: { app: 'b4-app-disk', db: 'b4-db-disk' } },
        matchedProof: PROOF,
        decisionIntent: { requestId: 'op-decide-unknown', decision: 'rollback' },
        decisionReceipt: null,
        finalObserver: null,
        state: 'unknown',
        createdAt: '2026-12-26T00:03:05.000Z',
        updatedAt: '2026-12-26T00:03:06.000Z',
      },
    ],
    events: [
      { run: 'run-7', seq: 1, op: null, at: '2026-12-26T00:00:00.000Z', type: 'run.created', data: { debit: 100 } },
      { run: 'run-7', seq: 2, op: 'op-capture', at: '2026-12-26T00:00:01.000Z', type: 'capture.started', data: { epoch: 1 } },
      { run: 'run-7', seq: 3, op: null, at: '2026-12-26T00:00:11.000Z', type: 'capture.aborted', data: { epoch: 1, reason: 'seal timeout', resumed: true } },
      { run: 'run-7', seq: 4, op: null, at: '2026-12-26T00:03:03.000Z', type: 'branch.quarantined', data: { branchId: 'br-quarantined', reason: 'stale reason' } },
      { run: 'run-7', seq: 5, op: null, at: '2026-12-26T00:03:04.000Z', type: 'branch.quarantined', data: { branchId: 'br-quarantined', reason: 'proof mismatch: nonce' } },
      { run: 'run-7', seq: 6, op: null, at: '2026-12-26T00:03:06.000Z', type: 'branch.decision.unknown', data: { branchId: 'br-unknown', decision: 'rollback', reason: 'decision reply lost' } },
      { run: 'run-7', seq: 7, op: null, at: '2026-12-26T00:02:00.000Z', type: 'checkpoint.ready', data: { epoch: 2 } },
      { run: 'run-7', seq: 8, op: null, at: '2026-12-26T00:03:07.000Z', type: 'source.observer', data: { observer: 1000, expected: 1000, match: true, phase: 'post-decision', branchId: 'br-commit' } },
    ],
    resources: [
      {
        id: 1,
        operationId: 'op-capture',
        logicalName: 'source-app',
        cluster: 'cluster-1',
        kind: 'vm',
        providerId: 'source-app',
        dependencies: [],
        ownerEvidence: { epoch: 2 },
        lifecycle: 'created',
        createdAt: '2026-12-26T00:00:00.000Z',
      },
      {
        id: 2,
        operationId: 'op-capture',
        logicalName: 'app-point',
        cluster: 'cluster-1',
        kind: 'point',
        providerId: 'pnt-app',
        dependencies: ['source-app'],
        ownerEvidence: { epoch: 2 },
        lifecycle: 'created',
        createdAt: '2026-12-26T00:00:01.000Z',
      },
    ],
  }
}

function inventorySnapshot({ machines = [], disks = [], networks = [], points = [], leader = 'node-1', build = 'build-1', nodes = [] } = {}) {
  return {
    version: 1,
    at: '2026-12-26T00:00:00.000Z',
    cluster: {
      leader,
      build,
      differing: [],
      totals: {
        workers: 0,
        machines: machines.length,
        cpus: 0,
        memory: 0,
        memoryUsed: 0,
        pool: 0,
        poolUsed: 0,
        byArchitecture: [],
      },
    },
    nodes,
    resources: {
      machines: machines.map(id => ({ id, name: id, phase: 'ready', kind: 'vm', cpus: 2, memory: 1024 })),
      disks: disks.map(id => ({ id, name: id, size: 10, ready: true, frozen: false, architecture: 'x86_64' })),
      networks: networks.map(id => ({ id, name: id })),
      points: points.map(id => ({ id, name: id, of: 'source-app', ready: true, failed: false, doubtful: false })),
    },
  }
}

function fourTimings() {
  return [
    { kind: 'pause', name: 'capture-1', ms: 12 },
    { kind: 'branch', branchId: 'br-commit', ms: 34 },
    { kind: 'cold-query', name: 'cold-1', ms: 56 },
    { kind: 'restored-query', name: 'restored-1', ms: 78 },
  ]
}

// ---------------------------------------------------------------------------
// 1. Complete report
// ---------------------------------------------------------------------------

test('buildReport assembles every evidence section from a complete snapshot', () => {
  const snapshot = completeSnapshot()
  const inventory = {
    baseline: inventorySnapshot({ machines: ['m-1'], networks: ['net-1'] }),
    after: inventorySnapshot({ machines: ['m-1'], networks: ['net-1'] }),
  }
  const report = buildReport({
    snapshot,
    evidenceSource: 'simulated',
    timings: fourTimings(),
    inventory,
    now: () => '2026-12-26T12:00:00.000Z',
  })

  for (const key of [
    'version', 'generatedAt', 'redacted', 'evidenceSource', 'run', 'revision',
    'vmLineage', 'receipts', 'proofs', 'outcomes', 'attempts', 'failures',
    'unknowns', 'timings', 'inventory', 'events', 'resources',
  ]) {
    assert.ok(key in report, `report should include ${key}`)
  }
  assert.equal(report.version, 1)
  assert.equal(report.generatedAt, '2026-12-26T12:00:00.000Z')
  assert.equal(report.redacted, true)
  assert.equal(report.evidenceSource, 'simulated')
  assert.deepEqual(report.run, snapshot.run)
  assert.equal(report.revision, 7)

  // VM lineage: source topology from the latest ready checkpoint.
  assert.deepEqual(report.vmLineage.source, {
    network: 'net-source',
    vms: { app: 'source-app', db: 'source-db' },
    disks: { app: 'disk-app', db: 'disk-db' },
    ip: '10.0.0.10',
  })
  assert.equal(report.vmLineage.checkpoints.length, 2)
  assert.deepEqual(report.vmLineage.checkpoints[0], {
    epoch: 1,
    status: 'aborted',
    sourceProof: PROOF,
    receipts: RECEIPTS,
    mapping: null,
    topology: TOPOLOGY,
    publicationTime: null,
  })
  assert.deepEqual(report.vmLineage.checkpoints[1], {
    epoch: 2,
    status: 'ready',
    sourceProof: PROOF,
    receipts: RECEIPTS,
    mapping: MAPPING,
    topology: TOPOLOGY,
    publicationTime: '2026-12-26T00:02:00.000Z',
  })
  assert.equal(report.vmLineage.branches.length, 4)
  assert.deepEqual(report.vmLineage.branches[1], {
    branchId: 'br-commit',
    state: 'decided',
    checkpointId: 'run-7:2',
    mapping: snapshot.branches[1].mapping,
    matchedProof: PROOF,
    decisionIntent: { requestId: 'op-decide-commit', decision: 'commit' },
    decisionReceipt: { acknowledged: true },
    finalObserver: 900,
  })

  // Receipts and proofs mirror checkpoints and branches.
  assert.deepEqual(report.receipts, [
    { epoch: 1, status: 'aborted', receipts: RECEIPTS },
    { epoch: 2, status: 'ready', receipts: RECEIPTS },
  ])
  assert.deepEqual(report.proofs.checkpoints, [
    { epoch: 1, status: 'aborted', sourceProof: PROOF },
    { epoch: 2, status: 'ready', sourceProof: PROOF },
  ])
  assert.deepEqual(
    report.proofs.branches.map(entry => [entry.branchId, entry.matchedProof !== null]),
    [['br-verified', true], ['br-commit', true], ['br-quarantined', false], ['br-unknown', true]],
  )

  // Outcomes: source stays open at 1000; branches compare against expected balances.
  assert.deepEqual(report.outcomes.source, { observer: 1000, expected: 1000, match: true })
  const outcomeById = Object.fromEntries(report.outcomes.branches.map(entry => [entry.branchId, entry]))
  assert.deepEqual(outcomeById['br-verified'], {
    branchId: 'br-verified',
    state: 'verified',
    decision: null,
    expectedObserver: null,
    finalObserver: null,
    match: null,
  })
  assert.deepEqual(outcomeById['br-commit'], {
    branchId: 'br-commit',
    state: 'decided',
    decision: 'commit',
    expectedObserver: 900,
    finalObserver: 900,
    match: true,
  })
  assert.deepEqual(outcomeById['br-quarantined'], {
    branchId: 'br-quarantined',
    state: 'quarantined',
    decision: null,
    expectedObserver: null,
    finalObserver: null,
    match: null,
  })
  assert.deepEqual(outcomeById['br-unknown'], {
    branchId: 'br-unknown',
    state: 'unknown',
    decision: 'rollback',
    expectedObserver: 1000,
    finalObserver: null,
    match: null,
  })

  // Attempts retain every operation, checkpoint and branch.
  assert.equal(report.attempts.operations.length, 5)
  assert.deepEqual(report.attempts.operations[1], {
    requestId: 'op-failed',
    type: 'capture',
    state: 'failed',
    revision: 2,
    expectedRevision: 1,
    payload: { type: 'capture', name: 'p2' },
    error: 'injected',
    createdAt: '2026-12-26T00:00:03.000Z',
    updatedAt: '2026-12-26T00:00:04.000Z',
  })
  assert.equal(report.attempts.checkpoints.length, 2)
  assert.deepEqual(report.attempts.checkpoints[1], {
    epoch: 2,
    status: 'ready',
    publicationTime: '2026-12-26T00:02:00.000Z',
    updatedAt: '2026-12-26T00:02:00.000Z',
  })
  assert.equal(report.attempts.branches.length, 4)
  assert.deepEqual(report.attempts.branches[1], {
    branchId: 'br-commit',
    state: 'decided',
    decision: 'commit',
    finalObserver: 900,
  })

  // Failures include failed/blocked/unknown operations, aborted checkpoint, bad branches.
  const operationFailures = report.failures.filter(entry => entry.kind === 'operation')
  assert.deepEqual(operationFailures, [
    { kind: 'operation', id: 'op-failed', type: 'capture', state: 'failed', reason: 'injected' },
    { kind: 'operation', id: 'op-blocked', type: 'fork', state: 'blocked', reason: 'source unreachable' },
    { kind: 'operation', id: 'op-unknown', type: 'decision', state: 'unknown', reason: 'lost reply' },
  ])
  const checkpointFailures = report.failures.filter(entry => entry.kind === 'checkpoint')
  assert.deepEqual(checkpointFailures, [
    { kind: 'checkpoint', id: 1, type: 'checkpoint', state: 'aborted', reason: 'seal timeout' },
  ])
  const branchFailures = report.failures.filter(entry => entry.kind === 'branch')
  assert.deepEqual(branchFailures, [
    { kind: 'branch', id: 'br-quarantined', type: 'branch', state: 'quarantined', reason: 'proof mismatch: nonce' },
    { kind: 'branch', id: 'br-unknown', type: 'branch', state: 'unknown', reason: 'decision reply lost' },
  ])

  // Only the genuinely missing observations are listed.
  assert.deepEqual(report.unknowns, [
    'checkpoint.1.mapping',
    'branch.br-quarantined.matchedProof',
    'branch.br-unknown.finalObserver',
  ])

  assert.equal(report.timings.unit, 'ms')
  assert.equal(report.timings.samples.length, 4)
  assert.deepEqual(report.timings.summary, {
    pause: { count: 1, medianMs: 12, minMs: 12, maxMs: 12 },
    branch: { count: 1, medianMs: 34, minMs: 34, maxMs: 34 },
    'cold-query': { count: 1, medianMs: 56, minMs: 56, maxMs: 56 },
    'restored-query': { count: 1, medianMs: 78, minMs: 78, maxMs: 78 },
  })

  assert.equal(report.inventory.status, 'complete')
  assert.deepEqual(report.inventory.baseline, inventory.baseline)
  assert.deepEqual(report.inventory.after, inventory.after)
  assert.equal(report.inventory.diff.match, true)

  assert.deepEqual(report.events, snapshot.events)
  assert.deepEqual(report.resources, snapshot.resources)
})

test('branch outcome match is false when finalObserver differs from expected', () => {
  const snapshot = completeSnapshot()
  snapshot.branches[1].finalObserver = 950
  const report = buildReport({ snapshot })
  const commit = report.outcomes.branches.find(entry => entry.branchId === 'br-commit')
  assert.equal(commit.decision, 'commit')
  assert.equal(commit.expectedObserver, 900)
  assert.equal(commit.finalObserver, 950)
  assert.equal(commit.match, false)
})

test('F37: missing source observer reading reports null and enters unknowns', () => {
  const snapshot = completeSnapshot()
  snapshot.events = snapshot.events.filter(event => event.type !== 'source.observer')
  const report = buildReport({ snapshot, evidenceSource: 'simulated' })
  assert.deepEqual(report.outcomes.source, { observer: null, expected: 1000, match: null })
  assert.ok(report.unknowns.includes('outcomes.source.observer'))
})

test('F37: latest source observer reading wins and exposes mismatch', () => {
  const snapshot = completeSnapshot()
  snapshot.events.push({
    run: 'run-7',
    seq: 99,
    op: null,
    at: '2026-12-26T00:04:00.000Z',
    type: 'source.observer',
    data: { observer: 900, expected: 1000, match: false, phase: 'post-decision', branchId: 'br-commit' },
  })
  const report = buildReport({ snapshot, evidenceSource: 'simulated' })
  assert.deepEqual(report.outcomes.source, { observer: 900, expected: 1000, match: false })
  assert.ok(!report.unknowns.includes('outcomes.source.observer'))
})

test('F37: failed source observer read records null and stays unknown', () => {
  const snapshot = completeSnapshot()
  snapshot.events.push({
    run: 'run-7',
    seq: 99,
    op: null,
    at: '2026-12-26T00:04:00.000Z',
    type: 'source.observer',
    data: { observer: null, expected: 1000, match: false, phase: 'post-decision', error: 'rpc timeout' },
  })
  const report = buildReport({ snapshot, evidenceSource: 'simulated' })
  assert.deepEqual(report.outcomes.source, { observer: null, expected: 1000, match: null })
  assert.ok(report.unknowns.includes('outcomes.source.observer'))
})

// ---------------------------------------------------------------------------
// 2. Missing values
// ---------------------------------------------------------------------------

test('missing observations stay null and every gap is listed in unknowns', () => {
  const snapshot = {
    run: fixtureRun(),
    operations: [],
    checkpoints: [{ runId: 'run-7', epoch: 1, status: 'pending' }],
    branches: [
      {
        branchId: 'br-1',
        runId: 'run-7',
        state: 'deciding',
        decisionIntent: { decision: 'commit' },
      },
    ],
    events: [],
    resources: [],
  }
  const report = buildReport({ snapshot })

  assert.equal(report.vmLineage.source, null)
  assert.deepEqual(report.vmLineage.checkpoints[0], {
    epoch: 1,
    status: 'pending',
    sourceProof: null,
    receipts: null,
    mapping: null,
    topology: null,
    publicationTime: null,
  })
  assert.equal(report.vmLineage.branches[0].matchedProof, null)
  assert.equal(report.vmLineage.branches[0].finalObserver, null)
  assert.deepEqual(report.proofs.checkpoints, [{ epoch: 1, status: 'pending', sourceProof: null }])
  assert.deepEqual(report.proofs.branches, [{ branchId: 'br-1', state: 'deciding', matchedProof: null }])
  assert.deepEqual(report.receipts, [{ epoch: 1, status: 'pending', receipts: null }])
  assert.deepEqual(report.outcomes.branches, [{
    branchId: 'br-1',
    state: 'deciding',
    decision: 'commit',
    expectedObserver: 900,
    finalObserver: null,
    match: null,
  }])
  assert.deepEqual(report.timings, { unit: 'ms', samples: [], summary: {} })
  assert.deepEqual(report.inventory, {
    baseline: null,
    after: null,
    diff: null,
    status: 'missing-both',
  })
  assert.deepEqual(report.unknowns, [
    'vmLineage.source',
    'checkpoint.1.sourceProof',
    'checkpoint.1.receipts',
    'checkpoint.1.mapping',
    'outcomes.source.observer',
    'branch.br-1.matchedProof',
    'branch.br-1.finalObserver',
    'timings.pause',
    'timings.branch',
    'timings.cold-query',
    'timings.restored-query',
    'inventory.baseline',
    'inventory.after',
    'inventory.diff',
  ])
})

test('inventory status distinguishes missing baseline, missing after and missing both', () => {
  const snapshot = completeSnapshot()
  const baseline = inventorySnapshot({ machines: ['m-1'] })
  const after = inventorySnapshot({ machines: ['m-1'] })

  const missingAfter = buildReport({
    snapshot,
    timings: fourTimings(),
    inventory: { baseline, after: null },
  })
  assert.equal(missingAfter.inventory.status, 'missing-after')
  assert.equal(missingAfter.inventory.diff, null)
  assert.deepEqual(missingAfter.inventory.baseline, baseline)
  assert.equal(missingAfter.inventory.after, null)
  assert.ok(missingAfter.unknowns.includes('inventory.after'))
  assert.ok(missingAfter.unknowns.includes('inventory.diff'))
  assert.ok(!missingAfter.unknowns.includes('inventory.baseline'))

  const missingBaseline = buildReport({
    snapshot,
    timings: fourTimings(),
    inventory: { baseline: null, after },
  })
  assert.equal(missingBaseline.inventory.status, 'missing-baseline')
  assert.equal(missingBaseline.inventory.diff, null)
  assert.ok(missingBaseline.unknowns.includes('inventory.baseline'))
  assert.ok(missingBaseline.unknowns.includes('inventory.diff'))
  assert.ok(!missingBaseline.unknowns.includes('inventory.after'))

  const missingBoth = buildReport({ snapshot, timings: fourTimings() })
  assert.equal(missingBoth.inventory.status, 'missing-both')
  assert.ok(missingBoth.unknowns.includes('inventory.baseline'))
  assert.ok(missingBoth.unknowns.includes('inventory.after'))
  assert.ok(missingBoth.unknowns.includes('inventory.diff'))
})

test('buildReport validates snapshot shape, evidenceSource, timings and now', () => {
  assert.throws(() => buildReport(), /snapshot/)
  assert.throws(() => buildReport({ snapshot: null }), /snapshot/)
  assert.throws(() => buildReport({ snapshot: { run: fixtureRun() } }), /snapshot\.operations/)
  assert.throws(
    () => buildReport({ snapshot: { ...completeSnapshot(), run: { ...fixtureRun(), id: '' } } }),
    /run\.id/,
  )
  assert.throws(() => buildReport({ snapshot: completeSnapshot(), evidenceSource: 'made-up' }), /evidenceSource/)
  assert.throws(() => buildReport({ snapshot: completeSnapshot(), timings: 'nope' }), /samples/)
  assert.throws(() => buildReport({ snapshot: completeSnapshot(), now: 'later' }), /now/)
  assert.throws(() => buildReport({ snapshot: completeSnapshot(), now: () => '' }), /now\(\)/)
  assert.throws(() => buildReport({ snapshot: completeSnapshot(), secret: 42 }), /secret/)
  assert.deepEqual(EVIDENCE_SOURCES, ['simulated', 'local-postgresql', 'live-virtax', 'unknown'])
  assert.deepEqual(KINDS, ['pause', 'branch', 'cold-query', 'restored-query'])
})

// ---------------------------------------------------------------------------
// 3. Failed attempts
// ---------------------------------------------------------------------------

test('failed attempts and failures are retained with reasons and fallbacks', () => {
  const report = buildReport({ snapshot: completeSnapshot(), timings: fourTimings() })
  assert.deepEqual(
    report.attempts.operations.map(op => [op.requestId, op.state, op.error]),
    [
      ['op-capture', 'succeeded', null],
      ['op-failed', 'failed', 'injected'],
      ['op-blocked', 'blocked', 'source unreachable'],
      ['op-unknown', 'unknown', 'lost reply'],
      ['op-queued', 'queued', null],
    ],
  )
  assert.deepEqual(
    report.attempts.checkpoints.map(cp => [cp.epoch, cp.status]),
    [[1, 'aborted'], [2, 'ready']],
  )
  assert.deepEqual(
    report.attempts.branches.map(branch => [branch.branchId, branch.state]),
    [
      ['br-verified', 'verified'],
      ['br-commit', 'decided'],
      ['br-quarantined', 'quarantined'],
      ['br-unknown', 'unknown'],
    ],
  )
  assert.ok(report.failures.some(entry => entry.kind === 'operation' && entry.id === 'op-failed'))
  assert.ok(report.failures.some(entry => entry.kind === 'operation' && entry.id === 'op-blocked'))
  assert.ok(report.failures.some(entry => entry.kind === 'operation' && entry.id === 'op-unknown'))
  assert.ok(report.failures.some(entry => entry.kind === 'checkpoint' && entry.id === 1))
  assert.ok(report.failures.some(entry => entry.kind === 'branch' && entry.id === 'br-quarantined'))
  assert.ok(report.failures.some(entry => entry.kind === 'branch' && entry.id === 'br-unknown'))
  assert.ok(!report.failures.some(entry => entry.id === 'op-capture' || entry.id === 'op-queued'))

  // Without a matching event, branch failure reason falls back to 'unknown'.
  const snapshot = completeSnapshot()
  snapshot.events = []
  const fallback = buildReport({ snapshot, timings: fourTimings() })
  const branchFailures = fallback.failures.filter(entry => entry.kind === 'branch')
  assert.deepEqual(
    branchFailures.map(entry => [entry.id, entry.reason]),
    [['br-quarantined', 'unknown'], ['br-unknown', 'unknown']],
  )
  const checkpointFailure = fallback.failures.find(entry => entry.kind === 'checkpoint')
  assert.equal(checkpointFailure.reason, null)
})

// ---------------------------------------------------------------------------
// 4. Timings
// ---------------------------------------------------------------------------

test('TimingRecorder records samples against an injected monotonic clock', () => {
  let clock = 1000
  const recorder = new TimingRecorder({ now: () => clock })

  const pauseToken = recorder.start()
  clock += 12.5
  const pause = recorder.stop(pauseToken, { kind: 'pause', name: 'capture-1' })
  assert.deepEqual(pause, { kind: 'pause', ms: 12.5, name: 'capture-1' })

  const branchToken = recorder.start()
  clock += 30
  recorder.stop(branchToken, { kind: 'branch', branchId: 'br-commit' })

  const coldToken = recorder.start()
  clock += 50
  recorder.stop(coldToken, { kind: 'cold-query', name: 'cold-1' })

  const restoredToken = recorder.start()
  clock += 70
  recorder.stop(restoredToken, { kind: 'restored-query', name: 'restored-1' })

  const samples = recorder.samples()
  assert.equal(samples.length, 4)
  assert.deepEqual(samples.map(sample => sample.kind), KINDS)

  // samples() returns a copy.
  samples[0].ms = 999
  samples.push({ kind: 'pause', ms: 1 })
  assert.equal(recorder.samples().length, 4)
  assert.equal(recorder.samples()[0].ms, 12.5)

  recorder.reset()
  assert.deepEqual(recorder.samples(), [])
})

test('TimingRecorder rejects invalid clocks, backwards time and invalid samples', () => {
  assert.throws(() => new TimingRecorder(null), /options/)
  assert.throws(() => new TimingRecorder({ now: 'clock' }), /now/)
  const broken = new TimingRecorder({ now: () => Number.NaN })
  assert.throws(() => broken.start(), /clock/)

  let clock = 100
  const recorder = new TimingRecorder({ now: () => clock })
  const token = recorder.start()
  clock = 90
  assert.throws(() => recorder.stop(token, { kind: 'pause' }), /backwards|invalid/)
  assert.throws(() => recorder.stop({ start: Number.NaN }, { kind: 'pause' }), /token\.start/)
  assert.throws(() => recorder.stop(null, { kind: 'pause' }), /token/)
  clock = 200
  assert.throws(() => recorder.stop(token), /kind/)
  assert.throws(() => recorder.record('pause', -1), /ms/)
  assert.throws(() => recorder.record('pause', Number.NaN), /ms/)
  assert.throws(() => recorder.record('pause', '5'), /ms/)
  assert.throws(() => recorder.record('unknown', 5), /kind/)
  assert.throws(() => recorder.record('pause', 5, { name: '' }), /name/)
  assert.throws(() => recorder.record('pause', 5, { branchId: 7 }), /branchId/)

  // The default clock is performance.now() and never goes backwards.
  const real = new TimingRecorder()
  const started = real.start()
  assert.equal(typeof started.start, 'number')
  assert.ok(Number.isFinite(started.start))
  const sample = real.stop(started, { kind: 'pause' })
  assert.ok(sample.ms >= 0)
})

test('summarizeTimings computes count, median, min, max and conditional nearest-rank p95', () => {
  const odd = summarizeTimings([
    { kind: 'pause', ms: 30 },
    { kind: 'pause', ms: 10 },
    { kind: 'pause', ms: 20 },
  ])
  assert.deepEqual(odd.summary.pause, { count: 3, medianMs: 20, minMs: 10, maxMs: 30 })
  assert.equal('p95Ms' in odd.summary.pause, false)

  const even = summarizeTimings([
    { kind: 'branch', ms: 40 },
    { kind: 'branch', ms: 10 },
    { kind: 'branch', ms: 30 },
    { kind: 'branch', ms: 20 },
  ])
  assert.deepEqual(even.summary.branch, { count: 4, medianMs: 25, minMs: 10, maxMs: 40 })

  const nineteen = summarizeTimings(
    Array.from({ length: 19 }, (_, index) => ({ kind: 'pause', ms: index + 1 })),
  )
  assert.equal(nineteen.summary.pause.count, 19)
  assert.equal('p95Ms' in nineteen.summary.pause, false)

  const twenty = summarizeTimings(
    Array.from({ length: 20 }, (_, index) => ({ kind: 'pause', ms: index + 1 })),
  )
  assert.equal(twenty.summary.pause.count, 20)
  assert.equal(twenty.summary.pause.medianMs, 10.5)
  assert.equal(twenty.summary.pause.p95Ms, 19)

  const forty = summarizeTimings(
    Array.from({ length: 40 }, (_, index) => ({ kind: 'pause', ms: index + 1 })),
  )
  assert.equal(forty.summary.pause.p95Ms, 38)
})

test('summarizeTimings validates samples and rejects malformed input', () => {
  assert.throws(() => summarizeTimings('nope'), /samples/)
  assert.throws(() => summarizeTimings([null]), /samples\[0\]/)
  assert.throws(() => summarizeTimings([{ kind: 'unknown', ms: 1 }]), /kind/)
  for (const ms of [-1, Number.NaN, Number.POSITIVE_INFINITY, '5', null]) {
    assert.throws(() => summarizeTimings([{ kind: 'pause', ms }]), /ms/)
  }
  assert.throws(() => summarizeTimings([{ kind: 'pause', ms: 1, name: '' }]), /name/)
  assert.throws(() => summarizeTimings([{ kind: 'pause', ms: 1, name: 5 }]), /name/)
  assert.throws(() => summarizeTimings([{ kind: 'pause', ms: 1, branchId: '' }]), /branchId/)
})

test('report includes recorded timing samples and summary', () => {
  let clock = 0
  const recorder = new TimingRecorder({ now: () => clock })
  for (const [kind, duration] of [['pause', 10], ['branch', 20], ['cold-query', 30], ['restored-query', 40]]) {
    const token = recorder.start()
    clock += duration
    recorder.stop(token, { kind })
  }
  const report = buildReport({
    snapshot: completeSnapshot(),
    timings: recorder.samples(),
    inventory: {
      baseline: inventorySnapshot(),
      after: inventorySnapshot(),
    },
  })
  assert.equal(report.timings.unit, 'ms')
  assert.equal(report.timings.samples.length, 4)
  assert.deepEqual(report.timings.summary['cold-query'], {
    count: 1,
    medianMs: 30,
    minMs: 30,
    maxMs: 30,
  })
  for (const kind of KINDS) {
    assert.ok(!report.unknowns.includes(`timings.${kind}`))
  }
})

// ---------------------------------------------------------------------------
// 5. Inventory diff
// ---------------------------------------------------------------------------

test('inventory diff reports added machines and removed networks', () => {
  const baseline = inventorySnapshot({ machines: ['m-1'], networks: ['net-1'], disks: ['d-1'] })
  const after = inventorySnapshot({ machines: ['m-1', 'm-2'], networks: [], disks: ['d-1'] })
  const report = buildReport({
    snapshot: completeSnapshot(),
    timings: fourTimings(),
    inventory: { baseline, after },
  })
  assert.equal(report.inventory.status, 'complete')
  assert.equal(report.inventory.diff.match, false)
  assert.equal(report.inventory.diff.cluster.match, true)
  assert.deepEqual(report.inventory.diff.resources.machines, {
    added: ['m-2'],
    removed: [],
    match: false,
  })
  assert.deepEqual(report.inventory.diff.resources.networks, {
    added: [],
    removed: ['net-1'],
    match: false,
  })
  assert.deepEqual(report.inventory.diff.resources.disks, {
    added: [],
    removed: [],
    match: true,
  })
  assert.ok(!report.unknowns.includes('inventory.diff'))

  const identical = buildReport({
    snapshot: completeSnapshot(),
    timings: fourTimings(),
    inventory: { baseline, after: baseline },
  })
  assert.equal(identical.inventory.status, 'complete')
  assert.equal(identical.inventory.diff.match, true)
})

test('invalid inventory snapshots are rejected', () => {
  assert.throws(
    () => buildReport({
      snapshot: completeSnapshot(),
      inventory: { baseline: { version: 2 }, after: null },
    }),
    /inventory\.baseline/,
  )
  const valid = inventorySnapshot({ machines: ['m-1'] })
  assert.throws(
    () => buildReport({
      snapshot: completeSnapshot(),
      inventory: { baseline: valid, after: { version: 1, cluster: {} } },
    }),
    /inventory\.after/,
  )
  assert.throws(
    () => buildReport({ snapshot: completeSnapshot(), inventory: 'nope' }),
    /inventory/,
  )
})

// ---------------------------------------------------------------------------
// 6. Redaction
// ---------------------------------------------------------------------------

test('report redacts sensitive keys and secret strings everywhere', () => {
  const secret = 'super-secret-value-123'
  const snapshot = completeSnapshot()
  snapshot.events.push({
    run: 'run-7',
    seq: 99,
    op: 'op-capture',
    at: '2026-12-26T00:04:00.000Z',
    type: 'test.planted',
    data: {
      ticket: 'tkt-evt',
      secret: 's',
      token: 'tok-evt',
      password: 'pw-evt',
      apiKey: 'api-key-evt',
      credential: 'cred-evt',
      authorization: 'Bearer abc',
      note: `leaked ${secret} value`,
      safe: 'keep-me',
      nested: { ticket: 'tkt-nested', count: 3, ok: true, empty: null },
    },
  })
  snapshot.resources[0].ownerEvidence = { ticket: 'tkt-res', epoch: 2 }
  snapshot.operations[0].payload = {
    type: 'capture',
    name: 'p1',
    ticket: 'tkt-op',
    note: `token ${secret}`,
  }

  const report = buildReport({
    snapshot,
    timings: fourTimings(),
    inventory: {
      baseline: inventorySnapshot(),
      after: inventorySnapshot(),
    },
    secret,
    now: () => '2026-12-26T12:34:56.000Z',
  })

  assert.equal(report.generatedAt, '2026-12-26T12:34:56.000Z')
  const serialized = JSON.stringify(report)
  for (const leaked of [
    secret,
    'tkt-evt',
    'tkt-nested',
    'tok-evt',
    'pw-evt',
    'api-key-evt',
    'cred-evt',
    'Bearer abc',
    'tkt-res',
    'tkt-op',
  ]) {
    assert.ok(!serialized.includes(leaked), `report must not contain ${leaked}`)
  }

  const planted = report.events.find(event => event.type === 'test.planted')
  assert.equal(planted.data.ticket, '[redacted]')
  assert.equal(planted.data.secret, '[redacted]')
  assert.equal(planted.data.token, '[redacted]')
  assert.equal(planted.data.password, '[redacted]')
  assert.equal(planted.data.apiKey, '[redacted]')
  assert.equal(planted.data.credential, '[redacted]')
  assert.equal(planted.data.authorization, '[redacted]')
  assert.equal(planted.data.note, 'leaked [redacted] value')
  assert.equal(planted.data.safe, 'keep-me')
  assert.deepEqual(planted.data.nested, {
    ticket: '[redacted]',
    count: 3,
    ok: true,
    empty: null,
  })
  assert.deepEqual(report.resources[0].ownerEvidence, { ticket: '[redacted]', epoch: 2 })
  assert.equal(report.attempts.operations[0].payload.ticket, '[redacted]')
  assert.equal(report.attempts.operations[0].payload.name, 'p1')
  assert.equal(report.attempts.operations[0].payload.note, 'token [redacted]')
})

test('redactReport preserves non-sensitive structure and ignores empty secrets', () => {
  const input = {
    ticket: 't',
    safe: ['a', 1, true, null, { nested: { password: 'p', keep: 'x' } }],
  }
  assert.deepEqual(redactReport(input), {
    ticket: '[redacted]',
    safe: ['a', 1, true, null, { nested: { password: '[redacted]', keep: 'x' } }],
  })
  assert.deepEqual(redactReport({ note: 'abc' }, ''), { note: 'abc' })
  assert.deepEqual(redactReport({ note: 'abc' }, null), { note: 'abc' })
  assert.deepEqual(redactReport({ note: 'x abc y' }, 'abc'), { note: 'x [redacted] y' })
  assert.deepEqual(redactReport({ APIKey: 'k', Authorization: 'a' }), {
    APIKey: '[redacted]',
    Authorization: '[redacted]',
  })
  assert.equal(redactReport(5, 'abc'), 5)
  assert.equal(redactReport(true, 'abc'), true)
  assert.equal(redactReport(null, 'abc'), null)
})

// ---------------------------------------------------------------------------
// 7. buildRunReport against a real store
// ---------------------------------------------------------------------------

test('buildRunReport reads a real store and reports missing evidence as unknown', () => {
  const store = openStore(':memory:')
  try {
    store.createRun({
      id: 'run-1',
      imageDigest: 'sha256:abc123',
      clusterId: 'cluster-1',
      source: { app: 'source-app', db: 'source-db' },
      debit: 100,
    })
    store.submitCommand({
      requestId: 'req-1',
      runId: 'run-1',
      expectedRevision: 0,
      type: 'capture',
      name: 'p1',
    })
    store.appendEvent('run-1', 'test.planted', { ticket: 'tkt-store' })

    const report = buildRunReport({
      store,
      runId: 'run-1',
      evidenceSource: 'local-postgresql',
      now: () => '2026-12-26T00:00:00.000Z',
    })

    assert.equal(report.version, 1)
    assert.equal(report.redacted, true)
    assert.equal(report.evidenceSource, 'local-postgresql')
    assert.equal(report.generatedAt, '2026-12-26T00:00:00.000Z')
    assert.equal(report.run.id, 'run-1')
    assert.equal(report.revision, 1)
    assert.equal(report.attempts.operations.length, 1)
    assert.equal(report.attempts.operations[0].requestId, 'req-1')
    assert.equal(report.attempts.operations[0].type, 'capture')
    assert.equal(report.attempts.operations[0].state, 'queued')
    assert.deepEqual(report.outcomes.source, { observer: null, expected: 1000, match: null })
    assert.ok(report.unknowns.includes('outcomes.source.observer'))
    assert.equal(report.vmLineage.source, null)
    assert.ok(report.unknowns.includes('vmLineage.source'))
    for (const kind of KINDS) {
      assert.ok(report.unknowns.includes(`timings.${kind}`))
    }
    assert.ok(report.unknowns.includes('inventory.baseline'))
    assert.ok(report.unknowns.includes('inventory.after'))
    assert.ok(report.unknowns.includes('inventory.diff'))
    assert.equal(report.inventory.status, 'missing-both')
    assert.deepEqual(report.timings, { unit: 'ms', samples: [], summary: {} })
    const planted = report.events.find(event => event.type === 'test.planted')
    assert.equal(planted.data.ticket, '[redacted]')
    assert.ok(!JSON.stringify(report).includes('tkt-store'))

    assert.throws(() => buildRunReport({ store, runId: 'missing' }), /not found/)
    assert.throws(() => buildRunReport({ store: null, runId: 'run-1' }), /store/)
  } finally {
    store.close()
  }
})

test('buildRunReport derives timings and inventory from stored events and honors explicit overrides', () => {
  const store = openStore(':memory:')
  try {
    store.createRun({
      id: 'run-1',
      imageDigest: 'sha256:abc123',
      clusterId: 'cluster-1',
      source: { app: 'source-app', db: 'source-db' },
      debit: 100,
    })
    store.appendEvent('run-1', 'timing.sample', { kind: 'pause', ms: 12, epoch: 1 })
    store.appendEvent('run-1', 'timing.sample', { kind: 'cold-query', ms: 30, name: 'source' })
    store.appendEvent('run-1', 'timing.sample', { kind: 'restored-query', ms: 8, branchId: 'br-1' })
    store.appendEvent('run-1', 'timing.sample', { kind: 'branch', ms: 20, branchId: 'br-1' })
    store.appendEvent('run-1', 'inventory.baseline', {
      snapshot: inventorySnapshot({ machines: [], networks: [] }),
    })
    store.appendEvent('run-1', 'inventory.after', {
      snapshot: inventorySnapshot({ machines: [], networks: [] }),
    })

    const derived = buildRunReport({
      store,
      runId: 'run-1',
      evidenceSource: 'simulated',
      now: () => '2026-12-26T00:00:00.000Z',
    })
    assert.equal(derived.timings.samples.length, 4)
    assert.deepEqual(derived.timings.samples, [
      { kind: 'pause', ms: 12 },
      { kind: 'cold-query', ms: 30, name: 'source' },
      { kind: 'restored-query', ms: 8, branchId: 'br-1' },
      { kind: 'branch', ms: 20, branchId: 'br-1' },
    ])
    for (const kind of KINDS) {
      assert.ok(derived.timings.summary[kind], `missing timing summary for ${kind}`)
      assert.ok(!derived.unknowns.includes(`timings.${kind}`))
    }
    assert.equal(derived.inventory.status, 'complete')
    assert.equal(derived.inventory.diff.match, true)
    assert.ok(!derived.unknowns.includes('inventory.diff'))

    // Explicit timings and inventory override the derived events.
    const explicitBaseline = inventorySnapshot({ machines: ['m-1'] })
    const explicitAfter = inventorySnapshot({ machines: [] })
    const overridden = buildRunReport({
      store,
      runId: 'run-1',
      evidenceSource: 'simulated',
      timings: [{ kind: 'pause', ms: 99 }],
      inventory: { baseline: explicitBaseline, after: explicitAfter },
      now: () => '2026-12-26T00:00:00.000Z',
    })
    assert.deepEqual(overridden.timings.samples, [{ kind: 'pause', ms: 99 }])
    assert.deepEqual(overridden.inventory.baseline, explicitBaseline)
    assert.deepEqual(overridden.inventory.after, explicitAfter)
    assert.equal(overridden.inventory.diff.match, false)
  } finally {
    store.close()
  }
})
