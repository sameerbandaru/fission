import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter, ProviderError } from '../virtax/adapter.mjs'
import { openStore, ValidationError, RevisionConflictError } from '../store/store.mjs'
import { captureCheckpoint, sourceTopology } from './capture.mjs'
import { restoreBranches } from './restore.mjs'
import { decideBranch } from './decide.mjs'
import { previewCleanup, reconcileRun, ReconcileError } from './reconcile.mjs'
import { destroyRun, teardownOrder, DestroyError } from './destroy.mjs'

const IMAGE = 'docker.io/example/fission:latest'
const RUN_ID = 'run-1'
const DEBIT = 100

const SAMPLE_PROOF = {
  version: 1,
  appPid: 1,
  nonce: 'a'.repeat(32),
  backendPid: 2,
  xid: '123',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 1000 - DEBIT,
}

function makeClock(start = '2026-12-26T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

async function startEnv({ debit = DEBIT, fileStore = false } = {}) {
  const dir = fileStore ? mkdtempSync(join(tmpdir(), 'fission-f21-')) : null
  const storePath = dir ? join(dir, 'store.sqlite') : ':memory:'
  const roles = new Map()
  const guests = new Map()
  const balances = new Map()
  const pairDb = new Map()
  const counts = {
    arms: 0,
    seals: 0,
    inspections: 0,
    statuses: 0,
    decisions: { commit: 0, rollback: 0, extra: 0 },
  }
  const removals = []
  let next = 0
  let dbMachine = null
  let linkGeneration = 0
  let time = 0

  const plane = await control({
    exec({ machine, command }) {
      const op = command[3]
      if (!roles.has(machine)) roles.set(machine, next++ % 2 ? 'app' : 'db')
      const role = roles.get(machine)
      if (!guests.has(machine)) {
        guests.set(machine, { role, phase: 'open', epoch: 0, generation: 0 })
      }
      const g = guests.get(machine)
      let value = true
      if (op === 'ping') {
        value = role
      } else if (op === 'listen') {
        dbMachine = machine
        linkGeneration += 1
        g.phase = 'open'
        g.epoch = 0
        g.generation = linkGeneration
      } else if (op === 'join') {
        pairDb.set(machine, dbMachine)
        g.phase = 'open'
        g.epoch = 0
        g.generation = linkGeneration
        value = true
      } else if (op === 'joined') {
        g.phase = 'open'
        g.epoch = 0
        g.generation = linkGeneration
      } else if (op === 'status') {
        counts.statuses += 1
        value = { role: g.role, phase: g.phase, epoch: g.epoch, generation: g.generation }
      } else if (op === 'arm') {
        counts.arms += 1
        const epoch = Number(command[4])
        const gen = Number(command[5])
        const peer = command[6]
        if (g.phase !== 'open') throw new Error(`guest ${role} cannot arm in phase ${g.phase}`)
        if (gen !== g.generation) {
          throw new Error(`guest ${role} generation ${g.generation} does not match ${gen}`)
        }
        if (peer !== (role === 'app' ? 'db' : 'app')) throw new Error(`guest ${role} peer ${peer} is invalid`)
        g.phase = 'armed'
        g.epoch = epoch
        value = { role, phase: 'armed', epoch, generation: gen }
      } else if (op === 'disarm') {
        const epoch = Number(command[4])
        if (g.phase === 'armed' && g.epoch !== epoch) {
          throw new Error(`guest ${role} epoch ${g.epoch} does not match disarm ${epoch}`)
        }
        g.phase = 'open'
        g.epoch = 0
        value = true
      } else if (op === 'seal') {
        counts.seals += 1
        const epoch = Number(command[4])
        if (g.phase !== 'armed') throw new Error(`guest ${role} cannot seal in phase ${g.phase}`)
        if (g.epoch !== epoch) throw new Error(`guest ${role} epoch ${g.epoch} does not match seal ${epoch}`)
        g.phase = 'sealed'
        value = { role, epoch, generation: g.generation, sent: 5, received: 5 }
      } else if (op === 'inspect') {
        counts.inspections += 1
        value = { ...SAMPLE_PROOF, balance: 1000 - debit }
      } else if (op === 'balance') {
        value = balances.get(machine) ?? 1000
      } else if (op === 'commit') {
        counts.decisions.commit += 1
        balances.set(pairDb.get(machine) ?? dbMachine, 1000 - debit)
        value = true
      } else if (op === 'rollback') {
        counts.decisions.rollback += 1
        balances.set(pairDb.get(machine) ?? dbMachine, 1000)
        value = true
      } else if (op === 'extra') {
        counts.decisions.extra += 1
        balances.set(pairDb.get(machine) ?? dbMachine, 800 - debit)
        value = true
      }
      return { output: JSON.stringify({ value }) }
    },
  })
  const c = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  const rawAdapter = createAdapter(c, {
    now: () => time,
    sleep: async ms => {
      time += ms
    },
    log: () => {},
  })
  const adapter = {
    ...rawAdapter,
    removeMachine: async id => {
      removals.push({ kind: 'vm', id })
      return rawAdapter.removeMachine(id)
    },
    removeDisk: async id => {
      removals.push({ kind: 'disk', id })
      return rawAdapter.removeDisk(id)
    },
    removeNetwork: async id => {
      removals.push({ kind: 'network', id })
      return rawAdapter.removeNetwork(id)
    },
    removePoint: async id => {
      removals.push({ kind: 'point', id })
      return rawAdapter.removePoint(id)
    },
  }
  let store = openStore(storePath, { now: makeClock() })
  const source = await adapter.createPair({
    label: 'source',
    name: 'fission-test-source',
    image: IMAGE,
    debit,
  })
  store.createRun({
    id: RUN_ID,
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: source.resources.vms.app, db: source.resources.vms.db },
    debit,
  })

  const env = {
    plane,
    c,
    adapter,
    get store() {
      return store
    },
    source,
    guests,
    counts,
    removals,
    balances,
    revision: () => store.getRun(RUN_ID).revision,
    capture: (overrides = {}) => captureCheckpoint({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-1',
      expectedRevision: store.getRun(RUN_ID).revision,
      source,
      name: 'fission-test',
      failAt: null,
      ...overrides,
    }),
    restore: (overrides = {}) => restoreBranches({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-2',
      expectedRevision: store.getRun(RUN_ID).revision,
      checkpointId: `${RUN_ID}:1`,
      count: 2,
      ...overrides,
    }),
    decide: (overrides = {}) => decideBranch({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'dec-req-1',
      expectedRevision: store.getRun(RUN_ID).revision,
      branchId: 'br-req-2-1',
      decision: 'commit',
      failAt: null,
      ...overrides,
    }),
    reopen() {
      store.close()
      store = openStore(storePath, { now: makeClock() })
      return store
    },
    async close() {
      try {
        store.close()
      } catch {}
      await c.close()
      await plane.close()
      if (dir) rmSync(dir, { recursive: true, force: true })
    },
  }
  return env
}

// Simulate a crash midway through capture: intent + epoch + armed guests + one
// recorded point, then the store is closed without abort or publish.
async function simulateCaptureCrash(env, {
  requestId = 'cap-crash',
  arm = true,
  pointRoles = ['db'],
} = {}) {
  const store = env.store
  const adapter = env.adapter
  store.submitCommand({
    requestId,
    runId: RUN_ID,
    expectedRevision: store.getRun(RUN_ID).revision,
    type: 'capture',
    name: 'fission-test',
  })
  store.setOperationState(requestId, 'running')
  const run = store.getRun(RUN_ID)
  const inside = 1000 - run.debit
  const proof = await adapter.inspect(env.source, inside)
  const { epoch } = store.beginCapture({
    runId: RUN_ID,
    requestId,
    proof,
    topology: sourceTopology(env.source),
  })
  if (arm) {
    const statuses = {}
    for (const role of ['app', 'db']) {
      statuses[role] = await adapter.rpc(env.source[role], 'status')
    }
    const generation = statuses.app.generation
    for (const [role, peer] of [['app', 'db'], ['db', 'app']]) {
      await adapter.rpc(env.source[role], 'arm', String(epoch), String(generation), peer)
      store.appendEvent(
        RUN_ID,
        'participant.armed',
        { role, epoch, generation },
        { operationId: requestId },
      )
    }
  }
  const points = []
  for (const role of pointRoles) {
    const point = await adapter.capture(env.source[role], `fission-test-${role}`)
    store.addResource({
      operationId: requestId,
      logicalName: `${role}-point`,
      kind: 'point',
      providerId: point.id,
      dependencies: [env.source.resources.vms[role]],
      ownerEvidence: { epoch, of: env.source[role].id },
    })
    store.appendEvent(
      RUN_ID,
      'point.requested',
      { role, point: point.id, of: env.source[role].id, epoch },
      { operationId: requestId },
    )
    points.push({ role, id: point.id })
  }
  return { epoch, points, requestId }
}

function idsOfResource(resources, predicate) {
  return resources.filter(predicate).map(resource => resource.providerId)
}

// ---------------------------------------------------------------------------
// Pure helpers and error classes
// ---------------------------------------------------------------------------

test('teardownOrder removes child VMs, disks, networks, points, then the source in reverse dependency order', () => {
  const owned = [
    { kind: 'point', id: 'p1', dependencies: ['svm'] },
    { kind: 'network', id: 'cnet', dependencies: [] },
    { kind: 'disk', id: 'cdisk', dependencies: ['p1'] },
    { kind: 'vm', id: 'cvm', dependencies: ['p1boot', 'cnet'] },
    { kind: 'vm', id: 'svm', dependencies: ['sdisk', 'snet'] },
    { kind: 'disk', id: 'sdisk', dependencies: ['snet'] },
    { kind: 'network', id: 'snet', dependencies: [] },
  ]
  assert.deepEqual(
    teardownOrder(owned).map(entry => entry.id),
    ['cvm', 'cdisk', 'cnet', 'p1', 'svm', 'sdisk', 'snet'],
  )
})

test('teardownOrder prefers VMs over disks among ready nodes and breaks cycles in reverse input order', () => {
  const tied = [
    { kind: 'vm', id: 'v1', dependencies: [] },
    { kind: 'vm', id: 'v2', dependencies: [] },
    { kind: 'disk', id: 'd1', dependencies: [] },
  ]
  assert.deepEqual(teardownOrder(tied).map(entry => entry.id), ['v2', 'v1', 'd1'])

  const cyclic = [
    { kind: 'vm', id: 'A', dependencies: ['B'] },
    { kind: 'disk', id: 'B', dependencies: ['A'] },
  ]
  assert.deepEqual(teardownOrder(cyclic).map(entry => entry.id), ['B', 'A'])
})

test('DestroyError and ReconcileError merge provider IDs and validate status', () => {
  const cause = Object.assign(new Error('inner'), { providerIds: ['p1', 'p2', ''] })
  const destroyError = new DestroyError('outer', {
    providerIds: ['p1', 'p3', 'p3', '', 42],
    unresolved: [{ kind: 'vm', id: 'p1', reason: 'boom' }],
    cause,
  })
  assert.equal(destroyError.name, 'DestroyError')
  assert.deepEqual(destroyError.providerIds, ['p1', 'p3', 'p2'])
  assert.deepEqual(destroyError.unresolved, [{ kind: 'vm', id: 'p1', reason: 'boom' }])
  assert.equal(destroyError.cause, cause)

  assert.throws(() => new ReconcileError('bad', { status: 'failed' }), Error)
  assert.throws(() => new ReconcileError('bad', {}), Error)
  const reconcileError = new ReconcileError('blocked', {
    status: 'blocked',
    providerIds: ['q1', 'q1', ''],
    unresolved: [{ kind: 'point', id: 'q2', reason: 'unknown' }],
    cause,
  })
  assert.equal(reconcileError.name, 'ReconcileError')
  assert.equal(reconcileError.status, 'blocked')
  assert.deepEqual(reconcileError.providerIds, ['q1', 'p1', 'p2'])
  assert.deepEqual(reconcileError.unresolved, [{ kind: 'point', id: 'q2', reason: 'unknown' }])
  assert.equal(reconcileError.cause, cause)
})

// ---------------------------------------------------------------------------
// 1. Interrupted capture after point allocation converges
// ---------------------------------------------------------------------------

test('interrupted capture after point allocation resumes the source, removes the orphan point and converges', async () => {
  const env = await startEnv({ fileStore: true })
  try {
    const crash = await simulateCaptureCrash(env, { arm: true, pointRoles: ['db'] })
    const pointId = crash.points[0].id
    assert.equal(crash.epoch, 1)
    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'capturing')
    assert.equal(env.store.getOperation(crash.requestId).state, 'running')
    assert.ok(env.plane.state.points.has(pointId))
    assert.equal(env.store.resources().find(r => r.providerId === pointId).lifecycle, 'created')

    // Crash: close the store without abort or publish, then reopen it.
    env.reopen()
    const first = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-1',
      expectedRevision: env.revision(),
    })
    assert.equal(first.duplicate, false)
    assert.deepEqual(first.removedPoints, [pointId])
    assert.equal(first.operation.state, 'succeeded')
    assert.equal(first.operation.error, null)
    assert.deepEqual(first.unresolved, [])
    assert.equal(first.preview.ok, true)

    const captureClass = first.classifications.find(item => item.requestId === crash.requestId)
    assert.equal(captureClass.type, 'capture')
    assert.equal(captureClass.from, 'running')
    assert.equal(captureClass.to, 'failed')
    assert.equal(captureClass.epoch, 1)
    assert.deepEqual(captureClass.removedPoints, [pointId])

    const checkpoint = env.store.checkpoint(RUN_ID, 1)
    assert.equal(checkpoint.status, 'aborted')
    assert.notEqual(checkpoint.status, 'ready')
    const operation = env.store.getOperation(crash.requestId)
    assert.equal(operation.state, 'failed')
    assert.equal(operation.error, 'interrupted capture reconciled')
    assert.equal(env.store.getRun(RUN_ID).phase, 'source')
    assert.ok(env.store.events(RUN_ID).some(event =>
      event.type === 'source.resumed' && event.op === crash.requestId && event.data.epoch === 1))

    assert.equal(env.plane.state.points.has(pointId), false)
    assert.equal(env.store.resources().find(r => r.providerId === pointId).lifecycle, 'removed')

    // Preview shows only present owned source resources; no owned points, no foreign.
    assert.ok(first.preview.present.includes(env.source.resources.network))
    assert.ok(first.preview.present.includes(env.source.resources.vms.app))
    assert.ok(first.preview.present.includes(env.source.resources.disks.db))
    assert.equal(first.preview.present.includes(pointId), false)
    assert.deepEqual(first.preview.missing, [])
    assert.deepEqual(first.preview.foreign, { machines: [], disks: [], networks: [], points: [] })
    assert.equal(first.preview.owned.some(entry => entry.kind === 'point'), false)

    // Second reconcile with a fresh request ID and current revision converges with no writes.
    const countsBefore = JSON.parse(JSON.stringify(env.counts))
    const removalsBefore = env.removals.length
    const second = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-2',
      expectedRevision: env.revision(),
    })
    assert.equal(second.duplicate, false)
    assert.deepEqual(second.classifications, [])
    assert.deepEqual(second.removedPoints, [])
    assert.equal(second.operation.state, 'succeeded')
    assert.deepEqual(second.preview, first.preview)
    assert.deepEqual(env.counts, countsBefore)
    assert.equal(env.removals.length, removalsBefore)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 2. Interrupted capture with unprovable source resume stays blocked
// ---------------------------------------------------------------------------

for (const variant of ['throws', 'mismatch']) {
  test(`interrupted capture with unprovable resume (${variant}) blocks and never removes the point`, async () => {
    const env = await startEnv({ fileStore: true })
    try {
      const crash = await simulateCaptureCrash(env, { arm: true, pointRoles: ['db'] })
      const pointId = crash.points[0].id
      env.reopen()

      const failingAdapter = {
        ...env.adapter,
        async inspect() {
          if (variant === 'throws') {
            throw new ProviderError('inspect unavailable', {
              providerIds: [env.source.resources.vms.app, env.source.resources.vms.db],
            })
          }
          return { ...SAMPLE_PROOF, nonce: 'b'.repeat(32) }
        },
      }

      const first = await reconcileRun({
        store: env.store,
        adapter: failingAdapter,
        runId: RUN_ID,
        requestId: 'rec-1',
        expectedRevision: env.revision(),
      })
      assert.equal(first.duplicate, false)
      assert.equal(first.operation.state, 'blocked')
      assert.match(first.operation.error, /reconcile blocked/)
      assert.deepEqual(first.removedPoints, [])
      assert.equal(env.removals.length, 0)
      assert.equal(first.preview.ok, true)
      assert.ok(first.preview.present.includes(pointId))

      const checkpoint = env.store.checkpoint(RUN_ID, 1)
      assert.equal(checkpoint.status, 'blocked')
      const captureOperation = env.store.getOperation(crash.requestId)
      assert.equal(captureOperation.state, 'blocked')
      assert.match(captureOperation.error, /capture blocked during reconcile/)

      const captureClass = first.classifications.find(item => item.requestId === crash.requestId)
      assert.equal(captureClass.type, 'capture')
      assert.equal(captureClass.to, 'blocked')
      assert.deepEqual(captureClass.pointIds, [pointId])
      assert.ok(first.unresolved.some(item => item.kind === 'point' && item.id === pointId))
      assert.ok(first.providerIds.includes(pointId))
      assert.ok(first.providerIds.includes(env.source.resources.vms.app))
      assert.ok(first.providerIds.includes(env.source.resources.vms.db))

      // The orphan point is untouched in the provider and the store.
      assert.ok(env.plane.state.points.has(pointId))
      assert.equal(env.store.resources().find(r => r.providerId === pointId).lifecycle, 'created')

      // A second reconcile stays blocked and still does not delete the point.
      const second = await reconcileRun({
        store: env.store,
        adapter: failingAdapter,
        runId: RUN_ID,
        requestId: 'rec-2',
        expectedRevision: env.revision(),
      })
      assert.equal(second.operation.state, 'blocked')
      assert.deepEqual(second.removedPoints, [])
      assert.equal(env.removals.length, 0)
      assert.ok(env.plane.state.points.has(pointId))
      assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'blocked')
      assert.equal(env.store.getOperation(crash.requestId).state, 'blocked')
      assert.ok(second.unresolved.some(item => item.kind === 'point' && item.id === pointId))
    } finally {
      await env.close()
    }
  })
}

// ---------------------------------------------------------------------------
// 3. Interrupted decision: recover from the observer only, never dispatch
// ---------------------------------------------------------------------------

test('interrupted decision recovers a committed branch from the observer and marks an ambiguous rollback unknown without dispatch', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 3 })
    const branch1 = env.store.branch('br-req-2-1')
    const branch2 = env.store.branch('br-req-2-2')
    const branch3 = env.store.branch('br-req-2-3')

    // Branch 1: commit dispatched before crash (observer already 900).
    env.store.submitCommand({
      requestId: 'dec-crash-1',
      runId: RUN_ID,
      expectedRevision: env.revision(),
      type: 'decision',
      branchId: 'br-req-2-1',
      decision: 'commit',
    })
    env.store.setOperationState('dec-crash-1', 'running')
    env.store.beginDecision('br-req-2-1', {
      decision: 'commit',
      intent: { requestId: 'dec-crash-1', expectedObserver: 900 },
    })
    env.balances.set(branch1.mapping.vms.db, 900)

    // Branch 2: rollback intent with an ambiguous observer (1000 for rollback).
    env.store.submitCommand({
      requestId: 'dec-crash-2',
      runId: RUN_ID,
      expectedRevision: env.revision(),
      type: 'decision',
      branchId: 'br-req-2-2',
      decision: 'rollback',
    })
    env.store.setOperationState('dec-crash-2', 'running')
    env.store.beginDecision('br-req-2-2', {
      decision: 'rollback',
      intent: { requestId: 'dec-crash-2', expectedObserver: 1000 },
    })

    // Branch 3: an orphaned deciding intent with no operation row (commit, observer 900).
    env.store.beginDecision('br-req-2-3', {
      decision: 'commit',
      intent: { requestId: 'manual-intent', expectedObserver: 900 },
    })
    env.balances.set(branch3.mapping.vms.db, 900)

    const first = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-1',
      expectedRevision: env.revision(),
    })

    // Branch 1 recovered as decided from the observer.
    const recovered = env.store.branch('br-req-2-1')
    assert.equal(recovered.state, 'decided')
    assert.deepEqual(recovered.decisionReceipt, { recovered: true, observer: 900, reconciled: true })
    assert.equal(recovered.finalObserver, 900)
    assert.equal(env.store.getOperation('dec-crash-1').state, 'succeeded')
    const class1 = first.classifications.find(item => item.requestId === 'dec-crash-1')
    assert.equal(class1.to, 'decided')
    assert.equal(class1.recovered, true)
    assert.equal(class1.observer, 900)

    // Branch 2 stays unknown; the decision operation is unknown.
    const ambiguous = env.store.branch('br-req-2-2')
    assert.equal(ambiguous.state, 'unknown')
    assert.equal(ambiguous.decisionReceipt, null)
    assert.equal(ambiguous.finalObserver, 1000)
    const op2 = env.store.getOperation('dec-crash-2')
    assert.equal(op2.state, 'unknown')
    assert.match(op2.error, /reconciled without conclusive observer/)
    const class2 = first.classifications.find(item => item.requestId === 'dec-crash-2')
    assert.equal(class2.to, 'unknown')
    assert.equal(class2.observer, 1000)

    // Branch 3 orphaned intent is also recovered from the observer.
    const orphan = env.store.branch('br-req-2-3')
    assert.equal(orphan.state, 'decided')
    assert.deepEqual(orphan.decisionReceipt, { recovered: true, observer: 900, reconciled: true })
    const class3 = first.classifications.find(item => item.branchId === 'br-req-2-3')
    assert.equal(class3.orphaned, true)
    assert.equal(class3.requestId, 'manual-intent')
    assert.equal(class3.to, 'decided')

    // No decision was dispatched at any point.
    assert.equal(env.counts.decisions.commit, 0)
    assert.equal(env.counts.decisions.rollback, 0)
    assert.equal(env.counts.decisions.extra, 0)
    assert.equal(first.operation.state, 'blocked')
    assert.ok(first.unresolved.some(item => item.kind === 'decision' && item.id === 'br-req-2-2'))

    // Second reconcile still never dispatches; branch 2 remains unknown.
    const second = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-2',
      expectedRevision: env.revision(),
    })
    assert.equal(second.operation.state, 'blocked')
    assert.equal(env.counts.decisions.commit, 0)
    assert.equal(env.counts.decisions.rollback, 0)
    assert.equal(env.store.branch('br-req-2-2').state, 'unknown')
    assert.equal(env.store.getOperation('dec-crash-2').state, 'unknown')
    assert.equal(env.store.branch('br-req-2-1').state, 'decided')
    assert.equal(env.store.getOperation('dec-crash-1').state, 'succeeded')
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 4. Interrupted fork quarantines created branches and keeps resources
// ---------------------------------------------------------------------------

test('interrupted fork quarantines created branches, fails the fork operation and keeps child resources', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    const net = await env.c.network.create({ name: 'fission-child-1' })
    env.store.submitCommand({
      requestId: 'fork-crash',
      runId: RUN_ID,
      expectedRevision: env.revision(),
      type: 'fork',
      checkpointId: `${RUN_ID}:1`,
      count: 2,
    })
    env.store.setOperationState('fork-crash', 'running')
    env.store.saveBranch({
      branchId: 'br-fork-crash-1',
      runId: RUN_ID,
      checkpointId: `${RUN_ID}:1`,
      state: 'created',
    })
    env.store.addResource({
      operationId: 'fork-crash',
      logicalName: 'child-1-network',
      kind: 'network',
      providerId: net.id,
    })

    const result = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-1',
      expectedRevision: env.revision(),
    })
    assert.equal(result.operation.state, 'succeeded')
    assert.deepEqual(result.removedPoints, [])
    assert.equal(env.removals.length, 0)

    const branch = env.store.branch('br-fork-crash-1')
    assert.equal(branch.state, 'quarantined')
    const operation = env.store.getOperation('fork-crash')
    assert.equal(operation.state, 'failed')
    assert.equal(operation.error, 'interrupted during restore')
    const classification = result.classifications.find(item => item.requestId === 'fork-crash')
    assert.equal(classification.type, 'fork')
    assert.equal(classification.to, 'failed')
    assert.deepEqual(classification.quarantined, ['br-fork-crash-1'])

    // Child resources are kept and remain visible in the preview.
    assert.ok(env.plane.state.networks.has(net.id))
    assert.equal(env.store.resources().find(r => r.providerId === net.id).lifecycle, 'created')
    assert.ok(result.preview.present.includes(net.id))
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 5. Inventory preview
// ---------------------------------------------------------------------------

test('previewCleanup classifies owned present/missing entries and lists foreign resources without mutating', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 2 })
    const foreign = await env.adapter.createPair({
      label: 'foreign',
      name: 'fission-foreign',
      image: IMAGE,
      debit: DEBIT,
    })

    const planeSizes = () => ({
      machines: env.plane.state.machines.size,
      disks: env.plane.state.disks.size,
      networks: env.plane.state.networks.size,
      points: env.plane.state.points.size,
    })
    const beforeSizes = planeSizes()
    const beforeSnapshot = env.store.snapshot(RUN_ID)
    const beforeRemovals = env.removals.length

    const preview = await previewCleanup({ store: env.store, adapter: env.adapter, runId: RUN_ID })
    assert.equal(preview.ok, true)
    assert.equal(preview.owned.length, 17)
    for (const entry of preview.owned) {
      assert.equal(typeof entry.kind, 'string')
      assert.equal(typeof entry.id, 'string')
      assert.equal(typeof entry.logicalName, 'string')
      assert.equal(typeof entry.lifecycle, 'string')
      assert.ok(Array.isArray(entry.dependencies))
      assert.equal(typeof entry.synthetic, 'boolean')
      assert.equal(typeof entry.present, 'boolean')
    }
    const synthetic = preview.owned.filter(entry => entry.synthetic)
    assert.deepEqual(
      synthetic.map(entry => [entry.kind, entry.logicalName]),
      [
        ['network', 'source-network'],
        ['disk', 'source-app-disk'],
        ['disk', 'source-db-disk'],
        ['vm', 'source-app-vm'],
        ['vm', 'source-db-vm'],
      ],
    )
    assert.deepEqual(
      synthetic.find(entry => entry.logicalName === 'source-app-vm').dependencies,
      [env.source.resources.disks.app, env.source.resources.network],
    )
    assert.deepEqual(preview.missing, [])
    assert.equal(preview.present.length, 17)

    // Foreign resources are listed by kind and never include owned IDs.
    assert.deepEqual(
      [...preview.foreign.machines].sort(),
      [foreign.resources.vms.app, foreign.resources.vms.db].sort(),
    )
    assert.deepEqual(preview.foreign.networks, [foreign.resources.network])
    assert.deepEqual(preview.foreign.points, [])
    assert.ok(preview.foreign.disks.includes(foreign.resources.disks.app))
    assert.ok(preview.foreign.disks.includes(foreign.resources.disks.db))
    const ownedIds = new Set(preview.owned.map(entry => entry.id))
    for (const ids of Object.values(preview.foreign)) {
      for (const id of ids) assert.equal(ownedIds.has(id), false)
    }

    // No mutation occurred.
    assert.deepEqual(planeSizes(), beforeSizes)
    assert.deepEqual(env.store.snapshot(RUN_ID), beforeSnapshot)
    assert.equal(env.removals.length, beforeRemovals)

    // An owned resource missing from live inventory is classified missing, not foreign.
    const branch = env.store.branch('br-req-2-1')
    const missingDisk = branch.mapping.disks.app
    env.plane.state.disks.delete(missingDisk)
    const after = await previewCleanup({ store: env.store, adapter: env.adapter, runId: RUN_ID })
    assert.equal(after.ok, true)
    assert.ok(after.missing.includes(missingDisk))
    assert.equal(after.present.includes(missingDisk), false)
    assert.equal(after.foreign.disks.includes(missingDisk), false)
    assert.equal(after.owned.find(entry => entry.id === missingDisk).present, false)
  } finally {
    await env.close()
  }
})

test('previewCleanup returns ok false with provider IDs and no presence classification when inventory fails', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 1 })
    const partial = { machines: [], disks: [], networks: [], points: [], failed: ['disks'] }
    const failingAdapter = {
      ...env.adapter,
      async inventory() {
        throw new ProviderError('inventory read failed for disks', {
          providerIds: ['d1', 'd2'],
          partial,
        })
      },
    }
    const preview = await previewCleanup({ store: env.store, adapter: failingAdapter, runId: RUN_ID })
    assert.equal(preview.ok, false)
    assert.match(preview.error, /inventory read failed for disks/)
    assert.deepEqual(preview.providerIds, ['d1', 'd2'])
    assert.deepEqual(preview.partial, partial)
    assert.equal(preview.owned.length, 12)
    for (const entry of preview.owned) {
      assert.equal(Object.hasOwn(entry, 'present'), false)
    }
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 6. Teardown reverse order
// ---------------------------------------------------------------------------

test('destroyRun removes child VMs, disks, networks, points, then source resources and leaves foreign resources untouched', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 3 })
    await env.decide({ branchId: 'br-req-2-1', decision: 'commit' })
    assert.equal(env.store.branch('br-req-2-1').state, 'decided')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    assert.equal(env.store.branch('br-req-2-3').state, 'verified')

    const foreign = await env.adapter.createPair({
      label: 'foreign',
      name: 'fission-foreign',
      image: IMAGE,
      debit: DEBIT,
    })
    const foreignIds = [
      foreign.resources.network,
      foreign.resources.vms.app,
      foreign.resources.vms.db,
      foreign.resources.disks.app,
      foreign.resources.disks.db,
    ]

    const branches = env.store.branches(RUN_ID)
    const childVms = branches.flatMap(branch => [branch.mapping.vms.app, branch.mapping.vms.db])
    const childDisks = branches.flatMap(branch => [branch.mapping.disks.app, branch.mapping.disks.db])
    const childNetworks = branches.map(branch => branch.mapping.network)
    const checkpoint = env.store.checkpoint(RUN_ID, 1)
    const pointIds = [checkpoint.mapping.app.point, checkpoint.mapping.db.point]
    const sourceVms = [env.source.resources.vms.app, env.source.resources.vms.db]
    const sourceDisks = [env.source.resources.disks.app, env.source.resources.disks.db]
    const sourceNetwork = env.source.resources.network

    env.removals.length = 0
    const result = await destroyRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'destroy-1',
      expectedRevision: env.revision(),
      confirm: RUN_ID,
    })

    assert.equal(result.duplicate, false)
    assert.deepEqual(result.unresolved, [])
    assert.deepEqual(result.alreadyMissing, [])
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.operation.error, null)
    assert.equal(result.removed.length, 22)
    assert.equal(env.removals.length, 22)

    const calls = env.removals
    const indexOf = id => calls.findIndex(call => call.id === id)
    const maxIndex = ids => Math.max(...ids.map(indexOf))
    const minIndex = ids => Math.min(...ids.map(indexOf))
    for (const id of [...childVms, ...childDisks, ...childNetworks, ...pointIds, ...sourceVms, ...sourceDisks, sourceNetwork]) {
      assert.ok(indexOf(id) >= 0, `expected ${id} to be removed`)
    }
    assert.ok(maxIndex(childVms) < minIndex(childDisks), 'child VMs before child disks')
    assert.ok(maxIndex(childDisks) < minIndex(childNetworks), 'child disks before child networks')
    assert.ok(maxIndex(childNetworks) < minIndex(pointIds), 'child networks before points')
    assert.ok(maxIndex(pointIds) < minIndex(sourceVms), 'points before source VMs')
    assert.ok(maxIndex(sourceVms) < minIndex(sourceDisks), 'source VMs before source disks')
    assert.ok(maxIndex(sourceDisks) < minIndex([sourceNetwork]), 'source disks before source network')

    // Foreign resources survive and are reported.
    for (const id of foreignIds) {
      assert.equal(indexOf(id), -1, `foreign ${id} must never be removed`)
    }
    for (const id of [foreign.resources.vms.app, foreign.resources.vms.db]) {
      assert.ok(result.foreign.machines.includes(id))
      assert.ok(env.plane.state.machines.has(id))
    }
    assert.ok(result.foreign.networks.includes(foreign.resources.network))
    assert.ok(env.plane.state.networks.has(foreign.resources.network))
    for (const id of [foreign.resources.disks.app, foreign.resources.disks.db]) {
      assert.ok(result.foreign.disks.includes(id))
      assert.ok(env.plane.state.disks.has(id))
    }
    assert.deepEqual(result.foreign.points, [])

    // Inventory after teardown holds only the foreign resources.
    assert.deepEqual([...env.plane.state.machines.keys()].sort(),
      [foreign.resources.vms.app, foreign.resources.vms.db].sort())
    assert.deepEqual([...env.plane.state.networks.keys()], [foreign.resources.network])
    assert.deepEqual([...env.plane.state.disks.keys()].sort(),
      [foreign.resources.disks.app, foreign.resources.disks.db].sort())
    assert.equal(env.plane.state.points.size, 0)
    assert.equal(result.inventory.ok, true)
    assert.deepEqual([...result.inventory.remaining.machines].sort(),
      [foreign.resources.vms.app, foreign.resources.vms.db].sort())
    assert.deepEqual(result.inventory.remaining.networks, [foreign.resources.network])
    assert.deepEqual(result.inventory.remaining.points, [])

    // Every stored owned resource is marked removed.
    for (const resource of env.store.resources()) {
      assert.equal(resource.lifecycle, 'removed')
    }
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 7. Confirmation mismatch, stale revision and duplicate request ID
// ---------------------------------------------------------------------------

test('destroyRun rejects confirm mismatch and stale revision before deletion; duplicate returns without new deletions', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 1 })
    const revision = env.revision()
    const snapshotBefore = env.store.snapshot(RUN_ID)
    const operationsBefore = snapshotBefore.operations.length
    const planesBefore = {
      machines: env.plane.state.machines.size,
      disks: env.plane.state.disks.size,
      networks: env.plane.state.networks.size,
      points: env.plane.state.points.size,
    }

    await assert.rejects(
      destroyRun({
        store: env.store,
        adapter: env.adapter,
        runId: RUN_ID,
        requestId: 'destroy-bad',
        expectedRevision: revision,
        confirm: 'wrong-run',
      }),
      error => {
        assert.ok(error instanceof ValidationError)
        assert.match(error.message, /confirm/)
        return true
      },
    )
    assert.equal(env.removals.length, 0)
    assert.equal(env.store.snapshot(RUN_ID).operations.length, operationsBefore)
    assert.equal(env.revision(), revision)

    await assert.rejects(
      destroyRun({
        store: env.store,
        adapter: env.adapter,
        runId: RUN_ID,
        requestId: 'destroy-stale',
        expectedRevision: revision - 1,
        confirm: RUN_ID,
      }),
      error => error instanceof RevisionConflictError,
    )
    assert.equal(env.removals.length, 0)
    assert.equal(env.store.snapshot(RUN_ID).operations.length, operationsBefore)
    assert.deepEqual(
      {
        machines: env.plane.state.machines.size,
        disks: env.plane.state.disks.size,
        networks: env.plane.state.networks.size,
        points: env.plane.state.points.size,
      },
      planesBefore,
    )

    const first = await destroyRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'destroy-1',
      expectedRevision: revision,
      confirm: RUN_ID,
    })
    assert.equal(first.operation.state, 'succeeded')
    assert.equal(first.removed.length, 12)
    const removalsAfterFirst = env.removals.length
    assert.equal(removalsAfterFirst, 12)

    const duplicate = await destroyRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'destroy-1',
      expectedRevision: revision,
      confirm: RUN_ID,
    })
    assert.equal(duplicate.duplicate, true)
    assert.deepEqual(duplicate.operation, first.operation)
    assert.equal(duplicate.run.revision, env.revision())
    assert.equal(env.removals.length, removalsAfterFirst)
    assert.equal(env.plane.state.machines.size, 0)
    assert.equal(env.plane.state.disks.size, 0)
    assert.equal(env.plane.state.networks.size, 0)
    assert.equal(env.plane.state.points.size, 0)
  } finally {
    await env.close()
  }
})

test('destroyRun blocks without deleting when the inventory read fails', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    const failingAdapter = {
      ...env.adapter,
      async inventory() {
        throw new ProviderError('inventory down', { providerIds: ['inv-1', 'inv-2'] })
      },
    }
    await assert.rejects(
      destroyRun({
        store: env.store,
        adapter: failingAdapter,
        runId: RUN_ID,
        requestId: 'destroy-blocked',
        expectedRevision: env.revision(),
        confirm: RUN_ID,
      }),
      error => {
        assert.ok(error instanceof DestroyError)
        assert.deepEqual(error.providerIds, ['inv-1', 'inv-2'])
        assert.deepEqual(error.unresolved, [])
        assert.match(error.message, /inventory read failed/)
        return true
      },
    )
    assert.equal(env.removals.length, 0)
    assert.equal(env.store.getOperation('destroy-blocked').state, 'blocked')
    assert.ok(env.plane.state.machines.size > 0)
    assert.ok(env.plane.state.points.size > 0)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 8. Kill midway through deletion
// ---------------------------------------------------------------------------

test('destroy interrupted midway leaves unresolved state; a second destroy removes the remainder and reports already-missing resources', async () => {
  const env = await startEnv({ fileStore: true })
  try {
    await env.capture()
    await env.restore({ count: 2 })

    let allowed = 2
    const failAfterTwo = remove => async id => {
      if (allowed-- <= 0) throw new Error('simulated crash during deletion')
      return remove(id)
    }
    const failingAdapter = {
      ...env.adapter,
      removeMachine: failAfterTwo(env.adapter.removeMachine),
      removeDisk: failAfterTwo(env.adapter.removeDisk),
      removeNetwork: failAfterTwo(env.adapter.removeNetwork),
      removePoint: failAfterTwo(env.adapter.removePoint),
    }

    const first = await destroyRun({
      store: env.store,
      adapter: failingAdapter,
      runId: RUN_ID,
      requestId: 'destroy-1',
      expectedRevision: env.revision(),
      confirm: RUN_ID,
    })
    assert.equal(first.duplicate, false)
    assert.equal(first.operation.state, 'failed')
    assert.match(first.operation.error, /unresolved resources/)
    assert.equal(first.removed.length, 2)
    assert.equal(first.unresolved.length, 15)
    assert.equal(first.inventory.ok, true)
    for (const item of first.unresolved) {
      assert.match(item.reason, /simulated crash during deletion/)
    }
    const removedKeys = new Set(first.removed.map(item => `${item.kind}/${item.id}`))
    const unresolvedKeys = new Set(first.unresolved.map(item => `${item.kind}/${item.id}`))
    assert.equal(removedKeys.size, 2)
    assert.equal(unresolvedKeys.size, 15)
    for (const key of removedKeys) assert.equal(unresolvedKeys.has(key), false)

    // The removed resources are marked removed; the rest remain created.
    const resources = env.store.resources()
    for (const resource of resources) {
      const key = `${resource.kind}/${resource.providerId}`
      assert.equal(resource.lifecycle, removedKeys.has(key) ? 'removed' : 'created')
    }
    assert.ok(first.inventory.remaining.machines.length > 0)

    // Simulate process restart and an owned disk that vanished on its own.
    env.reopen()
    const branch = env.store.branch('br-req-2-1')
    const vanishedDisk = branch.mapping.disks.app
    assert.ok(env.plane.state.disks.has(vanishedDisk))
    env.plane.state.disks.delete(vanishedDisk)
    const removalsBeforeSecond = env.removals.length

    const second = await destroyRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'destroy-2',
      expectedRevision: env.revision(),
      confirm: RUN_ID,
    })
    assert.equal(second.duplicate, false)
    assert.equal(second.operation.state, 'succeeded')
    assert.equal(second.operation.error, null)
    assert.deepEqual(second.unresolved, [])
    assert.deepEqual(second.alreadyMissing, [{ kind: 'disk', id: vanishedDisk }])
    assert.equal(second.removed.length, 14)
    assert.equal(env.removals.length - removalsBeforeSecond, 14)
    assert.equal(second.inventory.ok, true)
    assert.deepEqual(second.inventory.remaining, { machines: [], disks: [], networks: [], points: [] })

    for (const resource of env.store.resources()) {
      assert.equal(resource.lifecycle, 'removed')
    }
    assert.equal(env.store.getOperation('destroy-1').state, 'failed')
    assert.equal(env.store.getOperation('destroy-2').state, 'succeeded')
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// 9. Second reconcile converges and identifies unknowns
// ---------------------------------------------------------------------------

test('reconcile is idempotent, classifies a vanished owned resource as missing and never removes foreign resources', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    await env.restore({ count: 2 })
    const foreign = await env.adapter.createPair({
      label: 'foreign',
      name: 'fission-foreign',
      image: IMAGE,
      debit: DEBIT,
    })
    const branch = env.store.branch('br-req-2-1')
    const vanishedDisk = branch.mapping.disks.db
    env.plane.state.disks.delete(vanishedDisk)

    const planeSizes = () => ({
      machines: env.plane.state.machines.size,
      disks: env.plane.state.disks.size,
      networks: env.plane.state.networks.size,
      points: env.plane.state.points.size,
    })
    const beforeSizes = planeSizes()
    const countsBefore = JSON.parse(JSON.stringify(env.counts))

    const first = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-1',
      expectedRevision: env.revision(),
    })
    assert.equal(first.duplicate, false)
    assert.equal(first.operation.state, 'succeeded')
    assert.deepEqual(first.classifications, [])
    assert.deepEqual(first.removedPoints, [])
    assert.equal(first.preview.ok, true)
    assert.ok(first.preview.missing.includes(vanishedDisk))
    assert.equal(first.preview.present.includes(vanishedDisk), false)
    assert.ok(first.preview.foreign.machines.includes(foreign.resources.vms.app))
    assert.ok(first.preview.foreign.networks.includes(foreign.resources.network))
    assert.equal(env.removals.length, 0)
    assert.deepEqual(planeSizes(), beforeSizes)
    assert.deepEqual(env.counts, countsBefore)

    const second = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-2',
      expectedRevision: env.revision(),
    })
    assert.equal(second.duplicate, false)
    assert.equal(second.operation.state, 'succeeded')
    assert.deepEqual(second.classifications, [])
    assert.deepEqual(second.removedPoints, [])
    assert.deepEqual(second.preview, first.preview)
    assert.equal(env.removals.length, 0)
    assert.deepEqual(planeSizes(), beforeSizes)
    assert.deepEqual(env.counts, countsBefore)
    for (const id of [foreign.resources.vms.app, foreign.resources.vms.db]) {
      assert.ok(env.plane.state.machines.has(id))
    }
    assert.ok(env.plane.state.networks.has(foreign.resources.network))
  } finally {
    await env.close()
  }
})

test('queued operations are failed without dispatch and their pending outbox rows are failed', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    env.store.submitCommand({
      requestId: 'cap-queued',
      runId: RUN_ID,
      expectedRevision: env.revision(),
      type: 'capture',
      name: 'never-started',
    })
    assert.equal(env.store.getOperation('cap-queued').state, 'queued')
    const countsBefore = JSON.parse(JSON.stringify(env.counts))

    const result = await reconcileRun({
      store: env.store,
      adapter: env.adapter,
      runId: RUN_ID,
      requestId: 'rec-1',
      expectedRevision: env.revision(),
    })
    assert.equal(result.operation.state, 'succeeded')
    const operation = env.store.getOperation('cap-queued')
    assert.equal(operation.state, 'failed')
    assert.equal(operation.error, 'interrupted before dispatch')
    const classification = result.classifications.find(item => item.requestId === 'cap-queued')
    assert.deepEqual(classification, {
      requestId: 'cap-queued',
      type: 'capture',
      from: 'queued',
      to: 'failed',
      reason: 'interrupted before dispatch',
    })
    const outbox = env.store.snapshot(RUN_ID).outbox.filter(row => row.operationId === 'cap-queued')
    assert.equal(outbox.length, 1)
    assert.equal(outbox[0].state, 'failed')
    assert.equal(outbox[0].error, 'interrupted before dispatch')
    assert.deepEqual(env.counts, countsBefore)
  } finally {
    await env.close()
  }
})

test('reconcileRun blocks and throws ReconcileError without guessing when the inventory read fails', async () => {
  const env = await startEnv()
  try {
    await env.capture()
    const failingAdapter = {
      ...env.adapter,
      async inventory() {
        throw new ProviderError('inventory down', { providerIds: ['inv-a'] })
      },
    }
    await assert.rejects(
      reconcileRun({
        store: env.store,
        adapter: failingAdapter,
        runId: RUN_ID,
        requestId: 'rec-fail',
        expectedRevision: env.revision(),
      }),
      error => {
        assert.ok(error instanceof ReconcileError)
        assert.equal(error.status, 'blocked')
        assert.deepEqual(error.providerIds, ['inv-a'])
        assert.deepEqual(error.unresolved, [])
        assert.match(error.message, /inventory read failed/)
        return true
      },
    )
    assert.equal(env.store.getOperation('rec-fail').state, 'blocked')
  } finally {
    await env.close()
  }
})
