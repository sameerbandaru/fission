import test from 'node:test'
import assert from 'node:assert/strict'
import { openStore } from '../store/store.mjs'
import {
  CONTENTION_INJECTION_POINTS,
  captureContentionCheckpoint,
  contentionTopology,
} from './contention-capture.mjs'
import { CaptureError } from './capture.mjs'

const RUN_ID = 'run-c1'
const BASELINE = {
  marker: {
    sessionId: 'app-b', generation: 1, appTxOffset: 608, sent: 608, received: 897,
    messageType: 'S',
  },
  sessions: {
    'app-a': {
      app: { role: 'app', phase: 'open', epoch: 0, generation: 1, sent: 500, received: 700 },
      db: { role: 'db', phase: 'open', epoch: 0, generation: 1, sent: 700, received: 500 },
    },
    'app-b': {
      app: { role: 'app', phase: 'open', epoch: 0, generation: 1, sent: 608, received: 897 },
      db: { role: 'db', phase: 'open', epoch: 0, generation: 1, sent: 897, received: 608 },
    },
  },
}

const SOURCE = {
  workload: 'contention',
  resources: {
    network: 'net-1',
    vms: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    disks: { db: 'disk-db', 'app-a': 'disk-a', 'app-b': 'disk-b' },
    points: {},
  },
  ip: '10.0.0.2',
}

function makeClock(start = '2026-12-29T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

function makeEnv({ driftOnResume = false } = {}) {
  const endpoints = {
    'app-a': { appPhase: 'open', dbPhase: 'open', gen: 1, epoch: 0, appSent: 500, appRecv: 700, dbSent: 700, dbRecv: 500 },
    'app-b': { appPhase: 'open', dbPhase: 'open', gen: 1, epoch: 0, appSent: 608, appRecv: 897, dbSent: 897, dbRecv: 608 },
  }
  const vmToSession = { 'vm-a': 'app-a', 'vm-b': 'app-b' }
  const calls = []
  const points = new Map()
  const removedPoints = []
  let pointSeq = 0
  let nonceA = 'a'.repeat(32)
  let nonceB = 'b'.repeat(32)
  const identities = {
    'app-a': { appPid: 10, nonce: nonceA, backendPid: 101, xid: '501', tempUuid: '11111111-1111-4111-8111-111111111111' },
    'app-b': { appPid: 20, nonce: nonceB, backendPid: 202, xid: '502', tempUuid: '22222222-2222-4222-8222-222222222222' },
  }
  const queryHash = 'c'.repeat(64)

  function appStatus(sid) {
    const e = endpoints[sid]
    return {
      role: 'app', sessionId: sid, appPid: identities[sid].appPid,
      nonce: identities[sid].nonce, backendPid: identities[sid].backendPid,
      xid: identities[sid].xid, tempUuid: identities[sid].tempUuid,
      queryState: sid === 'app-b' ? 'running' : 'done',
      queryResult: sid === 'app-a' ? 900 : null,
      queryError: null, admissionClosed: true,
      registeredQueryHash: sid === 'app-b' ? queryHash : null,
      registeredQueryAmount: sid === 'app-b' ? 300 : null,
      relay: { role: 'app', phase: e.appPhase, epoch: e.epoch, generation: e.gen },
    }
  }

  const adapter = {
    calls,
    endpoints,
    points,
    removedPoints,
    async contentionRpc(vm, op, ...args) {
      calls.push([vm, op, ...args])
      if (vm === 'vm-db') {
        if (op === 'balance') return 1000
        if (op === 'status') {
          const e = endpoints[args[0]]
          return { role: 'db', phase: e.dbPhase, epoch: e.epoch, generation: e.gen }
        }
        if (op === 'snapshot') {
          const e = endpoints[args[0]]
          return { role: 'db', phase: e.dbPhase, epoch: e.epoch, generation: e.gen, sent: e.dbSent, received: e.dbRecv }
        }
        if (op === 'arm_session') {
          const [sid, epoch, gen] = args
          const e = endpoints[sid]
          if (e.dbPhase !== 'open') throw new Error(`db ${sid} cannot arm in ${e.dbPhase}`)
          if (Number(gen) !== e.gen) throw new Error('stale generation')
          e.dbPhase = 'armed'; e.epoch = Number(epoch)
          return { role: 'db', phase: 'armed', epoch: e.epoch, generation: e.gen }
        }
        if (op === 'disarm_session') {
          const [sid, epoch] = args
          const e = endpoints[sid]
          if (e.dbPhase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('db not armed')
          e.dbPhase = 'open'; e.epoch = 0
          return { role: 'db', phase: 'open', epoch: 0, generation: e.gen }
        }
        if (op === 'seal_session') {
          const [sid, epoch] = args
          const e = endpoints[sid]
          if (e.dbPhase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('db not armed')
          e.dbPhase = 'sealed'
          return { role: 'db', epoch: e.epoch, generation: e.gen, sent: e.dbSent, received: e.dbRecv }
        }
        if (op === 'contention_state') {
          const [, , blockerXid, waiterXid] = args
          const nonceDrifted = nonceA !== 'a'.repeat(32)
          const graph = {
            version: 1,
            trackedPids: [101, 202],
            sessions: {
              101: {
                pid: 101, state: 'idle in transaction', waitEventType: 'Client', waitEvent: 'ClientRead',
                backendXid: '501', blockingPids: [],
                locks: [{ locktype: 'transactionid', mode: 'ExclusiveLock', granted: true }],
              },
              202: {
                pid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
                backendXid: '502', blockingPids: [101],
                locks: [{ locktype: 'transactionid', mode: 'ShareLock', granted: false }],
              },
            },
            edges: [{ blocker: 101, waiter: 202 }],
            summary: { sessionCount: 2, edgeCount: 1, blockedPids: [202] },
          }
          return {
            ok: true, errors: [],
            graph,
            extraWriters: { clean: true, sessions: [], locks: [] },
            expectedEdge: { blocker: 101, waiter: 202 },
            identities: {
              blocker: { backendPid: 101, state: 'idle in transaction', backendXid: '501', queryHash: 'd'.repeat(64) },
              waiter: { backendPid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid', backendXid: '502', blockingPids: [101], queryHash },
            },
          }
        }
      }
      const sid = vmToSession[vm]
      if (sid) {
        const e = endpoints[sid]
        if (op === 'status') return appStatus(sid)
        if (op === 'snapshot') {
          return { role: 'app', phase: e.appPhase, epoch: e.epoch, generation: e.gen, sent: e.appSent, received: e.appRecv }
        }
        if (op === 'delivery') {
          return { sessionId: 'app-b', marker: BASELINE.marker, relay: { role: 'app', phase: e.appPhase, epoch: e.epoch, generation: e.gen, sent: e.appSent, received: e.appRecv }, queryState: 'running' }
        }
        if (op === 'arm') {
          const [epoch, gen] = args
          if (e.appPhase !== 'open') throw new Error(`app ${sid} cannot arm in ${e.appPhase}`)
          if (Number(gen) !== e.gen) throw new Error('stale generation')
          e.appPhase = 'armed'; e.epoch = Number(epoch)
          return { role: 'app', phase: 'armed', epoch: e.epoch, generation: e.gen }
        }
        if (op === 'disarm') {
          const [epoch] = args
          if (e.appPhase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('app not armed')
          e.appPhase = 'open'; e.epoch = 0
          return { role: 'app', phase: 'open', epoch: 0, generation: e.gen }
        }
        if (op === 'seal') {
          const [epoch] = args
          if (e.appPhase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('app not armed')
          e.appPhase = 'sealed'
          return { role: 'app', epoch: e.epoch, generation: e.gen, sent: e.appSent, received: e.appRecv }
        }
      }
      throw new Error(`unexpected contentionRpc ${vm} ${op}`)
    },
    async linkContention() {
      calls.push(['linkContention'])
      for (const sid of Object.keys(endpoints)) {
        const e = endpoints[sid]
        e.gen += 1; e.appPhase = 'open'; e.dbPhase = 'open'; e.epoch = 0
        e.appSent += 1; e.dbRecv += 1
      }
      if (driftOnResume) { nonceA = 'f'.repeat(32); identities['app-a'].nonce = nonceA }
      return true
    },
    async capture(vm, name) {
      calls.push(['capture', vm, name])
      const role = Object.keys(SOURCE.resources.vms).find(id => SOURCE.resources.vms[id] === vm)
      const id = `pnt-${role}-${++pointSeq}`
      points.set(id, { id, role, vm })
      return { id }
    },
    async waitReady(point, { of } = {}) {
      calls.push(['waitReady', point.id, of])
      return { id: point.id, of, ready: true, disks: { boot: `disk-${point.id}` } }
    },
    async removePoint(id) {
      calls.push(['removePoint', id])
      removedPoints.push(id)
      return true
    },
  }
  const store = openStore(':memory:', { now: makeClock() })
  store.createRun({
    id: RUN_ID,
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    source: SOURCE.resources.vms,
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  })
  return {
    adapter, store, calls, endpoints, removedPoints,
    capture: (overrides = {}) => captureContentionCheckpoint({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-1',
      expectedRevision: 0,
      source: SOURCE,
      baseline: BASELINE,
      name: 'contention-cp',
      failAt: null,
      ...overrides,
    }),
  }
}

test('contention capture publishes three points after four reciprocal receipts and verified resume', async () => {
  const env = makeEnv()
  const result = await env.capture()
  assert.equal(result.duplicate, false)
  assert.equal(result.epoch, 1)
  assert.equal(result.checkpoint.status, 'ready')
  assert.deepEqual(Object.keys(result.points).sort(), ['app-a', 'app-b', 'db'])
  for (const sid of ['app-a', 'app-b']) {
    assert.equal(result.receipts.verified[sid].generation, 1)
    assert.ok(result.receipts.app[sid])
    assert.ok(result.receipts.db[sid])
  }
  const checkpoint = result.checkpoint
  assert.deepEqual(Object.keys(checkpoint.mapping).sort(), ['app-a', 'app-b', 'db'])
  for (const id of ['db', 'app-a', 'app-b']) {
    assert.equal(checkpoint.mapping[id].sourceVm, SOURCE.resources.vms[id])
    assert.ok(checkpoint.mapping[id].point.startsWith(`pnt-${id}`))
    assert.ok(checkpoint.mapping[id].disk.startsWith('disk-pnt-'))
  }
  assert.deepEqual(checkpoint.topology.sessions.map(s => s.id), ['app-a', 'app-b'])
  assert.equal(checkpoint.topology.vms.db, 'vm-db')

  const events = env.store.events(RUN_ID)
  const types = events.map(e => e.type)
  assert.equal(types.filter(t => t === 'participant.armed').length, 4)
  assert.equal(types.filter(t => t === 'participant.sealed').length, 4)
  assert.equal(types.filter(t => t === 'point.ready').length, 3)
  assert.equal(types.filter(t => t === 'checkpoint.ready').length, 1)
  const resumedIndex = events.findIndex(e => e.type === 'source.resumed')
  const readyIndex = events.findIndex(e => e.type === 'checkpoint.ready')
  assert.ok(resumedIndex > 0 && readyIndex > resumedIndex, 'source resume must precede publication')
  assert.equal(env.store.getOperation('req-1').state, 'succeeded')
  assert.equal(env.store.resources().filter(r => r.kind === 'point').length, 3)
  const pointOrder = events.filter(e => e.type === 'point.requested').map(e => e.data.role)
  assert.deepEqual(pointOrder, ['db', 'app-a', 'app-b'])
  assert.deepEqual(env.endpoints['app-a'], {
    appPhase: 'open', dbPhase: 'open', gen: 2, epoch: 0,
    appSent: 501, appRecv: 700, dbSent: 700, dbRecv: 501,
  })
})

test('contention capture duplicate request returns original without repeating work', async () => {
  const env = makeEnv()
  await env.capture()
  const captureCalls = env.calls.filter(c => c[0] === 'capture').length
  const again = await env.capture()
  assert.equal(again.duplicate, true)
  assert.equal(env.calls.filter(c => c[0] === 'capture').length, captureCalls)
  assert.equal(env.store.snapshot(RUN_ID).checkpoints.length, 1)
})

test('contention capture rejects stale revision before allocating an epoch', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ expectedRevision: 1 }),
    error => error?.code === 'revision-conflict' || /revision/.test(error.message),
  )
  assert.equal(env.store.snapshot(RUN_ID).checkpoints.length, 0)
  assert.equal(env.calls.length, 0)
})

test('first-arm failure disarms without reconnecting open links and publishes nothing', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'after-arm-app-a' }),
    error => error instanceof CaptureError && error.status === 'aborted' && error.resumed === true,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.checkpoints.length, 1)
  assert.equal(snapshot.checkpoints[0].status, 'aborted')
  assert.equal(snapshot.checkpoints[0].publicationTime, null)
  assert.equal(snapshot.checkpoints[0].mapping, null)
  assert.equal(snapshot.branches.length, 0)
  assert.equal(env.store.getOperation('req-1').state, 'failed')
  assert.equal(env.endpoints['app-a'].appPhase, 'open')
  assert.equal(env.endpoints['app-a'].dbPhase, 'open')
  assert.equal(env.endpoints['app-a'].gen, 1)
  assert.ok(!env.calls.some(([op]) => op === 'linkContention'))
  assert.ok(env.store.events(RUN_ID).some(e => e.type === 'source.resumed'))
  assert.equal(env.removedPoints.length, 0)
})

test('F84 rejects reciprocal but stale or advanced seal receipts before allocating points', async () => {
  for (const field of ['generation', 'sent']) {
    const env = makeEnv()
    const rpc = env.adapter.contentionRpc.bind(env.adapter)
    env.adapter.contentionRpc = async (vm, op, ...args) => {
      const result = await rpc(vm, op, ...args)
      if (op === 'seal') result[field]++
      if (op === 'seal_session') result[field === 'sent' ? 'received' : field]++
      return result
    }
    await assert.rejects(env.capture(), /registered delivery boundary/)
    assert.equal(env.calls.filter(([op]) => op === 'capture').length, 0)
    env.store.close()
  }
})

test('partial-point failure removes the owned orphan and keeps the checkpoint unavailable', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'after-point-app-a' }),
    error => error instanceof CaptureError && error.status === 'aborted' && error.resumed === true,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.checkpoints[0].status, 'aborted')
  assert.equal(snapshot.checkpoints[0].mapping, null)
  assert.equal(snapshot.branches.length, 0)
  assert.equal(env.removedPoints.length, 2)
  assert.deepEqual(env.removedPoints, ['pnt-app-a-2', 'pnt-db-1'])
  const pointResources = env.store.resources().filter(r => r.kind === 'point')
  assert.equal(pointResources.length, 2)
  assert.ok(pointResources.every(r => r.lifecycle === 'removed'))
  assert.equal(env.endpoints['app-b'].gen, 2)
})

test('failure before publish aborts and removes all three points', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'before-publish' }),
    error => error instanceof CaptureError && error.status === 'aborted',
  )
  assert.equal(env.removedPoints.length, 3)
  assert.equal(env.store.snapshot(RUN_ID).checkpoints[0].status, 'aborted')
})

test('unprovable resume blocks, preserves points and reports the failure', async () => {
  const env = makeEnv({ driftOnResume: true })
  await assert.rejects(
    () => env.capture({ failAt: 'after-point-db' }),
    error => error instanceof CaptureError && error.status === 'blocked' && error.resumed === false,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.checkpoints[0].status, 'blocked')
  assert.equal(snapshot.branches.length, 0)
  assert.equal(env.removedPoints.length, 0)
  assert.equal(env.store.getOperation('req-1').state, 'blocked')
  assert.ok(env.store.resources().some(r => r.kind === 'point' && r.lifecycle === 'created'))
})

test('injection points list covers first arm and each point', () => {
  assert.ok(CONTENTION_INJECTION_POINTS.includes('after-arm-app-a'))
  assert.ok(CONTENTION_INJECTION_POINTS.includes('after-point-db'))
  assert.ok(CONTENTION_INJECTION_POINTS.includes('after-point-app-b'))
  assert.ok(CONTENTION_INJECTION_POINTS.includes('before-publish'))
})

test('contentionTopology maps all three participants and both sessions', () => {
  const topo = contentionTopology(SOURCE)
  assert.deepEqual(topo.vms, SOURCE.resources.vms)
  assert.deepEqual(topo.disks, SOURCE.resources.disks)
  assert.equal(topo.sessions.length, 2)
})

test('F84 coordinator blocks drift after restore before reserving or executing any step', async () => {
  const { createCoordinator } = await import('../coordinator.mjs')
  const env = makeEnv()
  const { store, adapter } = env
  const { checkpoint } = await env.capture()
  for (const branchId of ['first', 'second', 'third']) {
    store.saveBranch({
      runId: RUN_ID, branchId, checkpointId: RUN_ID + ':1', state: 'verified',
      matchedProof: checkpoint.sourceProof, mapping: { vms: SOURCE.resources.vms },
    })
  }
  const rpc = adapter.contentionRpc.bind(adapter)
  adapter.contentionRpc = async (...args) => {
    const result = await rpc(...args)
    if (args[1] === 'contention_state') result.graph.edges = []
    return result
  }
  const coordinator = createCoordinator({ store, adapter, image: 'test' })
  const { operation } = store.submitCommand({
    requestId: 'drift', runId: RUN_ID, expectedRevision: store.getRun(RUN_ID).revision,
    type: 'decision', branchId: 'first', decision: 'a-commit-b-commit',
  })
  await coordinator.dispatch(operation)
  assert.equal(store.getOperation('drift').state, 'blocked')
  assert.match(store.getOperation('drift').error, /proof changed/)
  assert.deepEqual(store.branchSteps('first'), [])
  assert.ok(!env.calls.some(([, op]) => op === 'commit'))
  store.close()
})

test('coordinator rejects invalid contention identities before any allocation', async () => {
  const { createCoordinator } = await import('../coordinator.mjs')
  const store = openStore(':memory:', { now: makeClock() })
  let allocations = 0
  const adapter = {
    async inventorySnapshot() { return { machines: [], disks: [], networks: [], points: [] } },
    async createContentionGroup() { allocations += 1; throw new Error('should not allocate') },
  }
  const coordinator = createCoordinator({
    store, adapter, image: 'img', evidenceSource: 'simulated',
  })
  await assert.rejects(
    () => coordinator.provisionRun({
      requestId: 'req-c', runId: 'run-c', imageDigest: 'sha256:x', clusterId: 'c',
      workload: 'contention',
      source: { db: 'vm-db', 'app-a': 'vm-a' },
      sessions: [
        { id: 'app-a', appId: 'app-a', dbId: 'db' },
        { id: 'app-b', appId: 'app-b', dbId: 'db' },
      ],
      debit: 100,
    }),
    /missing "app-b"/,
  )
  await assert.rejects(
    () => coordinator.provisionRun({
      requestId: 'req-c2', runId: 'run-c2', imageDigest: 'sha256:x', clusterId: 'c',
      workload: 'contention',
      source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-a' },
      sessions: [
        { id: 'app-a', appId: 'app-a', dbId: 'db' },
        { id: 'app-b', appId: 'app-b', dbId: 'db' },
      ],
      debit: 100,
    }),
    /reused/,
  )
  assert.equal(allocations, 0)
  assert.throws(() => store.getRun('run-c'))
  store.close()
})

test('coordinator provisions a contention source once and records blocked proof', async () => {
  const { createCoordinator } = await import('../coordinator.mjs')
  const store = openStore(':memory:', { now: makeClock() })
  const base = makeEnv()
  const allocated = []
  let groupCalls = 0
  const adapter = {
    async inventorySnapshot() { return { machines: [], disks: [], networks: [], points: [] } },
    async createContentionGroup({ onResource }) {
      groupCalls += 1
      onResource({ kind: 'network', id: 'net-1' })
      for (const [id, disk, vm] of [
        ['db', 'disk-db', 'vm-db'], ['app-a', 'disk-a', 'vm-a'], ['app-b', 'disk-b', 'vm-b'],
      ]) {
        onResource({ kind: 'disk', role: id, id: disk })
        onResource({ kind: 'vm', role: id, id: vm })
        allocated.push(id)
      }
      return { ...SOURCE, sessions: [
        { id: 'app-a', appId: 'app-a', dbId: 'db' },
        { id: 'app-b', appId: 'app-b', dbId: 'db' },
      ] }
    },
    async contentionRpc(vm, op, ...args) {
      if (op === 'debit_sync') return { balance: 900, backendPid: 101, xid: '501' }
      if (op === 'debit_async') return { started: true }
      return base.adapter.contentionRpc(vm, op, ...args)
    },
    async removeMachine(id) { allocated.push(`remove-vm:${id}`) },
    async removeDisk(id) { allocated.push(`remove-disk:${id}`) },
    async removeNetwork(id) { allocated.push(`remove-net:${id}`) },
  }
  const coordinator = createCoordinator({
    store, adapter, image: 'img', evidenceSource: 'simulated',
    now: () => '2026-12-29T00:00:00.000Z',
    monotonicNow: (() => { let t = 0; return () => (t += 5) })(),
  })
  const input = {
    requestId: 'req-c', runId: 'run-c', imageDigest: 'sha256:x', clusterId: 'c',
    workload: 'contention',
    source: { db: 'src-db', 'app-a': 'src-a', 'app-b': 'src-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  }
  const first = await coordinator.provisionRun(input)
  assert.equal(first.duplicate, false)
  assert.equal(first.run.workload, 'contention')
  assert.deepEqual(first.run.source, { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' })
  assert.equal(first.run.sessions.length, 2)
  const events = store.events('run-c')
  const ready = events.find(e => e.type === 'source.ready')
  assert.equal(ready.data.topology.vms['app-b'], 'vm-b')
  assert.equal(ready.data.proof.waiter.sessionId, 'app-b')
  assert.equal(ready.data.proof.observerBalance, 1000)
  assert.ok(ready.data.proof.delivery.marker)
  assert.equal(events.filter(e => e.type === 'timing.sample')[0].data.kind, 'cold-query')
  assert.equal(store.resources().length, 7)

  const duplicate = await coordinator.provisionRun(input)
  assert.equal(duplicate.duplicate, true)
  assert.equal(groupCalls, 1)
  const group = coordinator.sourceGroupFor('run-c')
  assert.equal(group.workload, 'contention')
  assert.equal(group.baseline.marker.appTxOffset, 608)
  store.close()
})
