import test from 'node:test'
import assert from 'node:assert/strict'
import { openStore } from '../store/store.mjs'
import {
  FRAMED_INJECTION_POINTS,
  captureFramedCheckpoint,
  framedTopology,
} from './framed-capture.mjs'
import { CaptureError } from './capture.mjs'

const RUN_ID = 'run-f1'
const DIGEST = 'e'.repeat(64)
const READ_HASH = 'r'.repeat(64)
const QUERY_HASH = 'c'.repeat(64)
const SOURCE = {
  workload: 'contention',
  transport: 'framed',
  proofVersion: 2,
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
    'app-a': {
      app: {
        phase: 'open', epoch: 0, gen: 1, sentOffset: 10, receivedOffset: 2, ackedOffset: 10,
        undelivered: [], staged: { seq: 3, length: 6, digest: DIGEST },
        bytesFromLocal: 50, bytesToLocal: 94, releaseCount: 0, releasedReadyT: 0,
        duplicatesSuppressed: 0,
      },
      db: {
        phase: 'open', epoch: 0, gen: 1, sentOffset: 3, receivedOffset: 10, ackedOffset: 2,
        undelivered: [{ seq: 3, length: 6, digest: DIGEST }], staged: null,
        bytesFromLocal: 100, bytesToLocal: 50, releaseCount: 0, releasedReadyT: 0,
        duplicatesSuppressed: 0,
      },
    },
    'app-b': {
      app: {
        phase: 'open', epoch: 0, gen: 1, sentOffset: 5, receivedOffset: 5, ackedOffset: 5,
        undelivered: [], staged: null, bytesFromLocal: 20, bytesToLocal: 20,
        releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
      db: {
        phase: 'open', epoch: 0, gen: 1, sentOffset: 5, receivedOffset: 5, ackedOffset: 5,
        undelivered: [], staged: null, bytesFromLocal: 20, bytesToLocal: 20,
        releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
    },
  }
  const identity = {
    'app-a': {
      appPid: 10, nonce: 'a'.repeat(32), backendPid: 101, xid: '501',
      tempUuid: '11111111-1111-4111-8111-111111111111',
    },
    'app-b': {
      appPid: 20, nonce: 'b'.repeat(32), backendPid: 202, xid: '502',
      tempUuid: '22222222-2222-4222-8222-222222222222',
    },
  }
  let aState = 'running'
  let aResult = null
  const points = new Map()
  const removedPoints = []
  let pointSeq = 0
  const calls = []

  function receipt(sid, role) {
    const e = endpoints[sid][role]
    return {
      role, sessionId: sid, phase: e.phase, epoch: e.epoch,
      linkGeneration: e.gen, generation: e.gen,
      sentOffset: e.sentOffset, receivedOffset: e.receivedOffset, ackedOffset: e.ackedOffset,
      undelivered: e.undelivered, staged: e.staged,
      bytesFromLocal: e.bytesFromLocal, bytesToLocal: e.bytesToLocal,
      releaseCount: e.releaseCount, releasedReadyT: e.releasedReadyT,
      duplicatesSuppressed: e.duplicatesSuppressed,
    }
  }

  function appStatus(sid) {
    const e = endpoints[sid]
    const id = identity[sid]
    return {
      role: 'app', sessionId: sid, appPid: id.appPid, nonce: id.nonce,
      backendPid: id.backendPid, xid: id.xid, tempUuid: id.tempUuid,
      queryState: sid === 'app-a' ? aState : 'running',
      queryResult: sid === 'app-a' ? aResult : null,
      queryError: null, admissionClosed: true,
      registeredQueryHash: sid === 'app-b' ? QUERY_HASH : null,
      registeredQueryAmount: sid === 'app-b' ? 300 : null,
      registeredReadAdmitted: sid === 'app-a',
      registeredReadHash: sid === 'app-a' ? READ_HASH : null,
      debitBalance: sid === 'app-a' ? 900 : null,
      debitXid: sid === 'app-a' ? id.xid : null,
      relay: {
        role: 'app', phase: e.app.phase, epoch: e.app.epoch, generation: e.app.gen,
        sentOffset: e.app.sentOffset, receivedOffset: e.app.receivedOffset,
        ackedOffset: e.app.ackedOffset, staged: e.app.staged,
      },
    }
  }

  function graph() {
    return {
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
  }

  const adapter = {
    calls, endpoints, points, removedPoints,
    async contentionRpc(vm, op, ...args) {
      calls.push([vm, op, ...args])
      const sidFromVm = { 'vm-a': 'app-a', 'vm-b': 'app-b' }[vm]
      if (vm === 'vm-db') {
        if (op === 'balance') return 1000
        if (op === 'delivery') return { sessionId: 'app-b', marker: { messageType: 'S', frameSeq: 5 } }
        if (op === 'framed_receipts') {
          return { 'app-a': receipt('app-a', 'db'), 'app-b': receipt('app-b', 'db') }
        }
        if (op === 'status') {
          const e = endpoints[args[0]].db
          return { role: 'db', sessionId: args[0], phase: e.phase, epoch: e.epoch, generation: e.gen }
        }
        if (op === 'arm_session') {
          const [sid, epoch, gen] = args
          const e = endpoints[sid].db
          if (e.phase !== 'open') throw new Error('db not open')
          if (Number(gen) !== e.gen) throw new Error('stale generation')
          e.phase = 'armed'; e.epoch = Number(epoch)
          return { role: 'db', sessionId: sid, phase: 'armed', epoch: e.epoch, generation: e.gen }
        }
        if (op === 'disarm_session') {
          const [sid, epoch] = args
          const e = endpoints[sid].db
          if (e.phase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('db not armed')
          e.phase = 'open'; e.epoch = 0
          return { role: 'db', sessionId: sid, phase: 'open', epoch: 0, generation: e.gen }
        }
        if (op === 'seal_session') {
          const [sid, epoch] = args
          const e = endpoints[sid].db
          if (e.phase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('db not armed')
          e.phase = 'sealed'
          return receipt(sid, 'db')
        }
        if (op === 'contention_state') {
          const [, , blockerXid, waiterXid] = args
          const errors = []
          if (blockerXid !== '501') errors.push('blocker XID mismatch')
          if (waiterXid !== '502') errors.push('waiter XID mismatch')
          return {
            ok: errors.length === 0, errors, graph: graph(),
            extraWriters: { clean: true, sessions: [], locks: [] },
            expectedEdge: { blocker: 101, waiter: 202 },
            identities: {
              blocker: { backendPid: 101, state: 'idle in transaction', backendXid: '501', queryHash: 'd'.repeat(64) },
              waiter: {
                backendPid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
                backendXid: '502', blockingPids: [101], queryHash: QUERY_HASH,
              },
            },
          }
        }
      }
      const sid = sidFromVm
      if (sid) {
        const e = endpoints[sid].app
        if (op === 'status') return appStatus(sid)
        if (op === 'delivery') return { sessionId: sid, marker: { messageType: 'S', frameSeq: 5 } }
        if (op === 'framed_receipts') return receipt(sid, 'app')
        if (op === 'arm') {
          const [epoch, gen] = args
          if (e.phase !== 'open') throw new Error('app not open')
          if (Number(gen) !== e.gen) throw new Error('stale generation')
          e.phase = 'armed'; e.epoch = Number(epoch)
          return { role: 'app', sessionId: sid, phase: 'armed', epoch: e.epoch, generation: e.gen }
        }
        if (op === 'disarm') {
          const [epoch] = args
          if (e.phase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('app not armed')
          e.phase = 'open'; e.epoch = 0
          return { role: 'app', sessionId: sid, phase: 'open', epoch: 0, generation: e.gen }
        }
        if (op === 'seal') {
          const [epoch] = args
          if (e.phase !== 'armed' || e.epoch !== Number(epoch)) throw new Error('app not armed')
          e.phase = 'sealed'
          return receipt(sid, 'app')
        }
        if (op === 'release_held' && sid === 'app-a') {
          if (!e.staged) throw new Error('no staged frame')
          const staged = e.staged
          e.staged = null
          e.receivedOffset = staged.seq
          e.bytesToLocal += staged.length
          e.releaseCount += 1
          e.releasedReadyT += 1
          endpoints['app-a'].db.ackedOffset = staged.seq
          endpoints['app-a'].db.undelivered = []
          aState = 'done'; aResult = 900
          return { bytes: staged.length, seq: staged.seq }
        }
        if (op === 'wait_query' && sid === 'app-a') {
          return { state: aState, query: 'SELECT', result: aResult, error: null }
        }
      }
      throw new Error(`unexpected framed rpc ${vm} ${op}`)
    },
    async linkContention() {
      calls.push(['linkContention'])
      for (const sid of ['app-a', 'app-b']) {
        for (const role of ['app', 'db']) {
          const e = endpoints[sid][role]
          e.gen += 1; e.phase = 'open'; e.epoch = 0
        }
        endpoints[sid].app.duplicatesSuppressed += sid === 'app-a' ? 1 : 0
      }
      if (driftOnResume) endpoints['app-a'].app.staged = null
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

  const baselineProof = {
    version: 2, transport: 'framed', transportVersion: 1, epoch: 0,
    blocker: {
      sessionId: 'app-a', appPid: 10, nonce: 'a'.repeat(32), backendPid: 101,
      xid: '501', tempUuid: identity['app-a'].tempUuid, debitBalance: 900,
      readState: 'running', registeredReadHash: READ_HASH,
    },
    waiter: {
      sessionId: 'app-b', appPid: 20, nonce: 'b'.repeat(32), backendPid: 202,
      xid: '502', tempUuid: identity['app-b'].tempUuid, queryState: 'running',
      registeredQueryHash: QUERY_HASH, registeredQueryAmount: 300, admissionClosed: true,
    },
    observerBalance: 1000,
    graph: graph(),
    identities: {
      blocker: { backendPid: 101, state: 'idle in transaction', backendXid: '501', queryHash: 'd'.repeat(64) },
      waiter: {
        backendPid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
        backendXid: '502', blockingPids: [101], queryHash: QUERY_HASH,
      },
    },
    extraWriters: { clean: true, sessions: [], locks: [] },
    expectedEdge: { blocker: 101, waiter: 202 },
    heldFrame: { sessionId: 'app-a', seq: 3, length: 6, digest: DIGEST, messageType: 'Z', txState: 'T' },
    receipts: {
      transport: 'framed', transportVersion: 1, epoch: 0,
      generations: { 'app-a': 1, 'app-b': 1 },
      endpoints: {
        'app-a': { app: receipt('app-a', 'app'), db: receipt('app-a', 'db') },
        'app-b': { app: receipt('app-b', 'app'), db: receipt('app-b', 'db') },
      },
    },
    delivery: { sessionId: 'app-b', messageType: 'S', frameSeq: 5 },
    errors: [],
  }

  const store = openStore(':memory:', { now: makeClock() })
  store.createRun({
    id: RUN_ID, imageDigest: 'sha256:abc123', clusterId: 'cluster-1',
    workload: 'contention', transport: 'framed', source: SOURCE.resources.vms,
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  })
  return {
    store, adapter, endpoints, calls, removedPoints, baselineProof,
    capture: (overrides = {}) => captureFramedCheckpoint({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-f1',
      expectedRevision: 0,
      source: { ...SOURCE, framedProof: baselineProof },
      name: 'framed-cp',
      failAt: null,
      timeoutMs: 300,
      sleep: async () => {},
      ...overrides,
    }),
  }
}

test('framed capture publishes three points after four receipts, held frame and verified release', async () => {
  const env = makeEnv()
  const result = await env.capture()
  assert.equal(result.duplicate, false)
  assert.equal(result.epoch, 1)
  assert.equal(result.checkpoint.status, 'ready')
  assert.equal(result.receipts.transport, 'framed')
  assert.deepEqual(Object.keys(result.checkpoint.mapping).sort(), ['app-a', 'app-b', 'db'])
  assert.equal(result.checkpoint.topology.transport, 'framed')
  assert.equal(result.checkpoint.topology.proofVersion, 2)
  assert.deepEqual(Object.keys(result.points).sort(), ['app-a', 'app-b', 'db'])
  assert.equal(result.proof.blocker.readState, 'done')
  assert.equal(result.released.readResult, 900)
  assert.equal(env.endpoints['app-a'].app.releaseCount, 1)
  assert.equal(env.endpoints['app-a'].app.releasedReadyT, 1)
  assert.equal(env.endpoints['app-a'].app.staged, null)
  assert.equal(env.endpoints['app-a'].db.undelivered.length, 0)
  assert.equal(env.endpoints['app-a'].app.gen, 2)
  assert.equal(env.endpoints['app-a'].db.gen, 2)
  const events = env.store.events(RUN_ID)
  const types = events.map(e => e.type)
  assert.equal(types.filter(t => t === 'participant.armed').length, 4)
  assert.equal(types.filter(t => t === 'participant.sealed').length, 4)
  assert.ok(types.includes('source.gate-closed'))
  assert.ok(types.includes('source.resumed'))
  const resumed = events.find(e => e.type === 'source.resumed')
  assert.equal(resumed.data.released, true)
  assert.equal(resumed.data.readResult, 900)
  const readyIndex = events.findIndex(e => e.type === 'checkpoint.ready')
  assert.ok(events.findIndex(e => e.type === 'source.resumed') < readyIndex)
  assert.equal(env.store.getOperation('req-f1').state, 'succeeded')
  const pointOrder = events.filter(e => e.type === 'point.requested').map(e => e.data.role)
  assert.deepEqual(pointOrder, ['db', 'app-a', 'app-b'])
})

test('framed capture rejects an invalid cut before publication', async () => {
  const env = makeEnv()
  env.endpoints['app-a'].app.staged = { seq: 3, length: 6, digest: 'f'.repeat(64) }
  await assert.rejects(
    () => env.capture(),
    error => error instanceof CaptureError,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.ok(snapshot.checkpoints.every(c => c.status !== 'ready'))
  assert.equal(snapshot.branches.length, 0)
  assert.notEqual(env.store.getOperation('req-f1').state, 'succeeded')
})

test('failed source resume blocks and preserves points without publication', async () => {
  const env = makeEnv({ driftOnResume: true })
  await assert.rejects(
    () => env.capture({ failAt: 'after-point-db' }),
    error => error instanceof CaptureError && error.status === 'blocked' && error.resumed === false,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.checkpoints[0].status, 'blocked')
  assert.equal(snapshot.branches.length, 0)
  assert.equal(env.removedPoints.length, 0)
  assert.equal(env.store.getOperation('req-f1').state, 'blocked')
})

test('first-arm failure disarms, verifies the held witness and publishes nothing', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'after-arm-app-a' }),
    error => error instanceof CaptureError && error.status === 'aborted' && error.resumed === true,
  )
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.checkpoints[0].status, 'aborted')
  assert.equal(snapshot.checkpoints[0].mapping, null)
  assert.equal(snapshot.branches.length, 0)
  assert.equal(env.endpoints['app-a'].app.phase, 'open')
  assert.equal(env.endpoints['app-a'].db.phase, 'open')
  assert.equal(env.removedPoints.length, 0)
  assert.ok(env.store.events(RUN_ID).some(e => e.type === 'source.resumed'))
})

test('partial-point failure removes orphan points after verified resume', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'after-point-app-a' }),
    error => error instanceof CaptureError && error.status === 'aborted' && error.resumed === true,
  )
  assert.equal(env.removedPoints.length, 2)
  assert.deepEqual(env.removedPoints, ['pnt-app-a-2', 'pnt-db-1'])
  assert.equal(env.store.snapshot(RUN_ID).checkpoints[0].status, 'aborted')
  assert.ok(env.store.resources().filter(r => r.kind === 'point').every(r => r.lifecycle === 'removed'))
})

test('failure after release aborts with verified released source and removes all points', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.capture({ failAt: 'after-release' }),
    error => error instanceof CaptureError && error.status === 'aborted' && error.resumed === true,
  )
  assert.equal(env.removedPoints.length, 3)
  assert.equal(env.store.snapshot(RUN_ID).checkpoints[0].status, 'aborted')
  assert.equal(env.store.getOperation('req-f1').state, 'failed')
})

test('framed capture duplicate request returns original without repeating work', async () => {
  const env = makeEnv()
  await env.capture()
  const captureCalls = env.calls.filter(c => c[0] === 'capture').length
  const again = await env.capture()
  assert.equal(again.duplicate, true)
  assert.equal(env.calls.filter(c => c[0] === 'capture').length, captureCalls)
})

test('framed injection points and topology cover the required boundaries', () => {
  assert.ok(FRAMED_INJECTION_POINTS.includes('after-arm-app-a'))
  assert.ok(FRAMED_INJECTION_POINTS.includes('after-seal-db-app-a'))
  assert.ok(FRAMED_INJECTION_POINTS.includes('after-point-app-b'))
  assert.ok(FRAMED_INJECTION_POINTS.includes('before-release'))
  assert.ok(FRAMED_INJECTION_POINTS.includes('after-release'))
  assert.ok(FRAMED_INJECTION_POINTS.includes('before-publish'))
  const topo = framedTopology(SOURCE)
  assert.equal(topo.transport, 'framed')
  assert.equal(topo.proofVersion, 2)
  assert.equal(topo.sessions.length, 2)
})
