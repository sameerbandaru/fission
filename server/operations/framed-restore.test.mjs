import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { openStore } from '../store/store.mjs'
import { restoreFramedBranches } from './framed-restore.mjs'
import { reconcileFramedRun } from './framed-reconcile.mjs'
import { resolveContentionBranch } from './contention-decide.mjs'
import { RestoreError } from './restore.mjs'
import { DecisionError } from './decide.mjs'

const RUN_ID = 'run-f1'
const DIGEST = 'e'.repeat(64)
const READ_HASH = 'r'.repeat(64)
const QUERY_HASH = 'c'.repeat(64)
const TOPOLOGY = {
  transport: 'framed', transportVersion: 1, proofVersion: 2,
  network: 'net-src',
  vms: { db: 'vm-src-db', 'app-a': 'vm-src-a', 'app-b': 'vm-src-b' },
  disks: { db: 'disk-src-db', 'app-a': 'disk-src-a', 'app-b': 'disk-src-b' },
  ip: '10.0.0.2',
  sessions: [
    { id: 'app-a', appId: 'app-a', dbId: 'db' },
    { id: 'app-b', appId: 'app-b', dbId: 'db' },
  ],
}
const MAPPING = {
  db: { point: 'pnt-db', sourceVm: 'vm-src-db', disk: 'disk-pnt-db', of: 'vm-src-db' },
  'app-a': { point: 'pnt-a', sourceVm: 'vm-src-a', disk: 'disk-pnt-a', of: 'vm-src-a' },
  'app-b': { point: 'pnt-b', sourceVm: 'vm-src-b', disk: 'disk-pnt-b', of: 'vm-src-b' },
}

function makeClock(start = '2026-12-29T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

function endpoints() {
  return {
    'app-a': {
      app: {
        phase: 'open', epoch: 0, gen: 2, sentOffset: 10, receivedOffset: 2, ackedOffset: 10,
        undelivered: [], staged: { seq: 3, length: 6, digest: DIGEST },
        bytesFromLocal: 50, bytesToLocal: 94, releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
      db: {
        phase: 'open', epoch: 0, gen: 2, sentOffset: 3, receivedOffset: 10, ackedOffset: 2,
        undelivered: [{ seq: 3, length: 6, digest: DIGEST }], staged: null,
        bytesFromLocal: 100, bytesToLocal: 50, releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
    },
    'app-b': {
      app: {
        phase: 'open', epoch: 0, gen: 2, sentOffset: 5, receivedOffset: 5, ackedOffset: 5,
        undelivered: [], staged: null, bytesFromLocal: 20, bytesToLocal: 20,
        releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
      db: {
        phase: 'open', epoch: 0, gen: 2, sentOffset: 5, receivedOffset: 5, ackedOffset: 5,
        undelivered: [], staged: null, bytesFromLocal: 20, bytesToLocal: 20,
        releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
      },
    },
  }
}

function cutProof(ep) {
  const receipt = (sid, role) => {
    const e = ep[sid][role]
    return {
      role, sessionId: sid, phase: e.phase, epoch: e.epoch, linkGeneration: e.gen, generation: e.gen,
      sentOffset: e.sentOffset, receivedOffset: e.receivedOffset, ackedOffset: e.ackedOffset,
      undelivered: e.undelivered, staged: e.staged,
      bytesFromLocal: e.bytesFromLocal, bytesToLocal: e.bytesToLocal,
      releaseCount: e.releaseCount, releasedReadyT: e.releasedReadyT,
      duplicatesSuppressed: e.duplicatesSuppressed,
    }
  }
  return {
    version: 2, transport: 'framed', transportVersion: 1, epoch: 1,
    blocker: {
      sessionId: 'app-a', appPid: 10, nonce: 'a'.repeat(32), backendPid: 101, xid: '501',
      tempUuid: '11111111-1111-4111-8111-111111111111', debitBalance: 900,
      readState: 'running', registeredReadHash: READ_HASH,
    },
    waiter: {
      sessionId: 'app-b', appPid: 20, nonce: 'b'.repeat(32), backendPid: 202, xid: '502',
      tempUuid: '22222222-2222-4222-8222-222222222222', queryState: 'running',
      registeredQueryHash: QUERY_HASH, registeredQueryAmount: 300, admissionClosed: true,
    },
    observerBalance: 1000,
    graph: {
      version: 1, trackedPids: [101, 202],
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
    },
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
      transport: 'framed', transportVersion: 1, epoch: 1,
      generations: { 'app-a': 1, 'app-b': 1 },
      endpoints: {
        'app-a': { app: receipt('app-a', 'app'), db: receipt('app-a', 'db') },
        'app-b': { app: receipt('app-b', 'app'), db: receipt('app-b', 'db') },
      },
    },
    delivery: { sessionId: 'app-b', messageType: 'S', frameSeq: 5 },
    errors: [],
  }
}

function makeEnv(options = {}) {
  const store = openStore(options.storePath ?? ':memory:', { now: makeClock() })
  store.createRun({
    id: RUN_ID, imageDigest: 'sha256:abc123', clusterId: 'cluster-1',
    workload: 'contention', transport: 'framed', source: TOPOLOGY.vms,
    sessions: TOPOLOGY.sessions, debit: 100,
  })
  const baseEp = endpoints()
  // Cut checkpoint receipts use generation 1.
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) baseEp[sid][role].gen = 1
  }
  const sourceProof = cutProof(baseEp)
  const sourceState = {
    ep: baseEp, aState: 'running', aResult: null, nonceA: 'a'.repeat(32),
  }
  store.beginCapture({ runId: RUN_ID, proof: sourceProof, topology: TOPOLOGY })
  store.publishCheckpoint({
    runId: RUN_ID, epoch: 1, sourceProof,
    receipts: sourceProof.receipts, mapping: MAPPING, topology: TOPOLOGY,
  })
  const pointInfo = new Map()
  for (const [id, entry] of Object.entries(MAPPING)) {
    pointInfo.set(entry.point, { id: entry.point, of: entry.sourceVm, ready: true, disks: { boot: entry.disk } })
  }
  const vmInfo = new Map()
  const children = {}
  let childCount = 0
  const removedPoints = []
  const calls = []
  const counts = { commitA: 0, rollbackA: 0, commitB: 0, rollbackB: 0, cancel: 0 }

  const adapter = {
    calls, removedPoints, children, counts,
    async getPoint(id) {
      const p = pointInfo.get(id)
      if (!p) throw new Error(`unknown point ${id}`)
      return p
    },
    async createContentionGroup({ label, points, onResource }) {
      childCount += 1
      const index = childCount
      const mutate = options.mutate?.[index] ?? {}
      const network = mutate.network ?? `net-child-${index}`
      onResource({ kind: 'network', id: network })
      const vms = {}; const disks = {}; const mapped = {}
      for (const id of ['db', 'app-a', 'app-b']) {
        const disk = mutate.disks?.[id] ?? `disk-child-${index}-${id}`
        const vm = mutate.vms?.[id] ?? `vm-child-${index}-${id}`
        onResource({ kind: 'disk', role: id, id: disk })
        onResource({ kind: 'vm', role: id, id: vm })
        vms[id] = vm; disks[id] = disk; mapped[id] = points[id].id
        vmInfo.set(vm, { index, participant: id, network })
      }
      const ep = endpoints()
      ep['app-a'].app.staged = mutate.noStaged ? null : ep['app-a'].app.staged
      children[index] = {
        ep, mutate, index, network, vms, disks,
        aState: 'running', aResult: null,
        nonceA: mutate.nonce ?? 'a'.repeat(32),
        a: 'open', b: 'open', bQuery: 'running', bResult: null, balance: 1000, edge: true,
      }
      return {
        resources: { network, vms, disks, points: mapped }, ip: `10.0.1.${index}`,
        transport: 'framed', proofVersion: 2,
        db: { id: vms.db }, apps: { 'app-a': { id: vms['app-a'] }, 'app-b': { id: vms['app-b'] } },
        sessions: TOPOLOGY.sessions,
      }
    },
    async readNet(vm) {
      const info = vmInfo.get(vm)
      return { network: info?.network, egress: children[info?.index]?.mutate?.egress?.[info?.participant] ?? false }
    },
    async contentionRpc(vm, op, ...args) {
      const srcMap0 = { 'vm-src-a': 'app-a', 'vm-src-b': 'app-b', 'vm-src-db': 'db' }
      const srcSid = srcMap0[vm]
      if (srcSid) {
        const se = sourceState
        const srcReceipt = (id, role) => {
          const e = se.ep[id][role]
          return {
            role, sessionId: id, phase: e.phase, epoch: e.epoch, linkGeneration: e.gen, generation: e.gen,
            sentOffset: e.sentOffset, receivedOffset: e.receivedOffset, ackedOffset: e.ackedOffset,
            undelivered: e.undelivered, staged: e.staged,
            bytesFromLocal: e.bytesFromLocal, bytesToLocal: e.bytesToLocal,
            releaseCount: e.releaseCount, releasedReadyT: e.releasedReadyT,
            duplicatesSuppressed: e.duplicatesSuppressed,
          }
        }
        if (op === 'balance') return 1000
        if (op === 'framed_receipts') {
          if (vm === 'vm-src-db') {
            return { 'app-a': srcReceipt('app-a', 'db'), 'app-b': srcReceipt('app-b', 'db') }
          }
          return srcReceipt(srcSid, 'app')
        }
        if (op === 'status') {
          if (vm === 'vm-src-db') {
            const id = args[0]
            const e = se.ep[id].db
            return { role: 'db', sessionId: id, phase: e.phase, epoch: e.epoch, generation: e.gen }
          }
          const e = se.ep[srcSid].app
          return {
            role: 'app', sessionId: srcSid, appPid: srcSid === 'app-a' ? 10 : 20,
            nonce: srcSid === 'app-a' ? se.nonceA : 'b'.repeat(32),
            backendPid: srcSid === 'app-a' ? 101 : 202, xid: srcSid === 'app-a' ? '501' : '502',
            tempUuid: srcSid === 'app-a' ? '11111111-1111-4111-8111-111111111111' : '22222222-2222-4222-8222-222222222222',
            queryState: srcSid === 'app-a' ? se.aState : 'running', queryResult: srcSid === 'app-a' ? se.aResult : null,
            admissionClosed: true, registeredQueryHash: srcSid === 'app-b' ? QUERY_HASH : null,
            registeredQueryAmount: srcSid === 'app-b' ? 300 : null,
            registeredReadHash: srcSid === 'app-a' ? READ_HASH : null, debitBalance: srcSid === 'app-a' ? 900 : null,
            relay: { role: 'app', phase: e.phase, epoch: e.epoch, generation: e.gen, staged: e.staged },
          }
        }
        if (op === 'delivery') return { sessionId: 'app-b', marker: { messageType: 'S', frameSeq: 5 } }
        if (op === 'contention_state') {
          return {
            ok: true, errors: [], graph: sourceProof.graph, identities: sourceProof.identities,
            extraWriters: { clean: true, sessions: [], locks: [] }, expectedEdge: sourceProof.expectedEdge,
          }
        }
        throw new Error(`unexpected source framed rpc ${vm} ${op}`)
      }
      const info = vmInfo.get(vm)
      if (!info) throw new Error(`unknown vm ${vm}`)
      const c = children[info.index]
      const mutate = c.mutate
      const ep = c.ep
      const receipt = (sid, role) => {
        const e = ep[sid][role]
        return {
          role, sessionId: sid, phase: e.phase, epoch: e.epoch, linkGeneration: e.gen, generation: e.gen,
          sentOffset: e.sentOffset, receivedOffset: e.receivedOffset, ackedOffset: e.ackedOffset,
          undelivered: e.undelivered, staged: e.staged,
          bytesFromLocal: e.bytesFromLocal, bytesToLocal: e.bytesToLocal,
          releaseCount: e.releaseCount, releasedReadyT: e.releasedReadyT,
          duplicatesSuppressed: e.duplicatesSuppressed,
        }
      }
      if (op === 'balance') return c.balance
      if (op === 'framed_receipts') {
        if (info.participant === 'db') return { 'app-a': receipt('app-a', 'db'), 'app-b': receipt('app-b', 'db') }
        return receipt(info.participant, 'app')
      }
      if (op === 'status') {
        if (info.participant === 'db') {
          const sid = args[0]
          const e = ep[sid].db
          return { role: 'db', sessionId: sid, phase: e.phase, epoch: e.epoch, generation: e.gen }
        }
        const sid = info.participant
        const e = ep[sid].app
        const nonce = sid === 'app-a' ? c.nonceA : 'b'.repeat(32)
        return {
          role: 'app', sessionId: sid,
          appPid: sid === 'app-a' ? 10 : 20, nonce,
          backendPid: sid === 'app-a' ? 101 : 202, xid: sid === 'app-a' ? '501' : '502',
          tempUuid: sid === 'app-a' ? '11111111-1111-4111-8111-111111111111' : '22222222-2222-4222-8222-222222222222',
          queryState: sid === 'app-a' ? c.aState : 'running',
          queryResult: sid === 'app-a' ? c.aResult : null,
          queryError: null, admissionClosed: true,
          registeredQueryHash: sid === 'app-b' ? QUERY_HASH : null,
          registeredQueryAmount: sid === 'app-b' ? 300 : null,
          registeredReadAdmitted: sid === 'app-a',
          registeredReadHash: sid === 'app-a' ? READ_HASH : null,
          debitBalance: sid === 'app-a' ? 900 : null,
          debitXid: sid === 'app-a' ? '501' : null,
          relay: {
            role: 'app', phase: e.phase, epoch: e.epoch, generation: e.gen,
            sentOffset: e.sentOffset, receivedOffset: e.receivedOffset, ackedOffset: e.ackedOffset,
            staged: e.staged,
          },
        }
      }
      if (op === 'delivery') return { sessionId: 'app-b', marker: { messageType: 'S', frameSeq: 5 } }
      if (op === 'contention_state') {
        return {
          ok: true, errors: [], graph: sourceProof.graph, identities: sourceProof.identities,
          extraWriters: { clean: true, sessions: [], locks: [] },
          expectedEdge: sourceProof.expectedEdge,
        }
      }
      if (op === 'release_held' && info.participant === 'app-a') {
        if (mutate.releaseFails) throw new Error('release failed')
        const e = ep['app-a'].app
        if (!e.staged) throw new Error('no staged frame')
        const staged = e.staged
        e.staged = null; e.receivedOffset = staged.seq; e.bytesToLocal += staged.length
        e.releaseCount += 1; e.releasedReadyT += 1
        ep['app-a'].db.ackedOffset = staged.seq; ep['app-a'].db.undelivered = []
        c.aState = 'done'; c.aResult = mutate.releaseResult ?? 900
        if (mutate.releaseAckFails) throw new Error('release ack failed')
        return { bytes: staged.length, seq: staged.seq }
      }
      if (op === 'wait_query') {
        if (info.participant === 'app-a') {
          return { state: c.aState, query: 'SELECT', result: c.aResult, error: null }
        }
        return {
          state: c.bQuery, query: 'UPDATE', result: c.bResult,
          error: c.bQuery === 'cancelled' ? 'QueryCanceled' : null,
        }
      }
      if (op === 'lock_graph') {
        return {
          summary: { edgeCount: c.edge ? 1 : 0, blockedPids: c.edge ? [202] : [] },
          edges: c.edge ? [{ blocker: 101, waiter: 202 }] : [],
        }
      }
      if (op === 'backend_state') {
        const pid = Number(args[0])
        if (pid === 101) {
          return {
            pid, exists: true,
            state: c.a === 'open' ? 'idle in transaction' : 'idle',
            backendXid: c.a === 'open' ? '501' : null,
          }
        }
        return {
          pid, exists: true,
          state: c.b === 'open' ? 'idle in transaction' : 'idle',
          backendXid: c.b === 'open' ? '502' : null,
        }
      }
      if (op === 'commit' && info.participant === 'app-a') {
        if (c.a !== 'open') throw new Error('app-a already resolved')
        c.a = 'committed'; c.edge = false; counts.commitA += 1
        if (c.b === 'rolledback') c.balance = 900
        else { c.balance = 900; if (c.bQuery === 'running') { c.bQuery = 'done'; c.bResult = 600 } }
        return true
      }
      if (op === 'rollback' && info.participant === 'app-a') {
        if (c.a !== 'open') throw new Error('app-a already resolved')
        c.a = 'rolledback'; c.edge = false; counts.rollbackA += 1
        if (c.b === 'rolledback') c.balance = 1000
        else if (c.bQuery === 'running') { c.bQuery = 'done'; c.bResult = 700 }
        return true
      }
      if (op === 'commit' && info.participant === 'app-b') {
        if (c.b !== 'open') throw new Error('app-b already resolved')
        c.b = 'committed'; counts.commitB += 1
        if (c.bQuery === 'done') c.balance = c.bResult
        return true
      }
      if (op === 'rollback' && info.participant === 'app-b') {
        if (c.b !== 'open') throw new Error('app-b already resolved')
        c.b = 'rolledback'; counts.rollbackB += 1
        if (c.a === 'committed') c.balance = 900
        else if (c.a === 'rolledback') c.balance = 1000
        return true
      }
      if (op === 'cancel_backend') {
        c.bQuery = 'cancelled'; c.edge = false; counts.cancel += 1
        return true
      }
      throw new Error(`unexpected framed restore rpc ${vm} ${op}`)
    },
    async linkContention() {
      for (const c of [...Object.values(children), { ep: sourceState.ep }]) {
        for (const sid of ['app-a', 'app-b']) {
          for (const role of ['app', 'db']) {
            c.ep[sid][role].gen += 1
            c.ep[sid][role].phase = 'open'
            c.ep[sid][role].epoch = 0
          }
        }
      }
      return true
    },
    async removePoint(id) { removedPoints.push(id); return true },
    async inventory() { return { machines: [], disks: [], networks: [], points: [] } },
  }

  return {
    store, adapter, children, sourceState, removedPoints, calls, counts,
    restore: (overrides = {}) => restoreFramedBranches({
      store, adapter, runId: RUN_ID, requestId: 'req-fork', expectedRevision: 0,
      checkpointId: `${RUN_ID}:1`, count: 2, ...overrides,
    }),
    reconcile: (requestId = 'req-reconcile') => reconcileFramedRun({
      store, adapter, runId: RUN_ID, requestId,
      expectedRevision: store.getRun(RUN_ID).revision,
    }),
    resolve: (branchId, ending, requestId = 'req-decide') => resolveContentionBranch({
      store, adapter, runId: RUN_ID, requestId,
      expectedRevision: store.getRun(RUN_ID).revision, branchId, ending,
    }),
  }
}

test('framed restore verifies staged witness and releases once per child', async () => {
  const env = makeEnv()
  const result = await env.restore()
  assert.equal(result.verified.length, 2)
  assert.equal(result.quarantined.length, 0)
  assert.equal(result.operation.state, 'succeeded')
  for (const branch of result.verified) {
    assert.equal(branch.matchedProof.released, true)
    assert.equal(branch.matchedProof.readResult, 900)
    assert.equal(branch.matchedProof.releaseCount, 1)
    assert.equal(branch.matchedProof.blocker.readState, 'done')
    assert.equal(branch.matchedProof.waiter.queryState, 'running')
    assert.equal(branch.mapping.transport, 'framed')
    assert.equal(branch.mapping.proofVersion, 2)
  }
  for (const c of Object.values(env.children)) {
    assert.equal(c.ep['app-a'].app.releaseCount, 1)
    assert.equal(c.ep['app-a'].app.releasedReadyT, 1)
    assert.equal(c.ep['app-a'].app.staged, null)
    assert.equal(c.ep['app-a'].db.undelivered.length, 0)
    assert.equal(c.ep['app-a'].app.gen, 2)
  }
  const snapshot = env.store.snapshot(RUN_ID)
  assert.ok(snapshot.branches.every(b => b.state === 'verified'))
  assert.equal(env.store.events(RUN_ID).filter(e => e.type === 'branch.verified').length, 2)
})

test('wrong identity or missing staged frame quarantines the child', async () => {
  const env = makeEnv({ mutate: { 1: { nonce: 'f'.repeat(32) }, 2: { noStaged: true } } })
  const result = await env.restore()
  assert.equal(result.verified.length, 0)
  assert.equal(result.quarantined.length, 2)
  assert.ok(result.quarantined.some(q => /staged proof rejected/.test(q.reason)))
  assert.ok(result.quarantined.some(q => /staged state mismatch/.test(q.reason)))
  assert.equal(env.store.getOperation('req-fork').state, 'failed')
  assert.ok(env.store.snapshot(RUN_ID).branches.every(b => b.state === 'quarantined'))
})

test('reused disk/network and wrong release result quarantine children', async () => {
  const env = makeEnv({
    mutate: {
      1: { disks: { 'app-a': 'disk-pnt-a' } },
      2: { releaseResult: 899 },
    },
  })
  const result = await env.restore()
  assert.equal(result.verified.length, 0)
  assert.equal(result.quarantined.length, 2)
  assert.ok(result.quarantined.some(q => /disk reused/.test(q.reason)))
  assert.ok(result.quarantined.some(q => /read did not complete with 900/.test(q.reason)))
})

test('quarantined child cannot reserve an ending', async () => {
  const env = makeEnv({ mutate: { 1: { releaseFails: true } } })
  await env.restore()
  const branch = env.store.snapshot(RUN_ID).branches.find(b => b.state === 'quarantined')
  await assert.rejects(
    () => env.resolve(branch.branchId, 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.equal(env.store.branchSteps(branch.branchId).length, 0)
})

test('verified framed child resolves an ordered ending after release', async () => {
  const env = makeEnv()
  const result = await env.restore()
  const branch = result.verified[0]
  const resolved = await env.resolve(branch.branchId, 'a-commit-b-commit')
  assert.equal(resolved.branch.state, 'decided')
  assert.equal(env.store.branchSteps(branch.branchId).length, 3)
  assert.ok(env.store.branchSteps(branch.branchId).every(s => s.state === 'done'))
})

test('reconcile recovers interrupted framed capture after seal and removes orphan point', async () => {
  const env = makeEnv()
  const store = env.store
  // Create an interrupted capture operation with a sealed source and one orphan point.
  store.submitCommand({ requestId: 'req-cap', runId: RUN_ID, expectedRevision: store.getRun(RUN_ID).revision, type: 'capture', name: 'cp' })
  store.setOperationState('req-cap', 'running')
  const proof = store.checkpoint(RUN_ID, 1).sourceProof
  const begun = store.beginCapture({ runId: RUN_ID, requestId: 'req-cap', proof, topology: TOPOLOGY })
  assert.equal(begun.epoch, 2)
  store.saveCheckpoint({ runId: RUN_ID, epoch: 2, status: 'pending', sourceProof: proof, receipts: proof.receipts, topology: TOPOLOGY })
  store.addResource({ operationId: 'req-cap', logicalName: 'db-point', kind: 'point', providerId: 'pnt-orphan' })
  // Source links are sealed in the fake source state.
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) {
      env.sourceState.ep[sid][role].phase = 'sealed'
      env.sourceState.ep[sid][role].epoch = 2
    }
  }
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
  assert.ok(env.removedPoints.includes('pnt-orphan'))
  assert.equal(store.checkpoint(RUN_ID, 2).status, 'aborted')
  assert.equal(store.getOperation('req-cap').state, 'failed')
})


function beginDecisionOp(env, requestId, branchId, ending) {
  const store = env.store
  const revision = store.getRun(RUN_ID).revision
  store.submitCommand({
    requestId, runId: RUN_ID, expectedRevision: revision,
    type: 'decision', branchId, decision: ending,
  })
  store.setOperationState(requestId, 'running')
  const { steps } = store.reserveEnding(branchId, { ending })
  return steps
}

test('framed lost ACK after commit app-a reconciles without duplicate dispatch', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const steps = beginDecisionOp(env, 'req-lost-a', branch.branchId, 'a-commit-b-commit')
  env.store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  // Guest applied commit app-a, but the coordinator died before completing the step.
  await env.adapter.contentionRpc(branch.mapping.vms['app-a'], 'commit')
  assert.equal(env.counts.commitA, 1)
  const result = await env.reconcile('req-reconcile-lost-a')
  assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
  assert.equal(env.store.branch(branch.branchId).state, 'decided')
  assert.equal(env.store.branch(branch.branchId).finalObserver, 600)
  assert.equal(env.counts.commitA, 1, 'confirmed mutation must not be resent')
  assert.equal(env.counts.commitB, 1)
  assert.equal(env.store.getOperation('req-lost-a').state, 'succeeded')
})

test('framed lost ACK after final commit app-b proves completion once', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const steps = beginDecisionOp(env, 'req-lost-b', branch.branchId, 'a-commit-b-commit')
  const store = env.store
  store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-a'], 'commit')
  store.completeStep(branch.branchId, 0, { receipt: { acknowledged: true } })
  store.beginStep(branch.branchId, 1, { intent: steps[1].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'wait_query', '0.5')
  store.completeStep(branch.branchId, 1, { receipt: { state: 'done', result: 600 } })
  store.beginStep(branch.branchId, 2, { intent: steps[2].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'commit')
  assert.equal(env.counts.commitB, 1)
  const result = await env.reconcile('req-reconcile-lost-b')
  assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
  assert.equal(store.branch(branch.branchId).state, 'decided')
  assert.equal(store.branch(branch.branchId).finalObserver, 600)
  assert.equal(env.counts.commitB, 1, 'final mutation must not be resent')
})

test('framed lost ACK after cancel-backend reconciles to 900 without resending cancel', async () => {
  const env = makeEnv()
  const restored = await env.restore({ count: 3 })
  const branch = restored.verified[2]
  const steps = beginDecisionOp(env, 'req-lost-cancel', branch.branchId, 'cancel-b-a-commit')
  env.store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  await env.adapter.contentionRpc(branch.mapping.vms.db, 'cancel_backend', '202')
  assert.equal(env.counts.cancel, 1)
  const result = await env.reconcile('req-reconcile-lost-cancel')
  assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
  assert.equal(env.store.branch(branch.branchId).state, 'decided')
  assert.equal(env.store.branch(branch.branchId).finalObserver, 900)
  assert.equal(env.counts.cancel, 1, 'cancel must not be resent')
  assert.ok(env.store.branchSteps(branch.branchId).every(s => s.state === 'done'))
})

test('framed restart between steps resumes only the pending step', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const steps = beginDecisionOp(env, 'req-restart', branch.branchId, 'a-commit-b-commit')
  const store = env.store
  store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-a'], 'commit')
  store.completeStep(branch.branchId, 0, { receipt: { acknowledged: true } })
  store.beginStep(branch.branchId, 1, { intent: steps[1].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'wait_query', '0.5')
  store.completeStep(branch.branchId, 1, { receipt: { state: 'done', result: 600 } })
  assert.deepEqual(store.branchSteps(branch.branchId).map(s => s.state), ['done', 'done', 'pending'])
  const result = await env.reconcile('req-reconcile-restart')
  assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
  assert.equal(store.branch(branch.branchId).state, 'decided')
  assert.equal(store.branch(branch.branchId).finalObserver, 600)
  assert.equal(env.counts.commitA, 1)
  assert.equal(env.counts.commitB, 1)
  assert.equal(store.getOperation('req-restart').state, 'succeeded')
})

test('framed ambiguous running commit blocks without any duplicate dispatch', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const steps = beginDecisionOp(env, 'req-ambiguous', branch.branchId, 'a-commit-b-commit')
  env.store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  // Intent persisted, but the guest never applied the commit.
  const result = await env.reconcile('req-reconcile-ambiguous')
  assert.equal(result.operation.state, 'blocked')
  assert.equal(env.store.branch(branch.branchId).state, 'unknown')
  assert.equal(env.store.branchSteps(branch.branchId)[0].state, 'unknown')
  assert.equal(env.counts.commitA, 0, 'ambiguous mutation must not be dispatched')
  assert.equal(env.counts.commitB, 0)
  assert.ok(result.unresolved.some(u => u.id === branch.branchId))
})


test('framed capture reconcile blocks and preserves orphan when source witness drifted', async () => {
  const env = makeEnv()
  const store = env.store
  store.submitCommand({ requestId: 'req-cap2', runId: RUN_ID, expectedRevision: store.getRun(RUN_ID).revision, type: 'capture', name: 'cp2' })
  store.setOperationState('req-cap2', 'running')
  const proof = store.checkpoint(RUN_ID, 1).sourceProof
  store.beginCapture({ runId: RUN_ID, requestId: 'req-cap2', proof, topology: TOPOLOGY })
  store.saveCheckpoint({ runId: RUN_ID, epoch: 2, status: 'pending', sourceProof: proof, receipts: proof.receipts, topology: TOPOLOGY })
  store.addResource({ operationId: 'req-cap2', logicalName: 'db-point', kind: 'point', providerId: 'pnt-orphan-2' })
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) {
      env.sourceState.ep[sid][role].phase = 'sealed'
      env.sourceState.ep[sid][role].epoch = 2
    }
  }
  env.sourceState.nonceA = 'f'.repeat(32)
  const result = await env.reconcile('req-reconcile-drift')
  assert.equal(result.operation.state, 'blocked')
  assert.equal(store.checkpoint(RUN_ID, 2).status, 'blocked')
  assert.equal(env.removedPoints.includes('pnt-orphan-2'), false)
  const resource = store.resources().find(r => r.providerId === 'pnt-orphan-2')
  assert.equal(resource.lifecycle, 'created')
})


test('ending with a backend holding an XID marks the branch unknown', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const original = env.adapter.contentionRpc
  env.adapter.contentionRpc = async (vm, op, ...args) => {
    const result = await original(vm, op, ...args)
    if (op === 'backend_state' && Number(args[0]) === 101) {
      return { ...result, backendXid: '999' }
    }
    return result
  }
  await assert.rejects(
    () => env.resolve(branch.branchId, 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'unknown' &&
      /backend/.test(error.message),
  )
  assert.equal(env.store.branch(branch.branchId).state, 'unknown')
  assert.equal(env.store.getOperation('req-decide').state, 'unknown')
})

test('reconcile blocks when a backend is not idle without XID after all steps', async () => {
  const env = makeEnv()
  const restored = await env.restore()
  const branch = restored.verified[0]
  const steps = beginDecisionOp(env, 'req-backend-xid', branch.branchId, 'a-commit-b-commit')
  const store = env.store
  store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-a'], 'commit')
  store.completeStep(branch.branchId, 0, { receipt: { acknowledged: true } })
  store.beginStep(branch.branchId, 1, { intent: steps[1].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'wait_query', '0.5')
  store.completeStep(branch.branchId, 1, { receipt: { state: 'done', result: 600 } })
  store.beginStep(branch.branchId, 2, { intent: steps[2].intent })
  await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'commit')
  store.completeStep(branch.branchId, 2, { receipt: { acknowledged: true } })
  const original = env.adapter.contentionRpc
  env.adapter.contentionRpc = async (vm, op, ...args) => {
    const result = await original(vm, op, ...args)
    if (op === 'backend_state' && Number(args[0]) === 202) {
      return { ...result, backendXid: '999' }
    }
    return result
  }
  const result = await env.reconcile('req-reconcile-xid')
  assert.equal(result.operation.state, 'blocked')
  assert.equal(store.branch(branch.branchId).state, 'unknown')
  assert.ok(result.unresolved.some(u => u.id === branch.branchId))
})

test('file-backed store reopen reconciles a framed resolution without resending steps', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'fission-framed-'))
  const path = join(dir, 'store.sqlite')
  try {
    const env = makeEnv({ storePath: path })
    const restored = await env.restore()
    const branch = restored.verified[0]
    const steps = beginDecisionOp(env, 'req-file-restart', branch.branchId, 'a-commit-b-commit')
    const store = env.store
    store.beginStep(branch.branchId, 0, { intent: steps[0].intent })
    await env.adapter.contentionRpc(branch.mapping.vms['app-a'], 'commit')
    store.completeStep(branch.branchId, 0, { receipt: { acknowledged: true } })
    store.beginStep(branch.branchId, 1, { intent: steps[1].intent })
    await env.adapter.contentionRpc(branch.mapping.vms['app-b'], 'wait_query', '0.5')
    store.completeStep(branch.branchId, 1, { receipt: { state: 'done', result: 600 } })
    assert.deepEqual(store.branchSteps(branch.branchId).map(s => s.state), ['done', 'done', 'pending'])
    store.close()
    const reopened = openStore(path, { now: makeClock() })
    try {
      assert.deepEqual(reopened.branchSteps(branch.branchId).map(s => s.state), ['done', 'done', 'pending'])
      const result = await reconcileFramedRun({
        store: reopened, adapter: env.adapter, runId: RUN_ID,
        requestId: 'req-reconcile-file', expectedRevision: reopened.getRun(RUN_ID).revision,
      })
      assert.equal(result.operation.state, 'succeeded', JSON.stringify(result))
      assert.equal(reopened.branch(branch.branchId).state, 'decided')
      assert.equal(reopened.branch(branch.branchId).finalObserver, 600)
      assert.equal(env.counts.commitA, 1, 'prior step must not be resent after reopen')
      assert.equal(env.counts.commitB, 1)
      assert.equal(reopened.getOperation('req-file-restart').state, 'succeeded')
    } finally {
      reopened.close()
    }
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})


test('framed release ACK failure quarantines the child and blocks decisions', async () => {
  const env = makeEnv({ mutate: { 1: { releaseAckFails: true } } })
  const result = await env.restore()
  assert.equal(result.verified.length, 1)
  assert.equal(result.quarantined.length, 1)
  assert.match(result.quarantined[0].reason, /release ack failed/)
  const bad = env.store.snapshot(RUN_ID).branches.find(b => b.state === 'quarantined')
  assert.equal(env.children[1].ep['app-a'].app.releaseCount, 1, 'local delivery happened once')
  assert.equal(env.children[1].ep['app-a'].app.staged, null)
  await assert.rejects(
    () => env.resolve(bad.branchId, 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.equal(env.store.branchSteps(bad.branchId).length, 0)
  const sibling = result.verified[0]
  const resolved = await env.resolve(sibling.branchId, 'a-commit-b-commit', 'req-decide-sibling')
  assert.equal(resolved.branch.state, 'decided')
  assert.equal(resolved.finalObserver, 600)
  assert.equal(env.store.branch(sibling.branchId).finalObserver, 600)
})
