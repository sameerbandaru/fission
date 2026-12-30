import test from 'node:test'
import assert from 'node:assert/strict'
import { openStore } from '../store/store.mjs'
import { resolveContentionBranch } from './contention-decide.mjs'
import { reconcileContentionRun } from './contention-reconcile.mjs'
import { DecisionError } from './decide.mjs'

const RUN_ID = 'run-c1'
const QUERY_HASH = 'c'.repeat(64)
const TOPOLOGY = {
  network: 'net-src',
  vms: { db: 'vm-src-db', 'app-a': 'vm-src-a', 'app-b': 'vm-src-b' },
  disks: { db: 'disk-src-db', 'app-a': 'disk-src-a', 'app-b': 'disk-src-b' },
  ip: '10.0.0.2',
  sessions: [
    { id: 'app-a', appId: 'app-a', dbId: 'db' },
    { id: 'app-b', appId: 'app-b', dbId: 'db' },
  ],
}
const SOURCE_PROOF = {
  version: 1,
  blocker: {
    sessionId: 'app-a', appPid: 10, nonce: 'a'.repeat(32), backendPid: 101,
    xid: '501', tempUuid: '11111111-1111-4111-8111-111111111111',
    queryState: 'done', insideBalance: 900, registeredQueryHash: null,
  },
  waiter: {
    sessionId: 'app-b', appPid: 20, nonce: 'b'.repeat(32), backendPid: 202,
    xid: '502', tempUuid: '22222222-2222-4222-8222-222222222222',
    queryState: 'running', registeredQueryHash: QUERY_HASH,
    registeredQueryAmount: 300, admissionClosed: true,
  },
  observerBalance: 1000,
  delivery: null,
  graph: {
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
  errors: [],
}

function makeClock(start = '2026-12-29T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

function makeEnv() {
  const store = openStore(':memory:', { now: makeClock() })
  store.createRun({
    id: RUN_ID, imageDigest: 'sha256:abc123', clusterId: 'cluster-1',
    workload: 'contention', source: TOPOLOGY.vms,
    sessions: TOPOLOGY.sessions, debit: 100,
  })
  store.beginCapture({ runId: RUN_ID, proof: SOURCE_PROOF, topology: TOPOLOGY })
  const mappingFor = suffix => ({
    db: { point: `pnt-db-${suffix}`, sourceVm: 'vm-src-db', disk: `disk-pnt-db-${suffix}`, of: 'vm-src-db' },
    'app-a': { point: `pnt-a-${suffix}`, sourceVm: 'vm-src-a', disk: `disk-pnt-a-${suffix}`, of: 'vm-src-a' },
    'app-b': { point: `pnt-b-${suffix}`, sourceVm: 'vm-src-b', disk: `disk-pnt-b-${suffix}`, of: 'vm-src-b' },
  })
  store.publishCheckpoint({
    runId: RUN_ID, epoch: 1, sourceProof: SOURCE_PROOF,
    receipts: { epoch: 1, verified: { 'app-a': {}, 'app-b': {} } },
    mapping: mappingFor('1'), topology: TOPOLOGY,
  })
  const branchState = {}
  const branchVms = {}
  const calls = { commitA: 0, commitB: 0, cancel: 0 }
  for (const suffix of ['A', 'B', 'C']) {
    const branchId = `br-${suffix}`
    const mapping = mappingFor(suffix)
    const vms = { db: `vm-${suffix}-db`, 'app-a': `vm-${suffix}-a`, 'app-b': `vm-${suffix}-b` }
    mapping.vms = vms
    mapping.network = `net-${suffix}`
    mapping.ip = `10.0.1.${suffix.charCodeAt(0) - 64}`
    store.saveBranch({
      branchId, runId: RUN_ID, checkpointId: `${RUN_ID}:1`, networkId: mapping.network,
      mapping, matchedProof: SOURCE_PROOF, state: 'verified',
    })
    branchState[suffix] = {
      a: 'open', b: 'open', bQuery: 'running', bResult: null, balance: 1000, edge: true,
      backendA: { pid: 101, exists: true, state: 'idle in transaction', waitEventType: 'Client', backendXid: '501' },
      backendB: { pid: 202, exists: true, state: 'active', waitEventType: 'Lock', backendXid: '502' },
    }
    branchVms[`vm-${suffix}-a`] = { suffix, session: 'app-a' }
    branchVms[`vm-${suffix}-b`] = { suffix, session: 'app-b' }
    branchVms[`vm-${suffix}-db`] = { suffix, session: 'db' }
  }

  function target(vm) {
    if (vm === 'vm-src-db') return { source: true }
    const info = branchVms[vm]
    if (!info) throw new Error(`unknown vm ${vm}`)
    return { source: false, ...info, state: branchState[info.suffix] }
  }

  const adapter = {
    async inventory() { return { machines: [], disks: [], networks: [], points: [] } },
    async removePoint() { return true },
    async contentionRpc(vm, op, ...args) {
      const t = target(vm)
      if (op === 'balance') {
        if (t.source) return 1000
        return t.state.balance
      }
      if (op === 'contention_state') {
        return {
          ok: true, errors: [], graph: SOURCE_PROOF.graph,
          identities: SOURCE_PROOF.identities,
          extraWriters: { clean: true, sessions: [], locks: [] },
          expectedEdge: SOURCE_PROOF.expectedEdge,
        }
      }
      if (op === 'lock_graph') {
        return {
          summary: { edgeCount: t.state.edge ? 1 : 0, blockedPids: t.state.edge ? [202] : [] },
          edges: t.state.edge ? [{ blocker: 101, waiter: 202 }] : [],
        }
      }
      if (op === 'backend_state') {
        const pid = Number(args[0])
        if (pid === 101) return { ...t.state.backendA }
        if (pid === 202) return { ...t.state.backendB }
        return { pid, exists: false }
      }
      if (t.source) throw new Error(`unexpected source op ${op}`)
      const s = t.state
      if (op === 'commit' && t.session === 'app-a') {
        if (s.a !== 'open') throw new Error('app-a already resolved')
        s.a = 'committed'; s.edge = false
        s.backendA = { pid: 101, exists: true, state: 'idle', waitEventType: 'Client', backendXid: null }
        if (s.b === 'rolledback') s.balance = 900
        else {
          s.balance = 900
          if (s.bQuery === 'running') { s.bQuery = 'done'; s.bResult = 600 }
        }
        calls.commitA += 1
        return true
      }
      if (op === 'rollback' && t.session === 'app-a') {
        if (s.a !== 'open') throw new Error('app-a already resolved')
        s.a = 'rolledback'; s.edge = false
        s.backendA = { pid: 101, exists: true, state: 'idle', waitEventType: 'Client', backendXid: null }
        if (s.b === 'rolledback') s.balance = 1000
        else if (s.bQuery === 'running') { s.bQuery = 'done'; s.bResult = 700 }
        return true
      }
      if (op === 'commit' && t.session === 'app-b') {
        if (s.b !== 'open') throw new Error('app-b already resolved')
        s.b = 'committed'
        s.backendB = { pid: 202, exists: true, state: 'idle', waitEventType: 'Client', backendXid: null }
        if (s.bQuery === 'done') s.balance = s.bResult
        calls.commitB += 1
        return true
      }
      if (op === 'rollback' && t.session === 'app-b') {
        if (s.b !== 'open') throw new Error('app-b already resolved')
        s.b = 'rolledback'
        s.backendB = { pid: 202, exists: true, state: 'idle', waitEventType: 'Client', backendXid: null }
        if (s.a === 'committed') s.balance = 900
        else if (s.a === 'rolledback') s.balance = 1000
        return true
      }
      if (op === 'wait_query' && t.session === 'app-b') {
        return {
          state: s.bQuery, query: 'UPDATE', result: s.bResult,
          error: s.bQuery === 'cancelled' ? 'QueryCanceled' : null,
        }
      }
      if (op === 'cancel_backend' && t.session === 'db') {
        s.bQuery = 'cancelled'; s.edge = false
        s.backendB = {
          pid: 202, exists: true, state: 'idle in transaction (aborted)',
          waitEventType: 'Client', backendXid: '502',
        }
        calls.cancel += 1
        return true
      }
      throw new Error(`unexpected op ${op} on ${vm}`)
    },
  }
  const resolve = (branchId, ending, overrides = {}) => resolveContentionBranch({
    store, adapter, runId: RUN_ID, requestId: `req-${branchId}-${ending}`,
    expectedRevision: store.getRun(RUN_ID).revision, branchId, ending, ...overrides,
  })
  const reconcile = () => reconcileContentionRun({
    store, adapter, runId: RUN_ID, requestId: `req-reconcile-${Date.now()}`,
    expectedRevision: store.getRun(RUN_ID).revision,
  })
  return { store, adapter, branchState, calls, resolve, reconcile }
}

test('restart between steps resumes only provably undispatched steps without resending', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit', { failAt: 'after-step-1' }),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.deepEqual(env.store.branchSteps('br-A').map(s => s.state), ['done', 'pending', 'pending'])
  assert.equal(env.calls.commitA, 1)
  assert.equal(env.calls.commitB, 0)
  env.store.setOperationState('req-br-A-a-commit-b-commit', 'running')

  const result = await env.reconcile()
  assert.equal(result.operation.state, 'succeeded')
  const branch = env.store.branch('br-A')
  assert.equal(branch.state, 'decided')
  assert.equal(branch.finalObserver, 600)
  assert.ok(env.store.branchSteps('br-A').every(s => s.state === 'done'))
  assert.equal(env.calls.commitA, 1, 'confirmed step must not be resent')
  assert.equal(env.calls.commitB, 1)
  assert.equal(env.store.getOperation('req-br-A-a-commit-b-commit').state, 'succeeded')
})

test('loss before a running mutation blocks the branch without dispatching it', async () => {
  const env = makeEnv()
  env.store.reserveEnding('br-A', { ending: 'a-commit-b-commit' })
  env.store.beginStep('br-A', 0, {
    intent: { targetSession: 'app-a', action: 'commit' },
  })
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'blocked')
  assert.equal(env.store.branch('br-A').state, 'unknown')
  assert.equal(env.store.branchSteps('br-A')[0].state, 'unknown')
  assert.equal(env.calls.commitA, 0, 'ambiguous mutation must never be dispatched')
  assert.ok(result.unresolved.some(u => u.id === 'br-A'))
})

test('loss after a running mutation proves the step and resumes later pending steps', async () => {
  const env = makeEnv()
  env.store.reserveEnding('br-A', { ending: 'a-commit-b-commit' })
  env.store.beginStep('br-A', 0, {
    intent: { targetSession: 'app-a', action: 'commit' },
  })
  await env.adapter.contentionRpc('vm-A-a', 'commit')
  assert.equal(env.calls.commitA, 1)
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'succeeded')
  assert.equal(env.store.branch('br-A').state, 'decided')
  assert.equal(env.store.branch('br-A').finalObserver, 600)
  assert.equal(env.calls.commitA, 1, 'recovered step must not be resent')
  assert.equal(env.calls.commitB, 1)
})

test('cancel ending running step is recovered from waiter cancellation then completes at 900', async () => {
  const env = makeEnv()
  env.store.reserveEnding('br-C', { ending: 'cancel-b-a-commit' })
  env.store.beginStep('br-C', 0, {
    intent: { targetSession: 'db', action: 'cancel-backend', targetsSession: 'app-b' },
  })
  await env.adapter.contentionRpc('vm-C-db', 'cancel_backend', '202')
  assert.equal(env.calls.cancel, 1)
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'succeeded')
  const branch = env.store.branch('br-C')
  assert.equal(branch.state, 'decided')
  assert.equal(branch.finalObserver, 900)
  assert.equal(env.calls.cancel, 1)
  assert.ok(env.store.branchSteps('br-C').every(s => s.state === 'done'))
})

test('ambiguous running commit for app-b blocks without resending', async () => {
  const env = makeEnv()
  env.store.reserveEnding('br-A', { ending: 'a-commit-b-commit' })
  env.store.beginStep('br-A', 0, { intent: { targetSession: 'app-a', action: 'commit' } })
  await env.adapter.contentionRpc('vm-A-a', 'commit')
  env.store.completeStep('br-A', 0, { receipt: { acknowledged: true } })
  env.store.beginStep('br-A', 1, {
    intent: { targetSession: 'app-b', action: 'wait-query', expectedBalance: 600 },
  })
  env.store.completeStep('br-A', 1, { receipt: { state: 'done', result: 600 } })
  env.store.beginStep('br-A', 2, { intent: { targetSession: 'app-b', action: 'commit' } })
  // Intent is durable but the guest has not committed app-b.
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'blocked')
  assert.equal(env.store.branch('br-A').state, 'unknown')
  assert.equal(env.calls.commitB, 0, 'ambiguous commit must not be dispatched')
  assert.ok(result.unresolved.some(u => u.id === 'br-A'))
})

test('clean reconcile succeeds without touching verified branches', async () => {
  const env = makeEnv()
  const result = await env.reconcile()
  assert.equal(result.operation.state, 'succeeded')
  assert.equal(env.store.branch('br-A').state, 'verified')
  assert.equal(result.classifications.length, 0)
})
