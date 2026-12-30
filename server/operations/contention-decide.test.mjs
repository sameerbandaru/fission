import test from 'node:test'
import assert from 'node:assert/strict'
import { openStore } from '../store/store.mjs'
import { resolveContentionBranch } from './contention-decide.mjs'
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

function makeEnv(options = {}) {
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
  for (const suffix of ['A', 'B', 'C']) {
    const branchId = `br-${suffix}`
    const mapping = mappingFor(suffix)
    const vms = {
      db: `vm-${suffix}-db`, 'app-a': `vm-${suffix}-a`, 'app-b': `vm-${suffix}-b`,
    }
    mapping.vms = vms
    mapping.network = `net-${suffix}`
    mapping.ip = `10.0.1.${suffix.charCodeAt(0) - 64}`
    store.saveBranch({
      branchId, runId: RUN_ID, checkpointId: `${RUN_ID}:1`, networkId: mapping.network,
      mapping, matchedProof: SOURCE_PROOF, state: 'verified',
    })
    branchState[suffix] = {
      a: 'open', b: 'open', bQuery: 'running', bResult: null, balance: 1000, edge: true,
    }
    branchVms[`vm-${suffix}-a`] = { suffix, session: 'app-a' }
    branchVms[`vm-${suffix}-b`] = { suffix, session: 'app-b' }
    branchVms[`vm-${suffix}-db`] = { suffix, session: 'db' }
  }

  function resolveBranch(vm) {
    if (vm === 'vm-src-db') return { source: true }
    const info = branchVms[vm]
    if (!info) throw new Error(`unknown vm ${vm}`)
    return { source: false, ...info, state: branchState[info.suffix] }
  }

  const adapter = {
    async contentionRpc(vm, op, ...args) {
      const target = resolveBranch(vm)
      if (op === 'balance') {
        if (target.source) return 1000
        if (options.siblingDrift && target.suffix === options.siblingDrift) return 999
        if (options.finalOverride?.[target.suffix] !== undefined) {
          return options.finalOverride[target.suffix]
        }
        return target.state.balance
      }
      if (op === 'contention_state') {
        if (options.sourceDrift && target.source) {
          return { ok: false, errors: ['source drift'], graph: SOURCE_PROOF.graph,
            identities: SOURCE_PROOF.identities, extraWriters: { clean: true, sessions: [], locks: [] },
            expectedEdge: SOURCE_PROOF.expectedEdge }
        }
        if (options.siblingGraphDrift && target.suffix === options.siblingGraphDrift) {
          return { ok: false, errors: ['graph drift'], graph: SOURCE_PROOF.graph,
            identities: SOURCE_PROOF.identities, extraWriters: { clean: true, sessions: [], locks: [] },
            expectedEdge: SOURCE_PROOF.expectedEdge }
        }
        return { ok: true, errors: [], graph: SOURCE_PROOF.graph,
          identities: SOURCE_PROOF.identities,
          extraWriters: { clean: true, sessions: [], locks: [] },
          expectedEdge: SOURCE_PROOF.expectedEdge }
      }
      if (op === 'lock_graph') {
        const s = target.state
        return {
          summary: { edgeCount: s.edge ? 1 : 0, blockedPids: s.edge ? [202] : [] },
          edges: s.edge ? [{ blocker: 101, waiter: 202 }] : [],
        }
      }
      if (op === 'backend_state') {
        const pid = Number(args[0])
        const s = target.state
        if (pid === 101) {
          return {
            pid, exists: true,
            state: s.a === 'open' ? 'idle in transaction' : 'idle',
            backendXid: s.a === 'open' ? '501' : null,
          }
        }
        if (pid === 202) {
          return {
            pid, exists: true,
            state: s.b === 'open' ? 'idle in transaction' : 'idle',
            backendXid: s.b === 'open' ? '502' : null,
          }
        }
        return { pid, exists: false }
      }
      if (target.source) throw new Error(`unexpected source op ${op}`)
      const s = target.state
      const session = target.session
      if (op === 'commit' && session === 'app-a') {
        if (s.a !== 'open') throw new Error('app-a already resolved')
        s.a = 'committed'
        s.edge = false
        if (s.b === 'rolledback') s.balance = 900
        else if (s.bQuery === 'running') { s.bQuery = 'done'; s.bResult = 600 }
        return true
      }
      if (op === 'rollback' && session === 'app-a') {
        if (s.a !== 'open') throw new Error('app-a already resolved')
        s.a = 'rolledback'
        s.edge = false
        if (s.b === 'rolledback') s.balance = 1000
        else if (s.bQuery === 'running') { s.bQuery = 'done'; s.bResult = 700 }
        return true
      }
      if (op === 'commit' && session === 'app-b') {
        if (s.b !== 'open') throw new Error('app-b already resolved')
        s.b = 'committed'
        if (s.bQuery === 'done') s.balance = s.bResult
        return true
      }
      if (op === 'rollback' && session === 'app-b') {
        if (s.b !== 'open') throw new Error('app-b already resolved')
        s.b = 'rolledback'
        if (s.a === 'committed') s.balance = 900
        else if (s.a === 'rolledback') s.balance = 1000
        return true
      }
      if (op === 'wait_query' && session === 'app-b') {
        const result = options.badWaitResult?.[target.suffix] ?? s.bResult
        return {
          state: s.bQuery,
          query: 'UPDATE account SET balance = balance - 300 WHERE id = 1',
          result,
          error: s.bQuery === 'cancelled' ? 'QueryCanceled' : null,
        }
      }
      if (op === 'cancel_backend' && session === 'db') {
        s.bQuery = 'cancelled'
        s.edge = false
        return true
      }
      throw new Error(`unexpected op ${op} on ${vm}`)
    },
  }
  return {
    store, adapter, branchState,
    resolve: (branchId, ending, overrides = {}) => resolveContentionBranch({
      store, adapter, runId: RUN_ID, requestId: `req-${branchId}-${ending}`,
      expectedRevision: store.getRun(RUN_ID).revision,
      branchId, ending, ...overrides,
    }),
  }
}

test('ordered endings resolve three children to 600, 700 and 900', async () => {
  const env = makeEnv()
  const a = await env.resolve('br-A', 'a-commit-b-commit')
  assert.equal(a.finalObserver, 600)
  assert.equal(a.branch.state, 'decided')
  const b = await env.resolve('br-B', 'a-rollback-b-commit')
  assert.equal(b.finalObserver, 700)
  const c = await env.resolve('br-C', 'cancel-b-a-commit')
  assert.equal(c.finalObserver, 900)
  assert.equal(c.branch.state, 'decided')
  for (const [id, ending, count] of [
    ['br-A', 'a-commit-b-commit', 3],
    ['br-B', 'a-rollback-b-commit', 3],
    ['br-C', 'cancel-b-a-commit', 4],
  ]) {
    const steps = env.store.branchSteps(id)
    assert.equal(steps.length, count)
    assert.ok(steps.every(step => step.state === 'done'))
    assert.equal(env.store.branch(id).decisionIntent.ending, ending)
    assert.equal(env.store.branch(id).decisionIntent.decision, ending)
  }
  const events = env.store.events(RUN_ID).map(e => e.type)
  assert.equal(events.filter(t => t === 'branch.resolution.reserved').length, 3)
  assert.equal(events.filter(t => t === 'branch.step.intent').length, 10)
  assert.equal(events.filter(t => t === 'branch.step.completed').length, 10)
  assert.equal(events.filter(t => t === 'branch.decided').length, 3)
  assert.equal(env.store.getOperation(a.operation.requestId).state, 'succeeded')
  assert.equal(env.branchState.A.balance, 600)
  assert.equal(env.branchState.B.balance, 700)
  assert.equal(env.branchState.C.balance, 900)
})

test('competing ending is rejected after one ending is reserved or decided', async () => {
  const env = makeEnv()
  await env.resolve('br-A', 'a-commit-b-commit')
  const revision = env.store.getRun(RUN_ID).revision
  await assert.rejects(
    () => env.resolve('br-A', 'a-rollback-b-commit', { requestId: 'req-compete', expectedRevision: revision }),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.equal(env.store.branch('br-A').decisionIntent.ending, 'a-commit-b-commit')
  assert.equal(env.store.branchSteps('br-A').length, 3)
  assert.equal(env.store.getOperation('req-compete').state, 'failed')
})

test('stale revision is rejected before reserving an ending', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit', { expectedRevision: 1 }),
    error => error?.code === 'revision-conflict' || /revision/.test(error.message),
  )
  assert.equal(env.store.branch('br-A').decisionIntent, null)
  assert.equal(env.store.branchSteps('br-A').length, 0)
})

test('wrong waiter result marks the running step unknown and blocks later steps', async () => {
  const env = makeEnv({ badWaitResult: { A: 601 } })
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'unknown',
  )
  const steps = env.store.branchSteps('br-A')
  assert.equal(steps[0].state, 'done')
  assert.equal(steps[1].state, 'unknown')
  assert.equal(steps[2].state, 'pending')
  assert.equal(env.store.branch('br-A').state, 'unknown')
  assert.equal(env.store.getOperation('req-br-A-a-commit-b-commit').state, 'unknown')
  assert.throws(() => env.store.beginStep('br-A', 2), /cannot begin a step/)
})

test('injected failure after a confirmed step leaves later steps pending and rejects competition', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit', { failAt: 'after-step-2' }),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  const steps = env.store.branchSteps('br-A')
  assert.deepEqual(steps.map(s => s.state), ['done', 'done', 'pending'])
  assert.equal(env.store.branch('br-A').state, 'deciding')
  assert.equal(env.store.getOperation('req-br-A-a-commit-b-commit').state, 'failed')
  const revision = env.store.getRun(RUN_ID).revision
  await assert.rejects(
    () => env.resolve('br-A', 'a-rollback-b-commit', { requestId: 'req-compete', expectedRevision: revision }),
    error => error instanceof DecisionError,
  )
  const duplicate = await env.resolve('br-A', 'a-commit-b-commit', { requestId: 'req-br-A-a-commit-b-commit', expectedRevision: 0 })
  assert.equal(duplicate.duplicate, true)
})

test('final observer mismatch marks the branch unknown instead of decided', async () => {
  const env = makeEnv({ finalOverride: { A: 601 } })
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'unknown',
  )
  assert.equal(env.store.branch('br-A').state, 'unknown')
  assert.equal(env.store.getOperation('req-br-A-a-commit-b-commit').state, 'unknown')
})

test('source drift after a confirmed ending blocks the operation but keeps the branch decided', async () => {
  const env = makeEnv({ sourceDrift: true })
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.equal(env.store.branch('br-A').state, 'decided')
  assert.equal(env.store.getOperation('req-br-A-a-commit-b-commit').state, 'blocked')
})

test('sibling drift is detected after resolution', async () => {
  const env = makeEnv({ siblingDrift: 'B' })
  await assert.rejects(
    () => env.resolve('br-A', 'a-commit-b-commit'),
    error => error instanceof DecisionError && error.status === 'blocked',
  )
  assert.equal(env.store.branch('br-A').state, 'decided')
})
