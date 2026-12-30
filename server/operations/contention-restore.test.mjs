import test from 'node:test'
import assert from 'node:assert/strict'
import { openStore } from '../store/store.mjs'
import { restoreContentionBranches } from './contention-restore.mjs'
import { RestoreError } from './restore.mjs'

const RUN_ID = 'run-c1'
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
const MAPPING = {
  db: { point: 'pnt-db', sourceVm: 'vm-src-db', disk: 'disk-pnt-db', of: 'vm-src-db' },
  'app-a': { point: 'pnt-a', sourceVm: 'vm-src-a', disk: 'disk-pnt-a', of: 'vm-src-a' },
  'app-b': { point: 'pnt-b', sourceVm: 'vm-src-b', disk: 'disk-pnt-b', of: 'vm-src-b' },
}
const QUERY_HASH = 'c'.repeat(64)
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
  store.publishCheckpoint({
    runId: RUN_ID, epoch: 1, sourceProof: SOURCE_PROOF,
    receipts: { epoch: 1, verified: { 'app-a': {}, 'app-b': {} } },
    mapping: MAPPING, topology: TOPOLOGY,
  })

  const vmInfo = new Map()
  const egressMap = new Map()
  const pointInfo = new Map()
  for (const [id, entry] of Object.entries(MAPPING)) {
    pointInfo.set(entry.point, { id: entry.point, of: entry.sourceVm, ready: true, disks: { boot: entry.disk } })
  }
  let children = 0
  const adapter = {
    async getPoint(id) {
      const point = pointInfo.get(id)
      if (!point) throw new Error(`unknown point ${id}`)
      return point
    },
    async createContentionGroup({ label, points, onResource }) {
      children += 1
      const index = children
      const mutate = options.mutate?.[index] ?? {}
      const network = mutate.network ?? `net-child-${index}`
      onResource({ kind: 'network', id: network })
      const vms = {}
      const disks = {}
      const mappedPoints = {}
      for (const id of ['db', 'app-a', 'app-b']) {
        const disk = mutate.disks?.[id] ?? `disk-child-${index}-${id}`
        const vm = mutate.vms?.[id] ?? `vm-child-${index}-${id}`
        onResource({ kind: 'disk', role: id, id: disk })
        onResource({ kind: 'vm', role: id, id: vm })
        vms[id] = vm
        disks[id] = disk
        mappedPoints[id] = points[id].id
        vmInfo.set(vm, { participant: id, network, index })
        if (mutate.egress?.[id]) egressMap.set(vm, true)
      }
      return {
        resources: { network, vms, disks, points: mappedPoints },
        ip: `10.0.1.${index}`,
        db: { id: vms.db },
        apps: { 'app-a': { id: vms['app-a'] }, 'app-b': { id: vms['app-b'] } },
        sessions: TOPOLOGY.sessions,
      }
    },
    async readNet(vm) {
      const info = vmInfo.get(vm)
      return { network: info?.network, egress: egressMap.get(vm) ?? false }
    },
    async contentionRpc(vm, op, ...args) {
      const info = vmInfo.get(vm)
      if (!info) throw new Error(`unknown vm ${vm}`)
      const mutate = options.mutate?.[info.index] ?? {}
      const sid = info.participant ?? info.participant
      if (op === 'balance') return 1000
      if (op === 'snapshot') {
        return {
          role: info.participant === 'db' ? 'db' : 'app', phase: 'open', epoch: 0,
          generation: 1, sent: 10, received: 20,
        }
      }
      if (op === 'status') {
        if (sid === 'db') {
          const sessionId = args[0]
          return { role: 'db', phase: 'open', epoch: 0, generation: 1 }
        }
        if (sid === 'app-a') {
          return {
            role: 'app', sessionId: 'app-a', appPid: 10,
            nonce: mutate.nonce ?? 'a'.repeat(32), backendPid: 101,
            xid: mutate.xid ?? '501', tempUuid: '11111111-1111-4111-8111-111111111111',
            queryState: 'done', queryResult: 900, queryError: null,
            admissionClosed: true, registeredQueryHash: null, registeredQueryAmount: null,
            relay: { role: 'app', phase: 'open', epoch: 0, generation: 1 },
          }
        }
        return {
          role: 'app', sessionId: 'app-b', appPid: 20,
          nonce: mutate.nonceB ?? 'b'.repeat(32), backendPid: 202,
          xid: mutate.xidB ?? '502', tempUuid: '22222222-2222-4222-8222-222222222222',
          queryState: 'running', queryResult: null, queryError: null,
          admissionClosed: true, registeredQueryHash: QUERY_HASH, registeredQueryAmount: 300,
          relay: { role: 'app', phase: 'open', epoch: 0, generation: 1 },
        }
      }
      if (op === 'contention_state') {
        const graph = JSON.parse(JSON.stringify(SOURCE_PROOF.graph))
        const identities = JSON.parse(JSON.stringify(SOURCE_PROOF.identities))
        if (mutate.edge) {
          graph.edges = [{ blocker: 999, waiter: 202 }]
          graph.sessions[202].blockingPids = [999]
          graph.summary.blockedPids = [202]
        }
        return {
          ok: true, errors: [], graph, identities,
          extraWriters: { clean: true, sessions: [], locks: [] },
          expectedEdge: graph.edges[0],
        }
      }
      throw new Error(`unexpected contentionRpc ${vm} ${op}`)
    },
  }
  return {
    store, adapter,
    restore: (overrides = {}) => restoreContentionBranches({
      store, adapter, runId: RUN_ID, requestId: 'req-fork', expectedRevision: 0,
      checkpointId: `${RUN_ID}:1`, count: 2, ...overrides,
    }),
  }
}

test('contention restore verifies two isolated three-VM children', async () => {
  const env = makeEnv()
  const result = await env.restore()
  assert.equal(result.duplicate, false)
  assert.equal(result.verified.length, 2)
  assert.equal(result.quarantined.length, 0)
  assert.equal(result.operation.state, 'succeeded')
  for (const branch of result.verified) {
    assert.deepEqual(Object.keys(branch.mapping.vms).sort(), ['app-a', 'app-b', 'db'])
    assert.deepEqual(Object.keys(branch.mapping.disks).sort(), ['app-a', 'app-b', 'db'])
    assert.equal(branch.mapping.points.db, 'pnt-db')
    assert.equal(new Set(Object.values(branch.mapping.disks)).size, 3)
    assert.notEqual(branch.mapping.network, TOPOLOGY.network)
  }
  const networks = result.verified.map(b => b.mapping.network)
  assert.equal(new Set(networks).size, 2)
  const snapshot = env.store.snapshot(RUN_ID)
  assert.equal(snapshot.branches.length, 2)
  assert.ok(snapshot.branches.every(b => b.state === 'verified'))
  assert.equal(env.store.events(RUN_ID).filter(e => e.type === 'branch.verified').length, 2)
  assert.equal(env.store.resources().filter(r => r.kind === 'vm').length, 6)
  assert.equal(env.store.resources().filter(r => r.kind === 'disk').length, 6)
})

test('reused point disk or source network quarantines only the bad child', async () => {
  const env = makeEnv({
    mutate: {
      1: { disks: { 'app-a': 'disk-pnt-a' } },
      2: { network: 'net-src' },
    },
  })
  const result = await env.restore()
  assert.equal(result.verified.length, 0)
  assert.equal(result.quarantined.length, 2)
  assert.match(result.quarantined[0].reason, /disk reuses point boot disk/)
  assert.match(result.quarantined[1].reason, /reuses source network/)
  assert.equal(result.operation.state, 'failed')
  const snapshot = env.store.snapshot(RUN_ID)
  assert.ok(snapshot.branches.every(b => b.state === 'quarantined'))
})

test('egress enabled on one participant quarantines that child while sibling verifies', async () => {
  const env = makeEnv({ mutate: { 1: { egress: { 'app-b': true } } } })
  const result = await env.restore()
  assert.equal(result.verified.length, 1)
  assert.equal(result.quarantined.length, 1)
  assert.match(result.quarantined[0].reason, /egress enabled/)
  assert.equal(result.verified[0].branchId, 'br-req-fork-2')
  assert.equal(result.operation.state, 'failed')
})

test('changed child graph or identity prevents decisions by quarantining the child', async () => {
  const env = makeEnv({ mutate: { 1: { edge: true }, 2: { nonce: 'f'.repeat(32) } } })
  const result = await env.restore()
  assert.equal(result.verified.length, 0)
  assert.equal(result.quarantined.length, 2)
  assert.ok(result.quarantined.some(q => /contention proof rejected/.test(q.reason)))
  assert.ok(result.quarantined.some(q => /contention state mismatch/.test(q.reason)))
  const snapshot = env.store.snapshot(RUN_ID)
  assert.ok(snapshot.branches.every(b => b.state === 'quarantined'))
})

test('unready checkpoint and duplicate fork requests are handled before child creation', async () => {
  const env = makeEnv()
  await assert.rejects(
    () => env.restore({ checkpointId: `${RUN_ID}:9` }),
    error => error instanceof RestoreError,
  )
  const bad = await env.store.snapshot(RUN_ID)
  assert.equal(bad.branches.length, 0)
  assert.equal(env.store.getOperation('req-fork').state, 'failed')

  const env2 = makeEnv()
  const first = await env2.restore()
  assert.equal(first.duplicate, false)
  const duplicate = await env2.restore()
  assert.equal(duplicate.duplicate, true)
  assert.equal(env2.store.snapshot(RUN_ID).branches.length, 2)
})

test('RestoreError is exported for contention restore failures', () => {
  const error = new RestoreError('x')
  assert.equal(error.name, 'RestoreError')
})
