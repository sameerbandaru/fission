import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter } from '../virtax/adapter.mjs'
import {
  openStore,
  RevisionConflictError,
  ValidationError,
} from '../store/store.mjs'
import { captureCheckpoint, CaptureError } from './capture.mjs'
import {
  checkpointIdFor,
  parseCheckpointId,
  restoreBranches,
  RestoreError,
} from './restore.mjs'

const IMAGE = 'docker.io/example/fission:latest'
const RUN_ID = 'run-1'
const DEBIT = 100
const ROLES = ['app', 'db']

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

async function startEnv({ debit = DEBIT, capture = true } = {}) {
  const roles = new Map()
  const guests = new Map()
  const balances = new Map()
  const counts = { arms: 0, seals: 0, inspections: 0, statuses: 0 }
  const tickets = []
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
        tickets.push({ machine, ticket: command[4] })
        dbMachine = machine
        linkGeneration += 1
        g.phase = 'open'
        g.epoch = 0
        g.generation = linkGeneration
      } else if (op === 'join') {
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
        value = balances.get(dbMachine) ?? 1000
      } else if (op === 'commit') {
        balances.set(dbMachine, 1000 - debit)
        value = true
      } else if (op === 'rollback') {
        balances.set(dbMachine, 1000)
        value = true
      } else if (op === 'extra') {
        balances.set(dbMachine, 800 - debit)
        value = true
      }
      return { output: JSON.stringify({ value }) }
    },
  })
  const c = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  const adapter = createAdapter(c, {
    now: () => time,
    sleep: async ms => {
      time += ms
    },
    log: () => {},
  })
  const store = openStore(':memory:', { now: makeClock() })
  store.createRun({
    id: RUN_ID,
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'vm-app', db: 'vm-db' },
    debit,
  })
  const source = await adapter.createPair({
    label: 'source',
    name: 'fission-test-source',
    image: IMAGE,
    debit,
  })
  const captureFn = (overrides = {}) => captureCheckpoint({
    store,
    adapter,
    runId: RUN_ID,
    requestId: 'req-1',
    expectedRevision: 0,
    source,
    name: 'fission-test',
    failAt: null,
    ...overrides,
  })
  let captured = null
  if (capture) captured = await captureFn()
  return {
    plane,
    c,
    adapter,
    store,
    source,
    guests,
    counts,
    tickets,
    capture: captureFn,
    get checkpoint() {
      return captured?.checkpoint ?? null
    },
    restore: (overrides = {}) => restoreBranches({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-2',
      expectedRevision: 1,
      checkpointId: `${RUN_ID}:1`,
      count: 2,
      ...overrides,
    }),
    close: async () => {
      store.close()
      await c.close()
      await plane.close()
    },
  }
}

function roleMapOf(env) {
  const mapping = env.checkpoint.mapping
  const topology = env.checkpoint.topology
  return { mapping, topology }
}

// ---------------------------------------------------------------------------
// Identifiers and errors
// ---------------------------------------------------------------------------

test('checkpointIdFor and parseCheckpointId round-trip and reject malformed ids', () => {
  assert.equal(checkpointIdFor('run-1', 2), 'run-1:2')
  assert.deepEqual(parseCheckpointId('run-1:2'), { runId: 'run-1', epoch: 2 })
  // Split at the last colon so run IDs may contain colons.
  assert.deepEqual(parseCheckpointId('run:a:b:3'), { runId: 'run:a:b', epoch: 3 })
  assert.deepEqual(parseCheckpointId('run-1:10'), { runId: 'run-1', epoch: 10 })

  for (const bad of ['', 'run-1', ':1', 'run-1:', 'run-1:0', 'run-1:-1', 'run-1:1.5', 'run-1:abc', 'run-1: 1', ' :1', 42, null]) {
    assert.throws(() => parseCheckpointId(bad), Error, JSON.stringify(bad))
  }
})

test('RestoreError merges and deduplicates provider IDs from causes', () => {
  const cause = new RestoreError('inner', { providerIds: ['pnt_1', 'pnt_1', '', 42] })
  assert.deepEqual(cause.providerIds, ['pnt_1'])
  const outer = new RestoreError('outer', {
    providerIds: ['pnt_1', 'pnt_2'],
    cause,
    quarantined: [{ branchId: 'br-1' }],
    verified: [{ branchId: 'br-2' }],
  })
  assert.equal(outer.name, 'RestoreError')
  assert.deepEqual(outer.providerIds, ['pnt_1', 'pnt_2'])
  assert.deepEqual(outer.quarantined, [{ branchId: 'br-1' }])
  assert.deepEqual(outer.verified, [{ branchId: 'br-2' }])
  assert.equal(outer.cause, cause)
  const plain = new RestoreError('plain', { providerIds: ['a', 'b', 'a'], cause: new Error('boom') })
  assert.deepEqual(plain.providerIds, ['a', 'b'])
  assert.equal(plain.cause.message, 'boom')
})

// ---------------------------------------------------------------------------
// Happy path
// ---------------------------------------------------------------------------

test('happy path count=2 restores two verified isolated children with fresh tickets', async () => {
  const env = await startEnv()
  try {
    const { mapping, topology } = roleMapOf(env)
    const ticketsBefore = env.tickets.length
    const result = await env.restore({ count: 2 })

    assert.equal(result.duplicate, false)
    assert.equal(result.checkpointId, 'run-1:1')
    assert.equal(result.epoch, 1)
    assert.equal(result.quarantined.length, 0)
    assert.equal(result.verified.length, 2)
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.operation.error, null)
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-1', 'br-req-2-2'])
    assert.equal(env.store.getRun(RUN_ID).revision, 2)
    assert.equal(env.store.getRun(RUN_ID).phase, 'ready')

    const branches = env.store.branches(RUN_ID)
    assert.deepEqual(branches.map(branch => branch.branchId), ['br-req-2-1', 'br-req-2-2'])
    const seen = { networks: new Set(), vms: new Set(), disks: new Set() }
    for (const branch of branches) {
      assert.equal(branch.state, 'verified')
      assert.equal(branch.runId, RUN_ID)
      assert.equal(branch.checkpointId, 'run-1:1')
      assert.deepEqual(branch.matchedProof, env.checkpoint.sourceProof)
      assert.equal(branch.decisionIntent, null)
      const childMapping = branch.mapping
      assert.equal(childMapping.checkpointId, 'run-1:1')
      assert.equal(childMapping.network, branch.networkId)
      assert.equal(childMapping.points.app, mapping.app.point)
      assert.equal(childMapping.points.db, mapping.db.point)
      assert.equal(typeof childMapping.ip, 'string')
      assert.ok(childMapping.ip.length > 0)

      assert.notEqual(childMapping.network, topology.network)
      assert.ok(!seen.networks.has(childMapping.network))
      seen.networks.add(childMapping.network)

      for (const role of ROLES) {
        assert.ok(!seen.vms.has(childMapping.vms[role]), `duplicate VM ${childMapping.vms[role]}`)
        seen.vms.add(childMapping.vms[role])
        assert.ok(!seen.disks.has(childMapping.disks[role]), `duplicate disk ${childMapping.disks[role]}`)
        seen.disks.add(childMapping.disks[role])
        assert.notEqual(childMapping.vms[role], topology.vms.app)
        assert.notEqual(childMapping.vms[role], topology.vms.db)
        assert.notEqual(childMapping.disks[role], topology.disks.app)
        assert.notEqual(childMapping.disks[role], topology.disks.db)
        assert.notEqual(childMapping.disks[role], mapping.app.disk)
        assert.notEqual(childMapping.disks[role], mapping.db.disk)
      }
      assert.notEqual(childMapping.vms.app, childMapping.vms.db)
      assert.notEqual(childMapping.disks.app, childMapping.disks.db)
    }

    // Events: created then verified for each child, then operation success.
    const events = env.store.events(RUN_ID)
    const created = events.filter(event => event.type === 'branch.created')
    const verifiedEvents = events.filter(event => event.type === 'branch.verified')
    assert.equal(created.length, 2)
    assert.equal(verifiedEvents.length, 2)
    assert.deepEqual(created.map(event => event.data), [
      { branchId: 'br-req-2-1', checkpointId: 'run-1:1', index: 1 },
      { branchId: 'br-req-2-2', checkpointId: 'run-1:1', index: 2 },
    ])
    for (const event of created) assert.equal(event.op, 'req-2')
    assert.deepEqual(verifiedEvents.map(event => event.data.branchId), ['br-req-2-1', 'br-req-2-2'])
    for (const event of verifiedEvents) {
      assert.equal(event.op, 'req-2')
      const branch = env.store.branch(event.data.branchId)
      assert.equal(event.data.checkpointId, 'run-1:1')
      assert.equal(event.data.network, branch.mapping.network)
      assert.deepEqual(event.data.vms, branch.mapping.vms)
      assert.deepEqual(event.data.disks, branch.mapping.disks)
      assert.deepEqual(event.data.points, branch.mapping.points)
    }
    assert.ok(!events.some(event => event.type === 'branch.quarantined'))
    assert.equal(events.at(-1).type, 'operation.succeeded')

    // Child resources are recorded with dependencies.
    const resources = env.store.resources()
    for (let i = 1; i <= 2; i++) {
      const branch = env.store.branch(`br-req-2-${i}`)
      const byName = name => resources.find(resource => resource.logicalName === name)
      const net = byName(`child-${i}-network`)
      assert.ok(net)
      assert.equal(net.kind, 'network')
      assert.equal(net.operationId, 'req-2')
      assert.equal(net.providerId, branch.mapping.network)
      assert.deepEqual(net.dependencies, [])
      assert.equal(net.lifecycle, 'created')
      for (const role of ROLES) {
        const disk = byName(`child-${i}-${role}-disk`)
        assert.ok(disk)
        assert.equal(disk.kind, 'disk')
        assert.equal(disk.operationId, 'req-2')
        assert.equal(disk.providerId, branch.mapping.disks[role])
        assert.deepEqual(disk.dependencies, [mapping[role].point])
        const vm = byName(`child-${i}-${role}-vm`)
        assert.ok(vm)
        assert.equal(vm.kind, 'vm')
        assert.equal(vm.operationId, 'req-2')
        assert.equal(vm.providerId, branch.mapping.vms[role])
        assert.deepEqual(vm.dependencies, [mapping[role].disk, branch.mapping.network])
      }
    }

    // Every listen ticket across source, capture resume and children is fresh and never persisted.
    const newTickets = env.tickets.slice(ticketsBefore)
    assert.equal(newTickets.length, 2)
    const allTickets = env.tickets.map(entry => entry.ticket)
    assert.equal(new Set(allTickets).size, allTickets.length)
    assert.equal(allTickets.length, ticketsBefore + 2)
    for (const ticket of allTickets) assert.match(ticket, /^[0-9a-f]{64}$/)
    const snapshotText = JSON.stringify(env.store.snapshot(RUN_ID))
    for (const ticket of allTickets) assert.ok(!snapshotText.includes(ticket))

    // Decisions are allowed on a verified branch.
    const decided = env.store.recordDecision('br-req-2-1', {
      decision: 'commit',
      finalObserver: 900,
    })
    assert.deepEqual(decided.decisionIntent, { decision: 'commit' })
    assert.equal(decided.state, 'verified')
  } finally {
    await env.close()
  }
})

test('timing hooks record restored-query and branch per child including quarantined children', async () => {
  const env = await startEnv()
  try {
    const { mapping } = roleMapOf(env)
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        const child = await env.adapter.createPair(options)
        if (options.label === 'child-1') {
          return {
            ...child,
            resources: {
              ...child.resources,
              disks: { ...child.resources.disks, app: mapping.app.disk },
            },
          }
        }
        return child
      },
    }
    let clock = 0
    const nowMs = () => {
      clock += 11
      return clock
    }
    const samples = []
    const result = await env.restore({
      adapter: wrapped,
      count: 2,
      nowMs,
      onTiming: (kind, ms, meta) => samples.push({ kind, ms, meta }),
    })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.deepEqual(result.quarantined.map(entry => entry.branchId), ['br-req-2-1'])
    assert.equal(samples.length, 4)
    for (const sample of samples) {
      assert.ok(sample.ms >= 0, `negative timing ${JSON.stringify(sample)}`)
      assert.ok(Number.isFinite(sample.ms))
      assert.ok(sample.meta.branchId === 'br-req-2-1' || sample.meta.branchId === 'br-req-2-2')
    }
    for (const branchId of ['br-req-2-1', 'br-req-2-2']) {
      const kinds = samples.filter(sample => sample.meta.branchId === branchId).map(sample => sample.kind)
      assert.deepEqual(kinds, ['restored-query', 'branch'])
    }
  } finally {
    await env.close()
  }
})

test('restore rejects non-function timing hooks before changing state', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    await assert.rejects(env.restore({ onTiming: 'later' }), /onTiming must be a function/)
    await assert.rejects(env.restore({ nowMs: 5 }), /nowMs must be a function/)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Validation, stale revision and duplicates
// ---------------------------------------------------------------------------

test('invalid arguments are rejected before any state change', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    const ticketsBefore = env.tickets.length
    const badInputs = [
      { count: 0 },
      { count: 4 },
      { count: 1.5 },
      { count: '2' },
      { count: null },
      { checkpointId: 'bad' },
      { checkpointId: 'run-1' },
      { checkpointId: 'run-1:' },
      { checkpointId: ':1' },
      { checkpointId: 'run-1:0' },
      { checkpointId: 'run-1:1.5' },
      { checkpointId: 'run-1:abc' },
      { checkpointId: 'other-run:1' },
      { checkpointId: '' },
      { expectedRevision: -1 },
      { expectedRevision: 1.5 },
      { expectedRevision: '1' },
      { runId: '' },
      { requestId: '' },
      { store: null },
      { adapter: null },
    ]
    for (const overrides of badInputs) {
      await assert.rejects(env.restore(overrides), Error, JSON.stringify(overrides))
    }
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.store.getRun(RUN_ID).revision, 1)
    assert.equal(env.store.getRun(RUN_ID).nextEpoch, 2)
    assert.equal(env.store.branches(RUN_ID).length, 0)
    assert.equal(env.tickets.length, ticketsBefore)
  } finally {
    await env.close()
  }
})

test('stale expectedRevision is rejected before branches or resources are allocated', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    const ticketsBefore = env.tickets.length
    await assert.rejects(env.restore({ expectedRevision: 0 }), error => {
      assert.ok(error instanceof RevisionConflictError)
      assert.equal(error.code, 'revision-conflict')
      return true
    })
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.store.branches(RUN_ID).length, 0)
    assert.equal(env.store.getRun(RUN_ID).revision, 1)
    assert.equal(env.tickets.length, ticketsBefore)
  } finally {
    await env.close()
  }
})

test('duplicate requestId returns the original operation without creating new branches', async () => {
  const env = await startEnv()
  try {
    const first = await env.restore({ count: 2 })
    const snapshotBefore = env.store.snapshot(RUN_ID)
    const ticketsBefore = env.tickets.length

    const duplicate = await env.restore({ count: 2 })
    assert.equal(duplicate.duplicate, true)
    assert.deepEqual(duplicate.operation, first.operation)
    assert.equal(duplicate.run.revision, 2)
    assert.equal(env.store.branches(RUN_ID).length, 2)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.tickets.length, ticketsBefore)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Pre-creation failures
// ---------------------------------------------------------------------------

test('aborted checkpoint epoch is not ready and creates no branch', async () => {
  const env = await startEnv({ capture: false })
  try {
    let caught
    try {
      await env.capture({ failAt: 'before-publish' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'aborted')
    const revision = env.store.getRun(RUN_ID).revision
    const ticketsBefore = env.tickets.length
    const branchesBefore = env.store.branches(RUN_ID).length

    await assert.rejects(
      env.restore({ expectedRevision: revision, count: 1 }),
      error => {
        assert.ok(error instanceof RestoreError)
        assert.equal(error.name, 'RestoreError')
        assert.equal(error.message, 'checkpoint run-1:1 is not ready')
        return true
      },
    )
    assert.equal(env.store.getOperation('req-2').state, 'failed')
    assert.equal(env.store.getOperation('req-2').error, 'checkpoint run-1:1 is not ready')
    assert.equal(env.store.branches(RUN_ID).length, branchesBefore)
    assert.equal(env.tickets.length, ticketsBefore)
  } finally {
    await env.close()
  }
})

test('missing checkpoint epoch fails the operation and creates no branch', async () => {
  const env = await startEnv()
  try {
    const ticketsBefore = env.tickets.length
    await assert.rejects(
      env.restore({ checkpointId: 'run-1:5', count: 1 }),
      error => {
        assert.ok(error instanceof RestoreError)
        assert.match(error.message, /checkpoint run-1:5 is not available/)
        return true
      },
    )
    assert.equal(env.store.getOperation('req-2').state, 'failed')
    assert.match(env.store.getOperation('req-2').error, /not available/)
    assert.equal(env.store.branches(RUN_ID).length, 0)
    assert.equal(env.tickets.length, ticketsBefore)
  } finally {
    await env.close()
  }
})

for (const variant of ['failed', 'doubtful', 'not-ready', 'wrong-of', 'wrong-disk', 'missing', 'null']) {
  test(`unhealthy stored point (${variant}) prevents any child creation and reports provider IDs`, async () => {
    const env = await startEnv()
    try {
      const { mapping } = roleMapOf(env)
      const appPoint = mapping.app
      const wrapped = {
        ...env.adapter,
        async getPoint(pointOrId) {
          const id = typeof pointOrId === 'string' ? pointOrId : pointOrId?.id
          if (id !== appPoint.point) return env.adapter.getPoint(pointOrId)
          if (variant === 'missing') throw new Error('point missing')
          if (variant === 'null') return null
          const real = await env.adapter.getPoint(pointOrId)
          if (variant === 'failed') return { ...real, failed: 'machine stopped' }
          if (variant === 'doubtful') return { ...real, doubtful: 'layer in doubt' }
          if (variant === 'not-ready') return { ...real, ready: false }
          if (variant === 'wrong-of') return { ...real, of: 'mch_other' }
          if (variant === 'wrong-disk') return { ...real, disks: { ...real.disks, boot: 'dsk_other' } }
          return real
        },
      }
      const resourcesBefore = env.store.resources().length
      const ticketsBefore = env.tickets.length

      let caught
      try {
        await env.restore({ adapter: wrapped, count: 1 })
      } catch (error) {
        caught = error
      }
      assert.ok(caught instanceof RestoreError, `expected RestoreError, got ${String(caught)}`)
      assert.equal(caught.name, 'RestoreError')
      assert.match(caught.message, /not healthy/)
      for (const id of [appPoint.point, appPoint.of, appPoint.disk]) {
        assert.ok(caught.providerIds.includes(id), `missing ${id} in ${caught.providerIds.join(',')}`)
      }
      assert.deepEqual(caught.providerIds, [...new Set(caught.providerIds)])
      assert.equal(env.store.getOperation('req-2').state, 'failed')
      assert.match(env.store.getOperation('req-2').error, /not healthy/)
      assert.equal(env.store.branches(RUN_ID).length, 0)
      assert.equal(env.tickets.length, ticketsBefore)
      assert.equal(env.store.resources().length, resourcesBefore)
    } finally {
      await env.close()
    }
  })
}

test('unhealthy db point reports its own provider IDs and stops before creating children', async () => {
  const env = await startEnv()
  try {
    const { mapping } = roleMapOf(env)
    const dbPoint = mapping.db
    let appChecks = 0
    const wrapped = {
      ...env.adapter,
      async getPoint(pointOrId) {
        const id = typeof pointOrId === 'string' ? pointOrId : pointOrId?.id
        if (id === mapping.app.point) {
          appChecks += 1
          return env.adapter.getPoint(pointOrId)
        }
        if (id === dbPoint.point) {
          return { id: dbPoint.point, of: dbPoint.of, ready: true, disks: { boot: 'dsk_wrong' } }
        }
        return env.adapter.getPoint(pointOrId)
      },
    }
    let caught
    try {
      await env.restore({ adapter: wrapped, count: 1 })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof RestoreError)
    assert.equal(appChecks, 1)
    for (const id of [dbPoint.point, dbPoint.of, dbPoint.disk]) {
      assert.ok(caught.providerIds.includes(id), `missing ${id} in ${caught.providerIds.join(',')}`)
    }
    assert.equal(env.store.branches(RUN_ID).length, 0)
    assert.equal(env.store.getOperation('req-2').state, 'failed')
  } finally {
    await env.close()
  }
})

test('adapter getPoint provider IDs are merged into RestoreError', async () => {
  const env = await startEnv()
  try {
    const { mapping } = roleMapOf(env)
    const wrapped = {
      ...env.adapter,
      async getPoint() {
        throw Object.assign(new Error('provider said no'), { providerIds: ['pnt_extra', mapping.app.point] })
      },
    }
    let caught
    try {
      await env.restore({ adapter: wrapped, count: 1 })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof RestoreError)
    assert.ok(caught.providerIds.includes('pnt_extra'))
    for (const id of [mapping.app.point, mapping.app.of, mapping.app.disk]) {
      assert.ok(caught.providerIds.includes(id))
    }
    assert.equal(caught.cause.message, 'provider said no')
    assert.equal(env.store.branches(RUN_ID).length, 0)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Quarantine and sibling integrity
// ---------------------------------------------------------------------------

test('a child that reuses the point boot disk is quarantined while its sibling stays verified', async () => {
  const env = await startEnv()
  try {
    const { mapping } = roleMapOf(env)
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        const child = await env.adapter.createPair(options)
        if (options.label === 'child-1') {
          return {
            ...child,
            resources: {
              ...child.resources,
              disks: { ...child.resources.disks, app: mapping.app.disk },
            },
          }
        }
        return child
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined.length, 1)
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.match(result.quarantined[0].reason, /reuses point boot disk/)
    assert.equal(result.operation.state, 'failed')
    assert.equal(result.operation.error, 'quarantined branches: br-req-2-1')

    const quarantinedBranch = env.store.branch('br-req-2-1')
    assert.equal(quarantinedBranch.state, 'quarantined')
    assert.equal(quarantinedBranch.mapping, null)
    const verifiedBranch = env.store.branch('br-req-2-2')
    assert.equal(verifiedBranch.state, 'verified')
    assert.deepEqual(verifiedBranch.matchedProof, env.checkpoint.sourceProof)

    assert.throws(
      () => env.store.recordDecision('br-req-2-1', { decision: 'commit' }),
      error => error instanceof ValidationError && /is quarantined/.test(error.message),
    )
    assert.deepEqual(
      env.store.recordDecision('br-req-2-2', { decision: 'commit' }).decisionIntent,
      { decision: 'commit' },
    )
  } finally {
    await env.close()
  }
})

test('a child that reuses a source disk is quarantined while its sibling stays verified', async () => {
  const env = await startEnv()
  try {
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        const child = await env.adapter.createPair(options)
        if (options.label === 'child-1') {
          return {
            ...child,
            resources: {
              ...child.resources,
              disks: { ...child.resources.disks, db: env.source.resources.disks.db },
            },
          }
        }
        return child
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.match(result.quarantined[0].reason, /reuses source disk/)
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    assert.throws(
      () => env.store.recordDecision('br-req-2-1', { decision: 'rollback' }),
      ValidationError,
    )
  } finally {
    await env.close()
  }
})

test('a child reusing the source network is quarantined', async () => {
  const env = await startEnv()
  try {
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        const child = await env.adapter.createPair(options)
        if (options.label === 'child-1') {
          return {
            ...child,
            resources: { ...child.resources, network: env.source.resources.network },
          }
        }
        return child
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.match(result.quarantined[0].reason, /reuses the source network/)
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
  } finally {
    await env.close()
  }
})

test('a child with a reused point mapping is quarantined', async () => {
  const env = await startEnv()
  try {
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        const child = await env.adapter.createPair(options)
        if (options.label === 'child-1') {
          return {
            ...child,
            resources: {
              ...child.resources,
              points: { ...child.resources.points, app: env.checkpoint.mapping.db.point },
            },
          }
        }
        return child
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.match(result.quarantined[0].reason, /does not match/)
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
  } finally {
    await env.close()
  }
})

test('a createPair failure quarantines the child, keeps provider IDs and leaves the sibling verified', async () => {
  const env = await startEnv()
  try {
    let calls = 0
    const wrapped = {
      ...env.adapter,
      async createPair(options) {
        calls += 1
        if (options.label === 'child-1') {
          throw Object.assign(new Error('network quota exceeded'), { providerIds: ['net_extra'] })
        }
        return env.adapter.createPair(options)
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.equal(calls, 2)
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined.length, 1)
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.equal(result.quarantined[0].reason, 'network quota exceeded')
    assert.ok(result.quarantined[0].providerIds.includes('net_extra'))
    const event = env.store.events(RUN_ID).find(e => e.type === 'branch.quarantined')
    assert.deepEqual(event.data, {
      branchId: 'br-req-2-1',
      reason: 'network quota exceeded',
      providerIds: result.quarantined[0].providerIds,
    })
    assert.equal(event.op, 'req-2')
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
  } finally {
    await env.close()
  }
})

test('wrong network readback quarantines the child while the sibling stays verified', async () => {
  const env = await startEnv()
  try {
    let reads = 0
    const wrapped = {
      ...env.adapter,
      async readNet(machine, name) {
        reads += 1
        const net = await env.adapter.readNet(machine, name)
        if (reads === 1) return { ...net, network: 'net_wrong' }
        return net
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    // Child 1 stops at its first (wrong) NIC read; child 2 reads both roles.
    assert.equal(reads, 3)
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.match(result.quarantined[0].reason, /net is on net_wrong/)
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    assert.throws(
      () => env.store.recordDecision('br-req-2-1', { decision: 'commit' }),
      ValidationError,
    )
  } finally {
    await env.close()
  }
})

test('NIC egress enabled quarantines the child while the sibling stays verified', async () => {
  const env = await startEnv()
  try {
    let reads = 0
    const wrapped = {
      ...env.adapter,
      async readNet(machine, name) {
        reads += 1
        const net = await env.adapter.readNet(machine, name)
        if (reads === 1) return { ...net, egress: true }
        return net
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.match(result.quarantined[0].reason, /egress enabled/)
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
  } finally {
    await env.close()
  }
})

test('changed child nonce quarantines that child, keeps resources and leaves the sibling usable', async () => {
  const env = await startEnv()
  try {
    let childInspects = 0
    const wrapped = {
      ...env.adapter,
      async inspect(group, inside) {
        const proof = await env.adapter.inspect(group, inside)
        if (group.resources.points?.app) {
          childInspects += 1
          if (childInspects === 1) return { ...proof, nonce: 'b'.repeat(32) }
        }
        return proof
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.equal(childInspects, 2)
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined.length, 1)
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.equal(result.quarantined[0].reason, 'proof mismatch: nonce')
    assert.deepEqual(result.quarantined[0].mismatches, ['nonce'])
    assert.equal(result.operation.state, 'failed')

    const quarantinedBranch = env.store.branch('br-req-2-1')
    assert.equal(quarantinedBranch.state, 'quarantined')
    assert.equal(quarantinedBranch.mapping.checkpointId, 'run-1:1')
    assert.equal(quarantinedBranch.mapping.network, quarantinedBranch.networkId)
    assert.equal(quarantinedBranch.matchedProof.nonce, 'b'.repeat(32))
    assert.equal(quarantinedBranch.matchedProof.appPid, SAMPLE_PROOF.appPid)

    const quarantineEvent = env.store.events(RUN_ID).find(event => event.type === 'branch.quarantined')
    assert.equal(quarantineEvent.op, 'req-2')
    assert.equal(quarantineEvent.data.branchId, 'br-req-2-1')
    assert.deepEqual(quarantineEvent.data.mismatches, ['nonce'])
    for (const id of [
      quarantinedBranch.mapping.network,
      quarantinedBranch.mapping.vms.app,
      quarantinedBranch.mapping.vms.db,
      quarantinedBranch.mapping.disks.app,
      quarantinedBranch.mapping.disks.db,
    ]) {
      assert.ok(quarantineEvent.data.providerIds.includes(id), `missing ${id}`)
    }

    // Decisions are blocked on the quarantined branch and allowed on the sibling.
    assert.throws(
      () => env.store.recordDecision('br-req-2-1', { decision: 'commit' }),
      error => error instanceof ValidationError &&
        error.message === 'branch br-req-2-1 is quarantined and cannot record a decision',
    )
    const verifiedBranch = env.store.branch('br-req-2-2')
    assert.equal(verifiedBranch.state, 'verified')
    assert.deepEqual(verifiedBranch.matchedProof, env.checkpoint.sourceProof)
    assert.deepEqual(
      env.store.recordDecision('br-req-2-2', { decision: 'commit', finalObserver: 900 }).decisionIntent,
      { decision: 'commit' },
    )

    // Quarantined resources stay recorded and present in provider inventory.
    const inventory = await env.adapter.inventory()
    const machineIds = inventory.machines.map(machine => machine.id)
    const diskIds = inventory.disks.map(disk => disk.id)
    const networkIds = inventory.networks.map(network => network.id)
    assert.ok(networkIds.includes(quarantinedBranch.mapping.network))
    for (const role of ROLES) {
      assert.ok(machineIds.includes(quarantinedBranch.mapping.vms[role]))
      assert.ok(diskIds.includes(quarantinedBranch.mapping.disks[role]))
    }
    const childResources = env.store.resources().filter(resource => resource.logicalName.startsWith('child-1-'))
    assert.equal(childResources.length, 5)
    for (const resource of childResources) {
      assert.equal(resource.operationId, 'req-2')
      assert.equal(resource.lifecycle, 'created')
    }
    // Verified sibling resources are also present.
    const siblingResources = env.store.resources().filter(resource => resource.logicalName.startsWith('child-2-'))
    assert.equal(siblingResources.length, 5)
  } finally {
    await env.close()
  }
})

test('changed child appPid quarantines only that child', async () => {
  const env = await startEnv()
  try {
    let childInspects = 0
    const wrapped = {
      ...env.adapter,
      async inspect(group, inside) {
        const proof = await env.adapter.inspect(group, inside)
        if (group.resources.points?.app) {
          childInspects += 1
          if (childInspects === 1) return { ...proof, appPid: proof.appPid + 1 }
        }
        return proof
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.equal(result.quarantined[0].reason, 'proof mismatch: appPid')
    assert.deepEqual(result.quarantined[0].mismatches, ['appPid'])
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
  } finally {
    await env.close()
  }
})

test('inspect failure quarantines the child and keeps the sibling verified', async () => {
  const env = await startEnv()
  try {
    let childInspects = 0
    const wrapped = {
      ...env.adapter,
      async inspect(group, inside) {
        if (group.resources.points?.app) {
          childInspects += 1
          if (childInspects === 1) {
            throw Object.assign(new Error('guest inspect unavailable'), { providerIds: ['mch_extra'] })
          }
        }
        return env.adapter.inspect(group, inside)
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.deepEqual(result.verified.map(entry => entry.branchId), ['br-req-2-2'])
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.equal(result.quarantined[0].reason, 'guest inspect unavailable')
    assert.ok(result.quarantined[0].providerIds.includes('mch_extra'))
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    assert.equal(result.operation.state, 'failed')
  } finally {
    await env.close()
  }
})

test('siblings remain intact: child 1 fails proof, child 2 passes and can decide', async () => {
  const env = await startEnv()
  try {
    let childInspects = 0
    const wrapped = {
      ...env.adapter,
      async inspect(group, inside) {
        const proof = await env.adapter.inspect(group, inside)
        if (group.resources.points?.app) {
          childInspects += 1
          if (childInspects === 1) return { ...proof, nonce: 'c'.repeat(32) }
        }
        return proof
      },
    }
    const result = await env.restore({ adapter: wrapped, count: 2 })
    assert.equal(result.verified.length, 1)
    assert.equal(result.quarantined.length, 1)
    assert.equal(result.verified[0].branchId, 'br-req-2-2')
    assert.equal(result.quarantined[0].branchId, 'br-req-2-1')
    assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    assert.equal(env.store.branch('br-req-2-1').state, 'quarantined')
    assert.equal(result.operation.state, 'failed')

    // Child 2 remains usable: its mapping, resources and decision all work.
    const sibling = env.store.branch('br-req-2-2')
    assert.equal(sibling.mapping.network, sibling.networkId)
    assert.deepEqual(sibling.matchedProof, env.checkpoint.sourceProof)
    const decided = env.store.recordDecision('br-req-2-2', { decision: 'rollback', finalObserver: 1000 })
    assert.deepEqual(decided.decisionIntent, { decision: 'rollback' })
    assert.equal(decided.finalObserver, 1000)
    assert.throws(
      () => env.store.recordDecision('br-req-2-1', { decision: 'rollback' }),
      ValidationError,
    )
    // Both children's branches exist; the quarantined branch was never deleted.
    assert.deepEqual(
      env.store.branches(RUN_ID).map(branch => [branch.branchId, branch.state]),
      [['br-req-2-1', 'quarantined'], ['br-req-2-2', 'verified']],
    )
  } finally {
    await env.close()
  }
})

test('all-verified count=1 succeeds and operation state distinguishes quarantine', async () => {
  const env = await startEnv()
  try {
    const clean = await env.restore({ requestId: 'req-clean', count: 1 })
    assert.equal(clean.operation.state, 'succeeded')
    assert.equal(clean.operation.error, null)
    assert.equal(clean.verified.length, 1)
    assert.equal(clean.quarantined.length, 0)

    // A second fork with a fresh revision whose only child fails is failed, not succeeded.
    const revision = env.store.getRun(RUN_ID).revision
    let childInspects = 0
    const wrapped = {
      ...env.adapter,
      async inspect(group, inside) {
        const proof = await env.adapter.inspect(group, inside)
        if (group.resources.points?.app) {
          childInspects += 1
          if (childInspects === 1) return { ...proof, nonce: 'd'.repeat(32) }
        }
        return proof
      },
    }
    const dirty = await env.restore({
      adapter: wrapped,
      requestId: 'req-dirty',
      expectedRevision: revision,
      count: 1,
    })
    assert.equal(dirty.operation.state, 'failed')
    assert.equal(dirty.operation.error, 'quarantined branches: br-req-dirty-1')
    assert.equal(dirty.verified.length, 0)
    assert.equal(dirty.quarantined.length, 1)
    assert.equal(env.store.getOperation('req-clean').state, 'succeeded')
    assert.equal(env.store.getOperation('req-dirty').state, 'failed')
    assert.equal(env.store.branch('br-req-clean-1').state, 'verified')
    assert.equal(env.store.branch('br-req-dirty-1').state, 'quarantined')
  } finally {
    await env.close()
  }
})
