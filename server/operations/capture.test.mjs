import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter } from '../virtax/adapter.mjs'
import { openStore, ImmutableError, RevisionConflictError } from '../store/store.mjs'
import {
  captureCheckpoint,
  CaptureError,
  INJECTION_POINTS,
  sourceTopology,
} from './capture.mjs'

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

async function startEnv({ debit = DEBIT } = {}) {
  const roles = new Map()
  const guests = new Map()
  const balances = new Map()
  const counts = { arms: 0, seals: 0, inspections: 0, statuses: 0 }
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
  return {
    plane,
    c,
    adapter,
    store,
    source,
    guests,
    counts,
    capture: (overrides = {}) => captureCheckpoint({
      store,
      adapter,
      runId: RUN_ID,
      requestId: 'req-1',
      expectedRevision: 0,
      source,
      name: 'fission-test',
      failAt: null,
      ...overrides,
    }),
    close: async () => {
      store.close()
      await c.close()
      await plane.close()
    },
  }
}

test('sourceTopology selects network, vms, disks and ip', async () => {
  const env = await startEnv()
  try {
    assert.deepEqual(sourceTopology(env.source), {
      network: env.source.resources.network,
      vms: { app: env.source.resources.vms.app, db: env.source.resources.vms.db },
      disks: { app: env.source.resources.disks.app, db: env.source.resources.disks.db },
      ip: env.source.ip,
    })
  } finally {
    await env.close()
  }
})

test('happy path publishes one ready checkpoint with receipts, mapping and topology', async () => {
  const env = await startEnv()
  try {
    const result = await env.capture()
    assert.equal(result.duplicate, false)
    assert.equal(result.epoch, 1)
    assert.equal(result.operation.state, 'succeeded')

    const run = env.store.getRun(RUN_ID)
    assert.equal(run.phase, 'ready')
    assert.equal(run.nextEpoch, 2)
    assert.equal(run.revision, 1)

    const checkpoint = env.store.checkpoint(RUN_ID, 1)
    assert.deepEqual(result.checkpoint, checkpoint)
    assert.equal(checkpoint.status, 'ready')
    assert.equal(checkpoint.epoch, 1)
    assert.deepEqual(checkpoint.sourceProof, SAMPLE_PROOF)
    assert.deepEqual(checkpoint.receipts, {
      app: { role: 'app', epoch: 1, generation: 1, sent: 5, received: 5 },
      db: { role: 'db', epoch: 1, generation: 1, sent: 5, received: 5 },
    })
    assert.deepEqual(checkpoint.topology, sourceTopology(env.source))
    assert.equal(typeof checkpoint.publicationTime, 'string')
    assert.ok(!Number.isNaN(Date.parse(checkpoint.publicationTime)))

    const appPoint = result.points.app
    const dbPoint = result.points.db
    assert.notEqual(appPoint.id, dbPoint.id)
    assert.deepEqual(checkpoint.mapping, {
      app: {
        point: appPoint.id,
        sourceVm: env.source.resources.vms.app,
        disk: appPoint.disks.boot,
        of: appPoint.of,
      },
      db: {
        point: dbPoint.id,
        sourceVm: env.source.resources.vms.db,
        disk: dbPoint.disks.boot,
        of: dbPoint.of,
      },
    })
    assert.equal(checkpoint.mapping.app.of, env.source.resources.vms.app)
    assert.equal(checkpoint.mapping.db.of, env.source.resources.vms.db)

    const events = env.store.events(RUN_ID)
    assert.deepEqual(events.map(event => event.type), [
      'run.created',
      'command.accepted',
      'operation.running',
      'capture.started',
      'participant.armed',
      'participant.armed',
      'participant.sealed',
      'participant.sealed',
      'checkpoint.pending',
      'point.requested',
      'point.ready',
      'point.requested',
      'point.ready',
      'source.resumed',
      'checkpoint.ready',
      'operation.succeeded',
    ])
    assert.deepEqual(events.map(event => event.seq), events.map((_, index) => index + 1))
    const byType = type => events.filter(event => event.type === type)
    assert.deepEqual(byType('participant.armed').map(event => event.data), [
      { role: 'app', epoch: 1, generation: 1 },
      { role: 'db', epoch: 1, generation: 1 },
    ])
    assert.deepEqual(byType('participant.sealed').map(event => event.data), [
      { role: 'app', epoch: 1, generation: 1, tx: 5, rx: 5 },
      { role: 'db', epoch: 1, generation: 1, tx: 5, rx: 5 },
    ])
    assert.deepEqual(byType('point.requested').map(event => event.data.role), ['db', 'app'])
    assert.deepEqual(byType('point.ready').map(event => event.data.role), ['db', 'app'])
    assert.deepEqual(byType('source.resumed')[0].data, { epoch: 1, proof: SAMPLE_PROOF })
    assert.deepEqual(byType('checkpoint.ready')[0].data, {
      epoch: 1,
      mapping: checkpoint.mapping,
      receipts: checkpoint.receipts,
    })
    assert.equal(byType('checkpoint.ready')[0].op, 'req-1')

    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 2)
    assert.deepEqual(pointResources.map(resource => resource.logicalName), ['db-point', 'app-point'])
    assert.deepEqual(pointResources.map(resource => resource.lifecycle), ['created', 'created'])
    for (const resource of pointResources) {
      const role = resource.logicalName === 'db-point' ? 'db' : 'app'
      assert.equal(resource.operationId, 'req-1')
      assert.deepEqual(resource.dependencies, [env.source.resources.vms[role]])
      assert.deepEqual(resource.ownerEvidence, { epoch: 1, of: env.source.resources.vms[role] })
    }

    const snapshot = env.store.snapshot(RUN_ID)
    assert.deepEqual(snapshot.events, events)
    assert.equal(snapshot.checkpoints.length, 1)
    assert.deepEqual(snapshot.checkpoints[0], checkpoint)
    assert.deepEqual(snapshot.run, run)
    assert.equal((await env.c.point.list()).length, 2)
  } finally {
    await env.close()
  }
})

test('duplicate requestId returns the original operation without repeating the capture', async () => {
  const env = await startEnv()
  try {
    const first = await env.capture()
    const snapshotBefore = env.store.snapshot(RUN_ID)
    const armsBefore = env.counts.arms
    const sealsBefore = env.counts.seals

    const duplicate = await env.capture()
    assert.equal(duplicate.duplicate, true)
    assert.deepEqual(duplicate.operation, first.operation)
    assert.equal(duplicate.run.revision, 1)
    assert.equal(env.counts.arms, armsBefore)
    assert.equal(env.counts.seals, sealsBefore)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.store.getRun(RUN_ID).nextEpoch, 2)
    assert.equal(env.store.checkpoints(RUN_ID).length, 1)
    assert.equal((await env.c.point.list()).length, 2)
  } finally {
    await env.close()
  }
})

test('stale expectedRevision is rejected before epoch allocation or any arm', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    await assert.rejects(env.capture({ expectedRevision: 1 }), error => {
      assert.ok(error instanceof RevisionConflictError)
      assert.equal(error.code, 'revision-conflict')
      return true
    })
    assert.equal(env.counts.arms, 0)
    assert.equal(env.counts.seals, 0)
    assert.equal(env.store.getRun(RUN_ID).nextEpoch, 1)
    assert.equal(env.store.getRun(RUN_ID).revision, 0)
    assert.equal(env.store.checkpoints(RUN_ID).length, 0)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    for (const guest of env.guests.values()) {
      assert.equal(guest.phase, 'open')
      assert.equal(guest.epoch, 0)
    }
  } finally {
    await env.close()
  }
})

test('invalid arguments and unknown failAt are rejected before any state change', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    for (const overrides of [
      { failAt: 'sometime' },
      { name: '' },
      { name: '   ' },
      { requestId: '' },
      { runId: '' },
      { expectedRevision: -1 },
      { expectedRevision: 1.5 },
      { source: null },
      { source: { ...env.source, resources: null } },
    ]) {
      await assert.rejects(env.capture(overrides), Error, JSON.stringify(overrides))
    }
    assert.equal(env.counts.arms, 0)
    assert.equal(env.counts.seals, 0)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
  } finally {
    await env.close()
  }
})

for (const point of INJECTION_POINTS) {
  test(`injected failure at ${point} aborts cleanly and consumes the epoch`, async () => {
    const env = await startEnv()
    try {
      let caught
      try {
        await env.capture({ failAt: point })
      } catch (error) {
        caught = error
      }
      assert.ok(caught instanceof CaptureError, `expected CaptureError, got ${String(caught)}`)
      assert.equal(caught.status, 'aborted')
      assert.equal(caught.resumed, true)
      assert.equal(caught.epoch, 1)
      assert.equal(caught.name, 'CaptureError')
      assert.match(caught.message, /^capture aborted: injected failure: /)
      assert.equal(caught.cause?.message, `injected failure: ${point}`)

      const checkpoint = env.store.checkpoint(RUN_ID, 1)
      assert.equal(checkpoint.status, 'aborted')
      assert.notEqual(checkpoint.status, 'ready')
      assert.equal(checkpoint.publicationTime, null)

      const run = env.store.getRun(RUN_ID)
      assert.equal(run.phase, 'source')
      assert.equal(run.nextEpoch, 2)
      assert.equal(run.revision, 1)
      assert.equal(env.store.getOperation('req-1').state, 'failed')

      // Source proof is unchanged and verified through the adapter.
      const proof = await env.adapter.inspect(env.source, 1000 - DEBIT)
      assert.deepEqual(proof, SAMPLE_PROOF)

      // Every point created during the attempt is gone from provider and marked removed.
      assert.equal((await env.c.point.list()).length, 0)
      const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
      for (const resource of pointResources) {
        assert.equal(resource.lifecycle, 'removed')
      }
      assert.deepEqual(
        [...caught.removedPoints].sort(),
        pointResources.map(resource => resource.providerId).sort(),
      )

      const types = env.store.events(RUN_ID).map(event => event.type)
      for (const expected of ['capture.failed', 'source.resumed', 'capture.aborted']) {
        assert.ok(types.includes(expected), `${point}: missing event ${expected}`)
      }
      assert.ok(!types.includes('checkpoint.ready'), `${point}: published a ready checkpoint`)

      // The aborted epoch stays permanently ineligible.
      assert.throws(
        () => env.store.publishCheckpoint({
          runId: RUN_ID,
          epoch: 1,
          sourceProof: SAMPLE_PROOF,
          receipts: { app: { role: 'app' }, db: { role: 'db' } },
          mapping: { app: {}, db: {} },
          topology: sourceTopology(env.source),
          requestId: 'req-republish',
        }),
        error => error instanceof ImmutableError,
      )

      // A fresh request succeeds at the next epoch while epoch 1 remains aborted.
      const second = await env.capture({ requestId: 'req-2', expectedRevision: 1 })
      assert.equal(second.duplicate, false)
      assert.equal(second.epoch, 2)
      assert.equal(second.checkpoint.status, 'ready')
      assert.equal(second.checkpoint.epoch, 2)
      assert.equal(env.store.getRun(RUN_ID).nextEpoch, 3)
      assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'aborted')
      assert.equal(env.store.checkpoint(RUN_ID, 2).status, 'ready')
      assert.equal(env.store.getOperation('req-1').state, 'failed')
      assert.equal(env.store.getOperation('req-2').state, 'succeeded')
    } finally {
      await env.close()
    }
  })
}

test('blocked when inspect fails during recovery: point is preserved and provider IDs are reported', async () => {
  const env = await startEnv()
  try {
    let inspections = 0
    const wrapped = {
      ...env.adapter,
      async inspect(...args) {
        inspections += 1
        if (inspections === 2) throw new Error('inspect unavailable during recovery')
        return env.adapter.inspect(...args)
      },
    }
    let caught
    try {
      await env.capture({ adapter: wrapped, failAt: 'after-point-db' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'blocked')
    assert.equal(caught.resumed, false)
    assert.equal(caught.epoch, 1)
    assert.match(caught.message, /^capture blocked: injected failure: after-point-db/)

    const checkpoint = env.store.checkpoint(RUN_ID, 1)
    assert.equal(checkpoint.status, 'blocked')
    assert.equal(checkpoint.publicationTime, null)
    assert.equal(env.store.getRun(RUN_ID).phase, 'blocked')
    assert.equal(env.store.getRun(RUN_ID).nextEpoch, 2)
    assert.equal(env.store.getOperation('req-1').state, 'blocked')

    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 1)
    assert.equal(pointResources[0].lifecycle, 'created')
    assert.ok(caught.providerIds.includes(pointResources[0].providerId))
    assert.deepEqual(caught.removedPoints, [])
    assert.equal((await env.c.point.list()).length, 1)
    const types = env.store.events(RUN_ID).map(event => event.type)
    assert.ok(types.includes('capture.blocked'))
    assert.ok(types.includes('capture.failed'))
    assert.ok(!types.includes('source.resumed'))
    assert.ok(!types.includes('capture.aborted'))
    assert.ok(!types.includes('checkpoint.ready'))
  } finally {
    await env.close()
  }
})

test('blocked when a guest reports a failed barrier state during recovery', async () => {
  const env = await startEnv()
  try {
    let statuses = 0
    const wrapped = {
      ...env.adapter,
      async rpc(vm, ...args) {
        const result = await env.adapter.rpc(vm, ...args)
        if (args[0] === 'status') {
          statuses += 1
          if (statuses > 2 && vm.id === env.source.resources.vms.db) {
            return { ...result, phase: 'failed' }
          }
        }
        return result
      },
    }
    let caught
    try {
      await env.capture({ adapter: wrapped, failAt: 'after-point-db' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'blocked')
    assert.equal(caught.resumed, false)
    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'blocked')
    assert.equal(env.store.getRun(RUN_ID).phase, 'blocked')
    assert.equal(env.store.getOperation('req-1').state, 'blocked')
    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 1)
    assert.equal(pointResources[0].lifecycle, 'created')
    assert.ok(caught.providerIds.includes(pointResources[0].providerId))
    assert.equal((await env.c.point.list()).length, 1)
    assert.ok(!env.store.events(RUN_ID).some(event => event.type === 'source.resumed'))
  } finally {
    await env.close()
  }
})

test('blocked when the resumed source proof differs from the pre-cut proof', async () => {
  const env = await startEnv()
  try {
    let inspections = 0
    const wrapped = {
      ...env.adapter,
      async inspect(...args) {
        inspections += 1
        const proof = await env.adapter.inspect(...args)
        if (inspections === 2) return { ...proof, nonce: 'b'.repeat(32) }
        return proof
      },
    }
    let caught
    try {
      await env.capture({ adapter: wrapped, failAt: 'after-point-db' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'blocked')
    assert.equal(caught.resumed, false)
    assert.match(caught.message, /proof mismatch/)
    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'blocked')
    assert.equal(env.store.getRun(RUN_ID).phase, 'blocked')
    assert.equal(env.store.getOperation('req-1').state, 'blocked')
    assert.equal((await env.c.point.list()).length, 1)
    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 1)
    assert.equal(pointResources[0].lifecycle, 'created')
    assert.ok(caught.providerIds.includes(pointResources[0].providerId))
    assert.deepEqual(caught.removedPoints, [])
  } finally {
    await env.close()
  }
})

test('a point removal failure after verified resume still aborts and reports the unremoved point', async () => {
  const env = await startEnv()
  try {
    let removals = 0
    const wrapped = {
      ...env.adapter,
      async removePoint(point) {
        removals += 1
        if (removals === 1) throw new Error('point removal unavailable')
        return env.adapter.removePoint(point)
      },
    }
    let caught
    try {
      await env.capture({ adapter: wrapped, failAt: 'after-ready-app' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'aborted')
    assert.equal(caught.resumed, true)
    assert.equal(caught.epoch, 1)
    assert.match(caught.message, /point removal failed/)

    // Removal runs in reverse capture order: app first (fails), then db (succeeds).
    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 2)
    const byName = Object.fromEntries(pointResources.map(resource => [resource.logicalName, resource]))
    assert.equal(byName['app-point'].lifecycle, 'created')
    assert.equal(byName['db-point'].lifecycle, 'removed')
    assert.deepEqual(caught.removedPoints, [byName['db-point'].providerId])
    assert.ok(caught.providerIds.includes(byName['app-point'].providerId))
    const remaining = await env.c.point.list()
    assert.deepEqual(remaining.map(point => point.id), [byName['app-point'].providerId])

    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'aborted')
    assert.equal(env.store.getRun(RUN_ID).phase, 'source')
    assert.equal(env.store.getOperation('req-1').state, 'failed')
  } finally {
    await env.close()
  }
})

test('one sealed and one armed guest is recovered by sealing the armed peer', async () => {
  const env = await startEnv()
  try {
    let caught
    try {
      await env.capture({ failAt: 'after-seal-app' })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'aborted')
    assert.equal(caught.resumed, true)
    // app sealed first, then the db peer was sealed by recovery, then the pair relinked.
    assert.equal(env.counts.seals, 2)
    const types = env.store.events(RUN_ID).map(event => event.type)
    assert.ok(types.includes('source.resumed'))
    assert.equal(env.store.checkpoint(RUN_ID, 1).status, 'aborted')
    assert.equal(env.store.getRun(RUN_ID).phase, 'source')
    for (const guest of env.guests.values()) {
      assert.equal(guest.phase, 'open')
      assert.equal(guest.epoch, 0)
    }
  } finally {
    await env.close()
  }
})

test('timing hooks record one pause sample on a verified resume', async () => {
  const env = await startEnv()
  try {
    let clock = 0
    const nowMs = () => {
      clock += 5
      return clock
    }
    const samples = []
    const result = await env.capture({
      nowMs,
      onTiming: (kind, ms, meta) => samples.push({ kind, ms, meta }),
    })
    assert.equal(result.checkpoint.status, 'ready')
    assert.deepEqual(samples, [{ kind: 'pause', ms: 5, meta: { epoch: 1 } }])
  } finally {
    await env.close()
  }
})

test('timing hooks record pause after a verified abort recovery and skip blocked captures', async () => {
  const env = await startEnv()
  try {
    let clock = 0
    const nowMs = () => {
      clock += 7
      return clock
    }
    const abortedSamples = []
    let caught
    try {
      await env.capture({
        failAt: 'after-point-db',
        nowMs,
        onTiming: (kind, ms, meta) => abortedSamples.push({ kind, ms, meta }),
      })
    } catch (error) {
      caught = error
    }
    assert.ok(caught instanceof CaptureError)
    assert.equal(caught.status, 'aborted')
    assert.equal(caught.resumed, true)
    assert.deepEqual(abortedSamples, [{ kind: 'pause', ms: 7, meta: { epoch: 1 } }])

    // A blocked capture (recovery cannot verify resume) records no pause.
    let inspections = 0
    const blocked = {
      ...env.adapter,
      async inspect(...args) {
        inspections += 1
        if (inspections === 2) throw new Error('inspect unavailable during recovery')
        return env.adapter.inspect(...args)
      },
    }
    const blockedSamples = []
    let blockedError
    try {
      await env.capture({
        adapter: blocked,
        requestId: 'req-blocked',
        expectedRevision: 1,
        failAt: 'after-point-db',
        nowMs,
        onTiming: (kind, ms, meta) => blockedSamples.push({ kind, ms, meta }),
      })
    } catch (error) {
      blockedError = error
    }
    assert.ok(blockedError instanceof CaptureError)
    assert.equal(blockedError.status, 'blocked')
    assert.deepEqual(blockedSamples, [])
  } finally {
    await env.close()
  }
})

test('capture rejects non-function timing hooks before changing state', async () => {
  const env = await startEnv()
  try {
    const snapshotBefore = env.store.snapshot(RUN_ID)
    await assert.rejects(env.capture({ onTiming: 'later' }), /onTiming must be a function/)
    await assert.rejects(env.capture({ nowMs: 5 }), /nowMs must be a function/)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
  } finally {
    await env.close()
  }
})

test('CaptureError merges and deduplicates provider IDs from causes', () => {
  const cause = new CaptureError('inner', {
    status: 'blocked',
    providerIds: ['pnt_1', 'pnt_1', '', 42],
    resumed: false,
  })
  assert.deepEqual(cause.providerIds, ['pnt_1'])
  const outer = new CaptureError('outer', {
    status: 'blocked',
    epoch: 2,
    providerIds: ['pnt_1', 'pnt_2'],
    removedPoints: ['pnt_1'],
    resumed: false,
    cause,
  })
  assert.deepEqual(outer.providerIds, ['pnt_1', 'pnt_2'])
  assert.deepEqual(outer.removedPoints, ['pnt_1'])
  assert.equal(outer.epoch, 2)
  assert.equal(outer.cause, cause)
  assert.throws(() => new CaptureError('bad', { status: 'weird' }), /status/)
})
