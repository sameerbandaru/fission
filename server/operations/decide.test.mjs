import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter } from '../virtax/adapter.mjs'
import { openStore, RevisionConflictError } from '../store/store.mjs'
import { captureCheckpoint } from './capture.mjs'
import { restoreBranches } from './restore.mjs'
import { decideBranch, verifyOutcomes, DecisionError } from './decide.mjs'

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
  balance: 900,
}

function makeClock(start = '2026-12-26T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

async function startEnv({ debit = DEBIT } = {}) {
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
  const adapter = createAdapter(c, {
    now: () => time,
    sleep: async ms => {
      time += ms
    },
    log: () => {},
  })
  const store = openStore(':memory:', { now: makeClock() })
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
  await captureCheckpoint({
    store,
    adapter,
    runId: RUN_ID,
    requestId: 'req-1',
    expectedRevision: 0,
    source,
    name: 'fission-test',
    failAt: null,
  })
  await restoreBranches({
    store,
    adapter,
    runId: RUN_ID,
    requestId: 'req-2',
    expectedRevision: 1,
    checkpointId: `${RUN_ID}:1`,
    count: 2,
  })
  const decide = (overrides = {}) => decideBranch({
    store,
    adapter,
    runId: RUN_ID,
    requestId: 'dec-req-1',
    expectedRevision: store.getRun(RUN_ID).revision,
    branchId: 'br-req-2-1',
    decision: 'commit',
    failAt: null,
    ...overrides,
  })
  return {
    plane,
    c,
    adapter,
    store,
    source,
    guests,
    counts,
    tickets,
    debit,
    decide,
    decideCount: () => counts.decisions.commit + counts.decisions.rollback + counts.decisions.extra,
    close: async () => {
      store.close()
      await c.close()
      await plane.close()
    },
  }
}

function droppedReplyAdapter(env) {
  return {
    ...env.adapter,
    async decide(group, action) {
      await env.adapter.decide(group, action)
      throw new Error('reply lost')
    },
  }
}

// ---------------------------------------------------------------------------
// DecisionError
// ---------------------------------------------------------------------------

test('DecisionError requires unknown or blocked status and merges provider IDs', () => {
  assert.throws(() => new DecisionError('bad', { status: 'failed' }), Error)
  assert.throws(() => new DecisionError('bad', {}), Error)
  const cause = Object.assign(new Error('inner'), { providerIds: ['p1', 'p2', ''] })
  const error = new DecisionError('outer', {
    status: 'unknown',
    providerIds: ['p1', 'p3', 'p3', '', 42],
    receipt: { acknowledged: true },
    finalObserver: 900,
    recovered: true,
    mismatches: ['source'],
    cause,
  })
  assert.equal(error.name, 'DecisionError')
  assert.equal(error.status, 'unknown')
  assert.deepEqual(error.providerIds, ['p1', 'p3', 'p2'])
  assert.deepEqual(error.receipt, { acknowledged: true })
  assert.equal(error.finalObserver, 900)
  assert.equal(error.recovered, true)
  assert.deepEqual(error.mismatches, ['source'])
  assert.equal(error.cause, cause)
  const blocked = new DecisionError('blocked', { status: 'blocked' })
  assert.equal(blocked.recovered, false)
  assert.deepEqual(blocked.providerIds, [])
  assert.deepEqual(blocked.mismatches, [])
})

// ---------------------------------------------------------------------------
// Happy paths
// ---------------------------------------------------------------------------

for (const [decision, expectedObserver] of [['commit', 900], ['rollback', 1000], ['extra', 700]]) {
  test(`happy path: ${decision} decides a verified branch and verifies source and sibling`, async () => {
    const env = await startEnv()
    try {
      const result = await env.decide({ decision })
      assert.equal(result.duplicate, false)
      assert.equal(result.branchId, 'br-req-2-1')
      assert.equal(result.decision, decision)
      assert.equal(result.expectedObserver, expectedObserver)
      assert.equal(result.finalObserver, expectedObserver)
      assert.deepEqual(result.receipt, { acknowledged: true })
      assert.equal(result.recovered, false)
      assert.equal(result.operation.state, 'succeeded')
      assert.equal(result.operation.error, null)
      assert.equal(result.branch.state, 'decided')
      assert.deepEqual(result.branch.decisionIntent, {
        requestId: 'dec-req-1',
        expectedObserver,
        decision,
      })
      assert.deepEqual(result.branch.decisionReceipt, { acknowledged: true })
      assert.equal(result.branch.finalObserver, expectedObserver)
      assert.equal(env.counts.decisions[decision], 1)
      assert.equal(env.decideCount(), 1)

      const events = env.store.events(RUN_ID)
      const decisionEvents = events.filter(event =>
        event.type === 'branch.decision.intent' ||
        event.type === 'branch.decided' ||
        event.type === 'branch.decision.unknown')
      assert.deepEqual(
        decisionEvents.map(event => event.type),
        ['branch.decision.intent', 'branch.decided'],
      )
      for (const event of decisionEvents) assert.equal(event.op, null)
      assert.deepEqual(decisionEvents[0].data, {
        branchId: 'br-req-2-1',
        decision,
        intent: { requestId: 'dec-req-1', expectedObserver },
      })
      assert.deepEqual(decisionEvents[1].data, {
        branchId: 'br-req-2-1',
        decision,
        receipt: { acknowledged: true },
        finalObserver: expectedObserver,
      })

      assert.equal(result.readings.source, 1000)
      assert.deepEqual(result.readings.siblings, [
        { branchId: 'br-req-2-2', expected: 1000, observed: 1000 },
      ])
      assert.equal(await env.adapter.rpc(env.source.resources.vms.db, 'balance'), 1000)
      assert.equal(env.store.branch('br-req-2-2').state, 'verified')
    } finally {
      await env.close()
    }
  })
}

test('decision intent is persisted before the guest is contacted', async () => {
  const env = await startEnv()
  try {
    let atDispatch = null
    const wrapped = {
      ...env.adapter,
      async decide(group, action) {
        atDispatch = env.store.branch('br-req-2-1')
        return env.adapter.decide(group, action)
      },
    }
    const result = await env.decide({ adapter: wrapped, decision: 'commit' })
    assert.ok(atDispatch)
    assert.equal(atDispatch.state, 'deciding')
    assert.deepEqual(atDispatch.decisionIntent, {
      requestId: 'dec-req-1',
      expectedObserver: 900,
      decision: 'commit',
    })
    assert.equal(atDispatch.decisionReceipt, null)
    assert.equal(result.branch.state, 'decided')
  } finally {
    await env.close()
  }
})

test('debit 125 variant: extra settles at 675', async () => {
  const env = await startEnv({ debit: 125 })
  try {
    const result = await env.decide({ decision: 'extra' })
    assert.equal(result.expectedObserver, 675)
    assert.equal(result.finalObserver, 675)
    assert.deepEqual(result.receipt, { acknowledged: true })
    assert.equal(result.branch.state, 'decided')
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.readings.source, 1000)
    assert.deepEqual(result.readings.siblings, [
      { branchId: 'br-req-2-2', expected: 1000, observed: 1000 },
    ])
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Lost replies and injected faults
// ---------------------------------------------------------------------------

test('dropped reply after extra reconciles from the observer without a second dispatch', async () => {
  const env = await startEnv()
  try {
    const result = await env.decide({ adapter: droppedReplyAdapter(env), decision: 'extra' })
    assert.equal(env.counts.decisions.extra, 1)
    assert.equal(env.decideCount(), 1)
    assert.equal(result.recovered, true)
    assert.deepEqual(result.receipt, { recovered: true, observer: 700 })
    assert.equal(result.finalObserver, 700)
    assert.equal(result.branch.state, 'decided')
    assert.deepEqual(result.branch.decisionReceipt, { recovered: true, observer: 700 })
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.readings.source, 1000)
    assert.deepEqual(result.readings.siblings, [
      { branchId: 'br-req-2-2', expected: 1000, observed: 1000 },
    ])
  } finally {
    await env.close()
  }
})

test('dropped reply after commit reconciles from the observer without a second dispatch', async () => {
  const env = await startEnv()
  try {
    const result = await env.decide({ adapter: droppedReplyAdapter(env), decision: 'commit' })
    assert.equal(env.counts.decisions.commit, 1)
    assert.equal(env.decideCount(), 1)
    assert.equal(result.recovered, true)
    assert.deepEqual(result.receipt, { recovered: true, observer: 900 })
    assert.equal(result.finalObserver, 900)
    assert.equal(result.branch.state, 'decided')
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.readings.source, 1000)
    assert.equal(await env.adapter.rpc(env.source.resources.vms.db, 'balance'), 1000)
  } finally {
    await env.close()
  }
})

test('dropped reply after rollback stays unknown and blocks a follow-up decision', async () => {
  const env = await startEnv()
  try {
    await assert.rejects(
      env.decide({ adapter: droppedReplyAdapter(env), decision: 'rollback' }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'unknown')
        assert.equal(error.recovered, false)
        assert.equal(error.finalObserver, 1000)
        assert.match(error.message, /decision rollback on br-req-2-1 is unknown: reply lost/)
        return true
      },
    )
    assert.equal(env.counts.decisions.rollback, 1)
    assert.equal(env.decideCount(), 1)

    const branch = env.store.branch('br-req-2-1')
    assert.equal(branch.state, 'unknown')
    assert.deepEqual(branch.decisionIntent, {
      requestId: 'dec-req-1',
      expectedObserver: 1000,
      decision: 'rollback',
    })
    assert.equal(branch.decisionReceipt, null)
    assert.equal(branch.finalObserver, 1000)
    const operation = env.store.getOperation('dec-req-1')
    assert.equal(operation.state, 'unknown')
    assert.match(operation.error, /is unknown/)
    const unknownEvent = env.store.events(RUN_ID).find(event => event.type === 'branch.decision.unknown')
    assert.ok(unknownEvent)
    assert.deepEqual(unknownEvent.data, {
      branchId: 'br-req-2-1',
      decision: 'rollback',
      reason: 'reply lost',
      receipt: null,
      finalObserver: 1000,
    })

    // A follow-up decision with a fresh request ID and current revision is rejected
    // because the branch is no longer verified; no guest dispatch happens.
    await assert.rejects(
      env.decide({
        requestId: 'dec-req-2',
        expectedRevision: env.store.getRun(RUN_ID).revision,
        decision: 'rollback',
      }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'blocked')
        assert.match(error.message, /branch br-req-2-1 is unknown and cannot decide/)
        return true
      },
    )
    assert.equal(env.store.getOperation('dec-req-2').state, 'failed')
    assert.equal(env.counts.decisions.rollback, 1)
    assert.equal(env.decideCount(), 1)
    assert.equal(env.store.branch('br-req-2-1').state, 'unknown')
  } finally {
    await env.close()
  }
})

test('before-dispatch injection persists intent, dispatches nothing and leaves the branch unknown', async () => {
  const env = await startEnv()
  try {
    await assert.rejects(
      env.decide({ decision: 'commit', failAt: 'before-dispatch' }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'unknown')
        assert.match(error.message, /injected failure: before-dispatch/)
        return true
      },
    )
    assert.equal(env.decideCount(), 0)
    assert.equal(env.counts.decisions.commit, 0)

    const branch = env.store.branch('br-req-2-1')
    assert.equal(branch.state, 'unknown')
    assert.deepEqual(branch.decisionIntent, {
      requestId: 'dec-req-1',
      expectedObserver: 900,
      decision: 'commit',
    })
    assert.equal(branch.decisionReceipt, null)
    assert.equal(branch.finalObserver, 1000)
    assert.equal(env.store.getOperation('dec-req-1').state, 'unknown')
    assert.ok(env.store.events(RUN_ID).some(event => event.type === 'branch.decision.intent'))
    assert.ok(env.store.events(RUN_ID).some(event => event.type === 'branch.decision.unknown'))

    await assert.rejects(
      env.decide({
        requestId: 'dec-req-2',
        expectedRevision: env.store.getRun(RUN_ID).revision,
        decision: 'commit',
      }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'blocked')
        return true
      },
    )
    assert.equal(env.decideCount(), 0)
  } finally {
    await env.close()
  }
})

test('after-dispatch injection reconciles as recovered from the observer without a second dispatch', async () => {
  const env = await startEnv()
  try {
    const result = await env.decide({ decision: 'commit', failAt: 'after-dispatch' })
    assert.equal(env.counts.decisions.commit, 1)
    assert.equal(env.decideCount(), 1)
    assert.equal(result.recovered, true)
    assert.deepEqual(result.receipt, { recovered: true, observer: 900 })
    assert.equal(result.finalObserver, 900)
    assert.equal(result.branch.state, 'decided')
    assert.deepEqual(result.branch.decisionReceipt, { recovered: true, observer: 900 })
    assert.equal(result.operation.state, 'succeeded')
    assert.equal(result.readings.source, 1000)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Competing requests and revision conflicts
// ---------------------------------------------------------------------------

test('competing requests are rejected without dispatch and stale revisions fail early', async () => {
  const env = await startEnv()
  try {
    const first = await env.decide({ decision: 'commit' })
    assert.equal(first.operation.state, 'succeeded')
    assert.equal(env.decideCount(), 1)

    // Competing request on an already decided branch.
    await assert.rejects(
      env.decide({
        requestId: 'dec-req-2',
        expectedRevision: env.store.getRun(RUN_ID).revision,
        decision: 'rollback',
      }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'blocked')
        assert.match(error.message, /branch br-req-2-1 is decided and cannot decide/)
        return true
      },
    )
    assert.equal(env.store.getOperation('dec-req-2').state, 'failed')
    assert.equal(env.decideCount(), 1)
    assert.equal(env.store.branch('br-req-2-1').decisionIntent.decision, 'commit')

    // Competing request while a branch is deciding.
    env.store.beginDecision('br-req-2-2', {
      decision: 'rollback',
      intent: { requestId: 'manual-intent' },
    })
    await assert.rejects(
      env.decide({
        requestId: 'dec-req-3',
        expectedRevision: env.store.getRun(RUN_ID).revision,
        branchId: 'br-req-2-2',
        decision: 'rollback',
      }),
      error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'blocked')
        assert.match(error.message, /branch br-req-2-2 is deciding and cannot decide/)
        return true
      },
    )
    assert.equal(env.store.getOperation('dec-req-3').state, 'failed')
    assert.equal(env.counts.decisions.rollback, 0)
    assert.equal(env.decideCount(), 1)

    // Stale expectedRevision rejects before any intent or dispatch.
    const snapshotBefore = env.store.snapshot(RUN_ID)
    await assert.rejects(
      env.decide({
        requestId: 'dec-req-4',
        expectedRevision: 1,
        branchId: 'br-req-2-2',
        decision: 'commit',
      }),
      error => {
        assert.ok(error instanceof RevisionConflictError)
        return true
      },
    )
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.decideCount(), 1)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Unknown receipt and outcome verification failure
// ---------------------------------------------------------------------------

for (const variant of ['throws', 'mismatch']) {
  test(`unknown receipt remains blocked when the final observer ${variant}`, async () => {
    const env = await startEnv()
    try {
      const dbVm = env.store.branch('br-req-2-1').mapping.vms.db
      const wrapped = {
        ...env.adapter,
        async rpc(vm, ...args) {
          if (vm === dbVm && args[0] === 'balance') {
            if (variant === 'throws') throw new Error('observer unavailable')
            return 1000
          }
          return env.adapter.rpc(vm, ...args)
        },
      }
      await assert.rejects(env.decide({ adapter: wrapped, decision: 'commit' }), error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'unknown')
        return true
      })
      const branch = env.store.branch('br-req-2-1')
      assert.equal(branch.state, 'unknown')
      assert.deepEqual(branch.decisionIntent, {
        requestId: 'dec-req-1',
        expectedObserver: 900,
        decision: 'commit',
      })
      assert.equal(env.store.getOperation('dec-req-1').state, 'unknown')
      assert.equal(env.counts.decisions.commit, 1)
      assert.equal(env.decideCount(), 1)

      // A subsequent decision cannot dispatch on the unknown branch.
      await assert.rejects(
        env.decide({
          requestId: 'dec-req-2',
          expectedRevision: env.store.getRun(RUN_ID).revision,
          decision: 'commit',
        }),
        error => {
          assert.ok(error instanceof DecisionError)
          assert.equal(error.status, 'blocked')
          assert.match(error.message, /branch br-req-2-1 is unknown and cannot decide/)
          return true
        },
      )
      assert.equal(env.counts.decisions.commit, 1)
      assert.equal(env.decideCount(), 1)
      assert.equal(env.store.branch('br-req-2-1').state, 'unknown')
    } finally {
      await env.close()
    }
  })
}

for (const variant of ['source', 'sibling']) {
  test(`outcome verification failure (${variant}) blocks the operation while the branch stays decided`, async () => {
    const env = await startEnv()
    try {
      const sourceDb = env.store.getRun(RUN_ID).source.db
      const siblingDb = env.store.branch('br-req-2-2').mapping.vms.db
      const wrapped = {
        ...env.adapter,
        async rpc(vm, ...args) {
          if (args[0] === 'balance') {
            if (variant === 'source' && vm === sourceDb) return 900
            if (variant === 'sibling' && vm === siblingDb) return 500
          }
          return env.adapter.rpc(vm, ...args)
        },
      }
      await assert.rejects(env.decide({ adapter: wrapped, decision: 'commit' }), error => {
        assert.ok(error instanceof DecisionError)
        assert.equal(error.status, 'blocked')
        assert.deepEqual(error.receipt, { acknowledged: true })
        assert.equal(error.finalObserver, 900)
        assert.equal(error.recovered, false)
        assert.ok(error.mismatches.length > 0)
        assert.ok(
          error.mismatches.some(message => message.includes(variant)),
          `expected a ${variant} mismatch, got ${JSON.stringify(error.mismatches)}`,
        )
        assert.match(error.message, /confirmed but outcome verification failed/)
        return true
      })

      const branch = env.store.branch('br-req-2-1')
      assert.equal(branch.state, 'decided')
      assert.deepEqual(branch.decisionReceipt, { acknowledged: true })
      assert.equal(branch.finalObserver, 900)
      const operation = env.store.getOperation('dec-req-1')
      assert.equal(operation.state, 'blocked')
      assert.match(operation.error, /outcome verification failed/)
      assert.equal(env.decideCount(), 1)
    } finally {
      await env.close()
    }
  })
}

test('verifyOutcomes reports source and sibling mismatches without throwing', async () => {
  const env = await startEnv()
  try {
    const sourceDb = env.store.getRun(RUN_ID).source.db
    const wrapped = {
      ...env.adapter,
      async rpc(vm, ...args) {
        if (vm === sourceDb) throw new Error('source observer down')
        if (args[0] === 'balance') return 123
        return env.adapter.rpc(vm, ...args)
      },
    }
    const result = await verifyOutcomes({
      store: env.store,
      adapter: wrapped,
      runId: RUN_ID,
      inside: 900,
      decidedBranchId: 'br-req-2-1',
    })
    assert.equal(result.ok, false)
    assert.equal(result.readings.source, null)
    assert.deepEqual(result.readings.siblings, [
      { branchId: 'br-req-2-2', expected: 1000, observed: 123 },
    ])
    assert.ok(result.mismatches.some(message => /source observer read failed/.test(message)))
    assert.ok(result.mismatches.some(message => /sibling br-req-2-2 observer is 123, expected 1000/.test(message)))
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Duplicate requestId
// ---------------------------------------------------------------------------

test('duplicate requestId returns the original operation without a second dispatch', async () => {
  const env = await startEnv()
  try {
    const first = await env.decide({ decision: 'commit', expectedRevision: 2 })
    assert.equal(first.operation.state, 'succeeded')
    const snapshotBefore = env.store.snapshot(RUN_ID)

    const duplicate = await env.decide({ decision: 'commit', expectedRevision: 2 })
    assert.equal(duplicate.duplicate, true)
    assert.deepEqual(duplicate.operation, first.operation)
    assert.equal(duplicate.run.revision, env.store.getRun(RUN_ID).revision)
    assert.deepEqual(env.store.snapshot(RUN_ID), snapshotBefore)
    assert.equal(env.counts.decisions.commit, 1)
    assert.equal(env.decideCount(), 1)
  } finally {
    await env.close()
  }
})
