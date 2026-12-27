import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter } from './virtax/adapter.mjs'
import { openStore, ValidationError } from './store/store.mjs'
import { createApiServer } from './api/server.mjs'
import { createCoordinator } from './coordinator.mjs'
import { main as cliMain } from './cli/cli.mjs'

const IMAGE = 'docker.io/example/fission:latest'
const RUN_ID = 'run-1'
const DEBIT = 100
const SECRET = 'coordinator-test-secret-value'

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

async function waitFor(fn, { timeout = 5000, interval = 10, label = 'condition' } = {}) {
  const start = Date.now()
  for (;;) {
    const value = await fn()
    if (value) return value
    if (Date.now() - start > timeout) throw new Error(`waitFor timed out: ${label}`)
    await new Promise(resolve => setTimeout(resolve, interval))
  }
}

async function startEnv({
  evidenceSource = 'simulated',
  captureFailAt = null,
  adapterWrap = null,
  withApi = true,
} = {}) {
  const roles = new Map()
  const guests = new Map()
  const balances = new Map()
  const pairDb = new Map()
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
        value = { ...SAMPLE_PROOF, balance: 1000 - DEBIT }
      } else if (op === 'balance') {
        value = balances.get(machine) ?? 1000
      } else if (op === 'commit') {
        balances.set(pairDb.get(machine) ?? dbMachine, 1000 - DEBIT)
        value = true
      } else if (op === 'rollback') {
        balances.set(pairDb.get(machine) ?? dbMachine, 1000)
        value = true
      } else if (op === 'extra') {
        balances.set(pairDb.get(machine) ?? dbMachine, 800 - DEBIT)
        value = true
      }
      return { output: JSON.stringify({ value }) }
    },
  })
  const c = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  const baseAdapter = createAdapter(c, {
    now: () => time,
    sleep: async ms => {
      time += ms
    },
    log: () => {},
  })
  const adapter = adapterWrap === null ? baseAdapter : adapterWrap(baseAdapter)
  const store = openStore(':memory:', { now: makeClock() })
  const coordinator = createCoordinator({
    store,
    adapter,
    image: IMAGE,
    evidenceSource,
    captureFailAt,
  })
  let api = null
  if (withApi) {
    api = await createApiServer({
      store,
      createRun: coordinator.provisionRun,
      dispatch: coordinator.dispatch,
      evidenceSource,
      secret: SECRET,
    })
  }
  return {
    plane,
    c,
    baseAdapter,
    adapter,
    store,
    coordinator,
    api,
    roles,
    guests,
    balances,
    counts,
    tickets,
    close: async () => {
      if (api !== null) await api.close()
      store.close()
      await c.close()
      await plane.close()
    },
  }
}

function provisionInput(overrides = {}) {
  return {
    requestId: 'req-init',
    runId: RUN_ID,
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'source-app', db: 'source-db' },
    debit: DEBIT,
    openingAmount: 1000,
    ...overrides,
  }
}

async function apiCall(api, method, path, body) {
  const headers = { 'X-Fission-Secret': api.secret }
  let payload
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json'
    payload = JSON.stringify(body)
  }
  const res = await fetch(api.url + path, { method, headers, body: payload })
  const text = await res.text()
  let json = null
  try {
    json = JSON.parse(text)
  } catch {}
  return { status: res.status, json, text }
}

async function runCli(argv, env) {
  const out = []
  const err = []
  const code = await cliMain(argv, {
    env,
    stdout: line => out.push(String(line)),
    stderr: line => err.push(String(line)),
  })
  return { code, stdout: out.join('\n'), stderr: err.join('\n') }
}

// ---------------------------------------------------------------------------
// Provisioning
// ---------------------------------------------------------------------------

test('provisionRun creates the run and source pair with evidence; duplicates return duplicate true', async () => {
  const env = await startEnv()
  try {
    const result = await env.coordinator.provisionRun(provisionInput())
    assert.equal(result.duplicate, false)
    const run = env.store.getRun(RUN_ID)
    assert.deepEqual(result.run, run)
    assert.equal(run.phase, 'source')
    assert.equal(run.debit, DEBIT)
    assert.equal(run.openingAmount, 1000)

    const events = env.store.events(RUN_ID)
    const ready = events.find(event => event.type === 'source.ready')
    assert.ok(ready)
    assert.equal(ready.op, null)
    assert.equal(ready.data.requestId, 'req-init')
    assert.deepEqual(ready.data.proof, SAMPLE_PROOF)
    assert.equal(ready.data.topology.vms.app, run.source.app)
    assert.equal(ready.data.topology.vms.db, run.source.db)
    assert.notEqual(run.source.app, run.source.db)
    assert.equal(typeof ready.data.topology.ip, 'string')
    assert.ok(ready.data.topology.ip.length > 0)
    assert.deepEqual(ready.data.topology.disks, {
      app: env.store.resources().find(r => r.logicalName === 'source-app-disk').providerId,
      db: env.store.resources().find(r => r.logicalName === 'source-db-disk').providerId,
    })

    const resources = env.store.resources()
    const byName = name => resources.find(resource => resource.logicalName === name)
    const network = byName('source-network')
    assert.ok(network)
    assert.equal(network.kind, 'network')
    assert.equal(network.providerId, ready.data.topology.network)
    assert.deepEqual(network.dependencies, [])
    for (const role of ['app', 'db']) {
      const disk = byName(`source-${role}-disk`)
      assert.ok(disk)
      assert.equal(disk.kind, 'disk')
      assert.equal(disk.providerId, ready.data.topology.disks[role])
      assert.deepEqual(disk.dependencies, [network.providerId])
      const vm = byName(`source-${role}-vm`)
      assert.ok(vm)
      assert.equal(vm.kind, 'vm')
      assert.equal(vm.providerId, run.source[role])
      assert.deepEqual(vm.dependencies, [disk.providerId, network.providerId])
    }
    assert.deepEqual(resources.map(resource => resource.logicalName), [
      'source-network',
      'source-db-disk',
      'source-db-vm',
      'source-app-disk',
      'source-app-vm',
    ])

    const coldQuery = events.filter(event => event.type === 'timing.sample' && event.data.kind === 'cold-query')
    assert.equal(coldQuery.length, 1)
    assert.equal(coldQuery[0].data.name, 'source')
    assert.ok(coldQuery[0].data.ms >= 0)

    const baseline = events.filter(event => event.type === 'inventory.baseline')
    assert.equal(baseline.length, 1)
    assert.equal(baseline[0].data.snapshot.version, 1)
    assert.equal(baseline[0].data.snapshot.resources.machines.length, 0)

    // Identical input is idempotent.
    const duplicate = await env.coordinator.provisionRun(provisionInput())
    assert.equal(duplicate.duplicate, true)
    assert.deepEqual(duplicate.run, run)
    assert.equal(env.store.resources().length, resources.length)
    assert.equal(env.store.events(RUN_ID).filter(event => event.type === 'source.ready').length, 1)

    // Different inputs conflict.
    for (const changed of [
      { debit: 125 },
      { imageDigest: 'sha256:other' },
      { clusterId: 'cluster-2' },
      { source: { app: 'other-app', db: 'source-db' } },
      { source: { app: 'source-app', db: 'other-db' } },
    ]) {
      await assert.rejects(
        env.coordinator.provisionRun(provisionInput(changed)),
        error => error instanceof ValidationError && error.message === 'run exists with different inputs',
        JSON.stringify(changed),
      )
    }

    // API createRun hook returns 201 then 200 duplicate.
    const body = {
      requestId: 'req-api-run',
      runId: 'run-api',
      imageDigest: 'sha256:abc123',
      clusterId: 'cluster-1',
      source: { app: 'api-app', db: 'api-db' },
      debit: 100,
    }
    const created = await apiCall(env.api, 'POST', '/v1/runs', body)
    assert.equal(created.status, 201)
    assert.equal(created.json.duplicate, false)
    assert.equal(created.json.revision, 0)
    assert.equal(created.json.run.id, 'run-api')
    const again = await apiCall(env.api, 'POST', '/v1/runs', body)
    assert.equal(again.status, 200)
    assert.equal(again.json.duplicate, true)
    assert.equal(again.json.run.id, 'run-api')
  } finally {
    await env.close()
  }
})

test('createCoordinator validates its options', () => {
  const store = openStore(':memory:')
  try {
    const adapter = { inventorySnapshot: async () => ({}) }
    for (const bad of [
      { store: null, adapter, image: IMAGE },
      { store, adapter: null, image: IMAGE },
      { store, adapter, image: '' },
      { store, adapter, image: IMAGE, evidenceSource: 'nope' },
      { store, adapter, image: IMAGE, captureFailAt: 'nope' },
      { store, adapter, image: IMAGE, registryCredential: '' },
    ]) {
      assert.throws(() => createCoordinator(bad), TypeError)
    }
  } finally {
    store.close()
  }
})

// ---------------------------------------------------------------------------
// Full flow through API + CLI
// ---------------------------------------------------------------------------

test('full flow through coordinator dispatch, API and CLI records timings and inventory', async () => {
  const env = await startEnv({ evidenceSource: 'simulated' })
  try {
    const cliEnv = { FISSION_URL: env.api.url, FISSION_SECRET: env.api.secret }

    const init = await runCli([
      'init', 'run-1',
      '--debit', '100',
      '--image', 'sha256:abc123',
      '--cluster', 'cluster-1',
      '--request-id', 'req-init',
    ], cliEnv)
    assert.equal(init.code, 0, init.stderr)
    assert.equal(env.store.getRun('run-1').phase, 'source')

    const capture = await runCli([
      'capture', 'run-1', '--name', 'point-1', '--request-id', 'req-cap',
    ], cliEnv)
    assert.equal(capture.code, 0, capture.stderr)
    await waitFor(() => env.store.getOperation('req-cap').state === 'succeeded', { label: 'capture' })
    assert.equal(env.store.checkpoint('run-1', 1).status, 'ready')

    const fork = await runCli([
      'fork', 'point-1', '--copies', '2', '--run', 'run-1', '--request-id', 'req-fork',
    ], cliEnv)
    assert.equal(fork.code, 0, fork.stderr)
    await waitFor(() => env.store.getOperation('req-fork').state === 'succeeded', { label: 'fork' })
    assert.deepEqual(
      env.store.branches('run-1').map(branch => [branch.branchId, branch.state]),
      [['br-req-fork-1', 'verified'], ['br-req-fork-2', 'verified']],
    )

    const commit = await runCli([
      'decide', 'A', 'commit', '--run', 'run-1', '--request-id', 'req-dec-1',
    ], cliEnv)
    assert.equal(commit.code, 0, commit.stderr)
    await waitFor(() => env.store.getOperation('req-dec-1').state === 'succeeded', { label: 'commit' })

    const rollback = await runCli([
      'decide', 'B', 'rollback', '--run', 'run-1', '--request-id', 'req-dec-2',
    ], cliEnv)
    assert.equal(rollback.code, 0, rollback.stderr)
    await waitFor(() => env.store.getOperation('req-dec-2').state === 'succeeded', { label: 'rollback' })

    assert.equal(env.store.branch('br-req-fork-1').finalObserver, 900)
    assert.equal(env.store.branch('br-req-fork-2').finalObserver, 1000)
    assert.equal(await env.adapter.rpc(env.store.branch('br-req-fork-1').mapping.vms.db, 'balance'), 900)
    assert.equal(await env.adapter.rpc(env.store.branch('br-req-fork-2').mapping.vms.db, 'balance'), 1000)

    const verify = await runCli(['verify', 'run-1', '--json'], cliEnv)
    assert.equal(verify.code, 0, verify.stderr)
    const verified = JSON.parse(verify.stdout)
    assert.equal(verified.consistent, true)
    assert.deepEqual(verified.branches.map(branch => branch.finalObserver), [900, 1000])

    const reportBefore = await runCli(['report', 'run-1', '--json'], cliEnv)
    assert.equal(reportBefore.code, 0, reportBefore.stderr)
    assert.ok(!reportBefore.stdout.includes(env.api.secret))
    const before = JSON.parse(reportBefore.stdout)
    assert.equal(before.evidenceSource, 'simulated')
    for (const kind of ['cold-query', 'pause', 'restored-query', 'branch']) {
      assert.ok(before.timings.summary[kind], `missing timing summary for ${kind}`)
    }

    const destroy = await runCli([
      'destroy', 'run-1', '--confirm', 'run-1', '--request-id', 'req-destroy',
    ], cliEnv)
    assert.equal(destroy.code, 0, destroy.stderr)
    await waitFor(() => env.store.getOperation('req-destroy').state === 'succeeded', { label: 'destroy' })
    await waitFor(() => env.store.events('run-1').some(event => event.type === 'inventory.after'), {
      label: 'inventory.after',
    })

    const reportAfter = await runCli(['report', 'run-1', '--json'], cliEnv)
    assert.equal(reportAfter.code, 0, reportAfter.stderr)
    assert.ok(!reportAfter.stdout.includes(env.api.secret))
    const report = JSON.parse(reportAfter.stdout)
    assert.equal(report.evidenceSource, 'simulated')
    assert.ok(!JSON.stringify(report).includes(env.api.secret))
    assert.equal(report.inventory.status, 'complete')
    assert.equal(report.inventory.diff.match, true)
    assert.equal(report.inventory.diff.cluster.match, true)
    for (const kind of ['cold-query', 'pause', 'restored-query', 'branch']) {
      assert.ok(report.timings.summary[kind], `missing timing summary for ${kind}`)
    }
    const restored = report.timings.samples.filter(sample => sample.kind === 'restored-query')
    assert.equal(restored.length, 2)
    assert.deepEqual(restored.map(sample => sample.branchId).sort(), ['br-req-fork-1', 'br-req-fork-2'])
    const branches = report.timings.samples.filter(sample => sample.kind === 'branch')
    assert.equal(branches.length, 2)
    assert.equal(report.timings.samples.filter(sample => sample.kind === 'pause').length, 1)
    assert.equal(report.timings.samples.filter(sample => sample.kind === 'cold-query').length, 1)
  } finally {
    await env.close()
  }
})

// ---------------------------------------------------------------------------
// Fault injection and cleanup evidence
// ---------------------------------------------------------------------------

test('captureFailAt aborts the capture, removes the orphan point, resumes the source and records pause', async () => {
  const env = await startEnv({ captureFailAt: 'after-point-db' })
  try {
    await env.coordinator.provisionRun(provisionInput())
    const accepted = await apiCall(env.api, 'POST', '/v1/runs/run-1/captures', {
      requestId: 'req-cap',
      expectedRevision: 0,
      name: 'point-1',
    })
    assert.equal(accepted.status, 202)
    await waitFor(() => env.store.getOperation('req-cap').state === 'failed', { label: 'capture failed' })

    const operation = env.store.getOperation('req-cap')
    assert.equal(operation.state, 'failed')
    assert.match(operation.error, /injected failure: after-point-db/)
    const checkpoint = env.store.checkpoint('run-1', 1)
    assert.equal(checkpoint.status, 'aborted')
    assert.notEqual(checkpoint.status, 'ready')
    assert.equal(checkpoint.publicationTime, null)
    assert.equal(env.store.getRun('run-1').phase, 'source')
    assert.equal((await env.c.point.list()).length, 0)
    const pointResources = env.store.resources().filter(resource => resource.kind === 'point')
    assert.equal(pointResources.length, 1)
    assert.equal(pointResources[0].lifecycle, 'removed')

    const events = env.store.events('run-1')
    const types = events.map(event => event.type)
    assert.ok(types.includes('capture.failed'))
    assert.ok(types.includes('source.resumed'))
    assert.ok(types.includes('capture.aborted'))
    assert.ok(!types.includes('checkpoint.ready'))
    const pauses = events.filter(event => event.type === 'timing.sample' && event.data.kind === 'pause')
    assert.equal(pauses.length, 1)
    assert.equal(pauses[0].data.epoch, 1)
    assert.ok(pauses[0].data.ms >= 0)
  } finally {
    await env.close()
  }
})

test('destroy records inventory.after and inventory snapshot failure does not fail the destroy', async () => {
  const env = await startEnv()
  try {
    await env.coordinator.provisionRun(provisionInput())
    const accepted = await apiCall(env.api, 'POST', '/v1/runs/run-1/destroy', {
      requestId: 'req-destroy',
      expectedRevision: 0,
      confirm: 'run-1',
    })
    assert.equal(accepted.status, 202)
    await waitFor(
      () => env.store.getOperation('req-destroy').state === 'succeeded' &&
        env.store.events('run-1').some(event => event.type === 'inventory.after'),
      { label: 'destroy and inventory.after' },
    )
    const after = env.store.events('run-1').find(event => event.type === 'inventory.after')
    assert.ok(after)
    assert.equal(after.data.snapshot.version, 1)
    assert.equal(after.data.snapshot.resources.machines.length, 0)
    assert.equal(after.data.snapshot.resources.disks.length, 0)
    assert.equal(after.data.snapshot.resources.networks.length, 0)
    assert.equal(after.data.snapshot.resources.points.length, 0)
  } finally {
    await env.close()
  }

  let snapshots = 0
  const failing = await startEnv({
    adapterWrap: base => ({
      ...base,
      async inventorySnapshot(now) {
        snapshots += 1
        if (snapshots > 1) throw new Error('inventory unavailable')
        return base.inventorySnapshot(now)
      },
    }),
  })
  try {
    await failing.coordinator.provisionRun(provisionInput())
    const accepted = await apiCall(failing.api, 'POST', '/v1/runs/run-1/destroy', {
      requestId: 'req-destroy',
      expectedRevision: 0,
      confirm: 'run-1',
    })
    assert.equal(accepted.status, 202)
    await waitFor(() => failing.store.getOperation('req-destroy').state === 'succeeded', {
      label: 'destroy despite inventory failure',
    })
    assert.ok(!failing.store.events('run-1').some(event => event.type === 'inventory.after'))
    assert.equal(failing.store.getOperation('req-destroy').state, 'succeeded')
  } finally {
    await failing.close()
  }
})

test('dispatch with an unknown operation type marks the operation failed', async () => {
  const env = await startEnv()
  try {
    await env.coordinator.provisionRun(provisionInput())
    env.store.submitCommand({
      requestId: 'req-unknown',
      runId: 'run-1',
      expectedRevision: 0,
      type: 'reconcile',
    })
    await env.coordinator.dispatch({
      requestId: 'req-unknown',
      runId: 'run-1',
      payload: { type: 'bogus' },
      expectedRevision: 0,
    })
    const operation = env.store.getOperation('req-unknown')
    assert.equal(operation.state, 'failed')
    assert.equal(operation.error, 'unknown operation type bogus')
  } finally {
    await env.close()
  }
})
