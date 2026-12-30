import test from 'node:test'
import assert from 'node:assert/strict'
import { control, Failed } from 'virtax/testing'
import { connect } from 'virtax'
import { createAdapter, ProviderError } from './adapter.mjs'

const IMAGE = 'docker.io/example/fission:latest'
const sample = {
  version: 1,
  appPid: 1,
  nonce: 'a'.repeat(32),
  backendPid: 2,
  xid: '123',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 900,
}

async function startEnvironment({ exec, handlers, debit = 100 } = {}) {
  const roles = new Map()
  const balances = new Map()
  let db
  let next = 0
  let plane
  const defaultExec = ({ machine, command }) => {
    const op = command[3]
    if (!roles.has(machine)) roles.set(machine, next++ % 2 ? 'app' : 'db')
    const role = roles.get(machine)
    let value = true
    if (op === 'ping') value = role
    if (op === 'listen') db = machine
    if (op === 'balance') value = balances.get(machine) ?? 1000
    if (op === 'inspect') value = { ...sample, balance: 1000 - debit }
    if (op === 'commit') balances.set(db, 1000 - debit)
    if (op === 'rollback') balances.set(db, 1000)
    if (op === 'extra') balances.set(db, 800 - debit)
    return { output: JSON.stringify({ value }) }
  }
  const scripted = exec ? args => exec(args, { plane, roles, balances }) : defaultExec
  plane = await control({ exec: scripted, ...(handlers ? { handlers } : {}) })
  const c = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  return {
    plane,
    c,
    roles,
    balances,
    close: async () => {
      await c.close()
      await plane.close()
    },
  }
}

function pairOptions(extra = {}) {
  return {
    label: 'source',
    name: 'fission-test-source',
    image: IMAGE,
    debit: 100,
    ...extra,
  }
}

test('F84 SDK contention adapter links both sessions and passes typed arguments', async () => {
  const ids = ['db', 'app-a', 'app-b']
  const joined = []
  let ping = 0
  const env = await startEnvironment({
    exec({ command }) {
      const op = command[3]
      const args = command.slice(4).map(v => JSON.parse(v))
      let value
      if (op === 'ping') {
        const sessionId = ids[ping++]
        value = { role: sessionId === 'db' ? 'db' : 'app', sessionId }
      } else if (op === 'listen_session') value = { port: 7811 }
      else if (op === 'join_session') value = true
      else if (op === 'wait_attached') {
        joined.push(args[0])
        value = { phase: 'open' }
      } else if (op === 'lock_graph') value = args[0]
      else throw new Error('unexpected operation')
      return { output: JSON.stringify({ value }) }
    },
  })
  try {
    const adapter = createAdapter(env.c, { log() {}, pingTimeoutMs: 500 })
    const group = await adapter.createContentionGroup(pairOptions())
    assert.deepEqual(joined, ['app-a', 'app-b'])
    assert.equal(new Set(Object.values(group.resources.disks)).size, 3)
    assert.deepEqual(await adapter.contentionRpc(group.resources.vms.db, 'lock_graph', [31, 32]), [31, 32])
  } finally {
    await env.close()
  }
})

test('F84 link errors do not expose echoed guest arguments', async () => {
  const adapter = createAdapter({ machine: { exec() { throw new Error('sensitive echo') } } })
  await assert.rejects(adapter.contentionRpc('vm-db', 'listen_session', 'app-a'), error => {
    assert.doesNotMatch(error.message, /sensitive echo/)
    assert.deepEqual(error.providerIds, ['vm-db'])
    return true
  })
})

test('createPair creates a private pair, links guests and reports resources', async () => {
  const env = await startEnvironment()
  try {
    const logs = []
    const resources = []
    const adapter = createAdapter(env.c, { log: (...args) => logs.push(args) })
    const group = await adapter.createPair(pairOptions({ onResource: resource => resources.push(resource) }))
    assert.ok(group.ip)
    assert.notEqual(group.resources.vms.app, group.resources.vms.db)
    assert.notEqual(group.resources.disks.app, group.resources.disks.db)
    assert.equal(group.resources.points.app, null)
    assert.equal(group.resources.points.db, null)
    assert.equal(group.app.id, group.resources.vms.app)
    assert.equal(group.db.id, group.resources.vms.db)
    assert.deepEqual(resources.map(resource => resource.kind), ['network', 'disk', 'vm', 'disk', 'vm'])
    assert.equal(resources[0].id, group.resources.network)
    assert.equal(resources[1].id, group.resources.disks.db)
    assert.equal(resources[2].id, group.resources.vms.db)
    assert.equal(resources[3].id, group.resources.disks.app)
    assert.equal(resources[4].id, group.resources.vms.app)
    assert.deepEqual(resources.map(resource => resource.role), [undefined, 'db', 'db', 'app', 'app'])
    assert.deepEqual(logs, [
      ['source', 'db', group.resources.vms.db, group.resources.disks.db, group.resources.network],
      ['source', 'app', group.resources.vms.app, group.resources.disks.app, group.resources.network],
    ])
    const net = await env.c.machine.net(group.app, 'main')
    assert.equal(net.network, group.resources.network)
    assert.equal(net.egress, false)
    const inventory = await adapter.inventory()
    assert.equal(inventory.machines.length, 2)
    assert.equal(inventory.disks.length, 2)
    assert.equal(inventory.networks.length, 1)
    assert.equal(inventory.points.length, 0)
  } finally {
    await env.close()
  }
})

test('createPair retries a failing ping and succeeds with injected clock and sleep', async () => {
  let pings = 0
  let plane
  plane = await control({
    exec({ machine, command }) {
      const op = command[3]
      const name = plane.state.machines.get(machine)?.name ?? ''
      const role = name.endsWith('-app') ? 'app' : 'db'
      if (op === 'ping') {
        pings++
        if (pings === 1) throw new Error('guest not ready')
        return { output: JSON.stringify({ value: role }) }
      }
      return { output: JSON.stringify({ value: true }) }
    },
  })
  const c = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  let time = 0
  const sleeps = []
  try {
    const adapter = createAdapter(c, {
      now: () => time,
      sleep: async ms => {
        sleeps.push(ms)
        time += ms
      },
      pingIntervalMs: 25,
      pingTimeoutMs: 100,
    })
    const group = await adapter.createPair(pairOptions())
    assert.ok(group.ip)
    assert.equal(pings, 3)
    assert.deepEqual(sleeps, [25])
  } finally {
    await c.close()
    await plane.close()
  }
})

test('createPair ping timeout fails with provider IDs and injected clock', async () => {
  let pings = 0
  const env = await startEnvironment({
    exec({ command }) {
      if (command[3] === 'ping') {
        pings++
        return { output: JSON.stringify({ value: 'wrong' }) }
      }
      return { output: JSON.stringify({ value: true }) }
    },
  })
  let time = 0
  try {
    const adapter = createAdapter(env.c, {
      now: () => time,
      sleep: async ms => {
        time += ms
      },
      pingIntervalMs: 10,
      pingTimeoutMs: 20,
    })
    const seen = []
    let error
    try {
      await adapter.createPair(pairOptions({ onResource: resource => seen.push(resource) }))
    } catch (caught) {
      error = caught
    }
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, /ping timeout/)
    assert.equal(pings, 3)
    const network = seen.find(resource => resource.kind === 'network')
    const disk = seen.find(resource => resource.kind === 'disk')
    const vm = seen.find(resource => resource.kind === 'vm')
    assert.ok(network && disk && vm)
    for (const id of [network.id, disk.id, vm.id]) assert.ok(error.providerIds.includes(id))
  } finally {
    await env.close()
  }
})

test('createPair failure retains every recorded provider ID', async () => {
  const env = await startEnvironment({
    handlers: {
      'Machine.Get': () => {
        throw new Failed('unavailable', 'boom')
      },
    },
  })
  try {
    const adapter = createAdapter(env.c)
    const seen = []
    let error
    try {
      await adapter.createPair(pairOptions({ onResource: resource => seen.push(resource) }))
    } catch (caught) {
      error = caught
    }
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, /boom/)
    const network = seen.find(resource => resource.kind === 'network')
    const disk = seen.find(resource => resource.kind === 'disk')
    const vm = seen.find(resource => resource.kind === 'vm')
    assert.ok(network && disk && vm)
    for (const id of [network.id, disk.id, vm.id]) assert.ok(error.providerIds.includes(id))
    assert.deepEqual(seen.map(resource => resource.kind), ['network', 'disk', 'vm'])
  } finally {
    await env.close()
  }
})

test('inspect, balance, capture, waitReady and decide work against the fake control', async () => {
  const env = await startEnvironment()
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const proof = await adapter.inspect(group, 900)
    assert.deepEqual(proof, sample)
    assert.equal(await adapter.balance(group), 1000)
    await assert.rejects(adapter.decide(group, 'destroy'), /invalid decision action/)
    assert.equal(await adapter.decide(group, 'commit'), true)
    assert.equal(await adapter.balance(group), 900)

    const appPoint = await adapter.capture(group.app, 'fission-test-app')
    const dbPoint = await adapter.capture(group.db, 'fission-test-db')
    assert.match(appPoint.id, /^pnt_/)
    assert.match(dbPoint.id, /^pnt_/)
    const readyApp = await adapter.waitReady(appPoint, { of: group.app.id })
    const readyDb = await adapter.waitReady(dbPoint, { of: group.db.id })
    assert.equal(readyApp.of, group.app.id)
    assert.equal(readyDb.of, group.db.id)
    assert.ok(readyApp.disks.boot)
    assert.ok(readyDb.disks.boot)

    const child = await adapter.createPair(pairOptions({
      label: 'child',
      name: 'fission-test-child',
      points: { app: readyApp, db: readyDb },
    }))
    assert.notEqual(child.resources.network, group.resources.network)
    assert.equal(child.resources.points.app, readyApp.id)
    assert.equal(child.resources.points.db, readyDb.id)
    assert.notEqual(child.resources.disks.app, group.resources.disks.app)
    assert.notEqual(child.resources.disks.db, group.resources.disks.db)
    assert.deepEqual(await adapter.inspect(child, 900), sample)
  } finally {
    await env.close()
  }
})

test('getPoint reads a stored point and wraps failures with the point id', async () => {
  const env = await startEnvironment()
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const captured = await adapter.capture(group.db, 'fission-test-db')
    const ready = await adapter.waitReady(captured, { of: group.db.id })

    const byId = await adapter.getPoint(ready.id)
    assert.equal(byId.id, ready.id)
    assert.equal(byId.of, group.db.id)
    assert.equal(byId.disks.boot, ready.disks.boot)
    assert.equal(byId.ready, true)
    const byObject = await adapter.getPoint(ready)
    assert.deepEqual(byObject, byId)

    await assert.rejects(adapter.getPoint('pnt_missing'), error => {
      assert.ok(error instanceof ProviderError)
      assert.match(error.message, /^get point failed: /)
      assert.deepEqual(error.providerIds, ['pnt_missing'])
      return true
    })
    await assert.rejects(adapter.getPoint({ id: 'pnt_missing_obj', of: 'mch_1' }), error => {
      assert.ok(error instanceof ProviderError)
      assert.match(error.message, /^get point failed: /)
      assert.deepEqual(error.providerIds, ['pnt_missing_obj'])
      return true
    })
  } finally {
    await env.close()
  }
})

test('readNet reads NIC policy and wraps failures with the machine id', async () => {
  const env = await startEnvironment()
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const net = await adapter.readNet(group.db, 'main')
    assert.equal(net.kind, 'net')
    assert.equal(net.name, 'main')
    assert.equal(net.network, group.resources.network)
    assert.equal(net.egress, false)
    const byId = await adapter.readNet(group.app.id, 'main')
    assert.equal(byId.network, group.resources.network)
    assert.equal(byId.egress, false)

    await assert.rejects(adapter.readNet(group.db, ''), /readNet name/)
    await assert.rejects(adapter.readNet(group.db, '   '), /readNet name/)
    await assert.rejects(adapter.readNet('mch_missing', 'main'), error => {
      assert.ok(error instanceof ProviderError)
      assert.match(error.message, /^read net failed: /)
      assert.deepEqual(error.providerIds, ['mch_missing'])
      return true
    })
    await assert.rejects(adapter.readNet({ id: 'mch_missing_obj' }, 'other'), error => {
      assert.ok(error instanceof ProviderError)
      assert.match(error.message, /^read net failed: /)
      assert.deepEqual(error.providerIds, ['mch_missing_obj'])
      return true
    })
  } finally {
    await env.close()
  }
})

test('createPair rejects a restored child that reuses the point boot disk', async () => {
  const env = await startEnvironment({
    handlers: {
      // Return the point's own boot disk instead of copying it.
      'Disk.Copy': ({ request }) => ({ id: request.disk }),
    },
  })
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const appPoint = await adapter.capture(group.app, 'fission-test-app')
    const dbPoint = await adapter.capture(group.db, 'fission-test-db')
    const readyApp = await adapter.waitReady(appPoint, { of: group.app.id })
    const readyDb = await adapter.waitReady(dbPoint, { of: group.db.id })

    const seen = []
    let error
    try {
      await adapter.createPair(pairOptions({
        label: 'child',
        name: 'fission-test-child',
        points: { app: readyApp, db: readyDb },
        onResource: resource => seen.push(resource),
      }))
    } catch (caught) {
      error = caught
    }
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, /restored disk reuses the point boot disk/)
    const network = seen.find(resource => resource.kind === 'network')
    assert.ok(network)
    assert.ok(error.providerIds.includes(network.id))
    assert.ok(!seen.some(resource => resource.kind === 'disk'))
    assert.ok(!seen.some(resource => resource.kind === 'vm'))
  } finally {
    await env.close()
  }
})

test('rpc wraps exec, non-zero code and malformed replies with the VM id', async () => {
  const vm = { id: 'mch_rpc' }
  const cases = [
    [{ machine: { exec: async () => { throw new Error('socket closed') } } }, /socket closed/],
    [{ machine: { exec: async () => ({ code: 2, output: new Uint8Array(), errors: Buffer.from('stderr boom') }) } }, /stderr boom/],
    [{ machine: { exec: async () => ({ code: 0, output: Buffer.from('not json'), errors: new Uint8Array() }) } }, /JSON|Unexpected/],
    [{ machine: { exec: async () => ({ code: 0, output: Buffer.from(JSON.stringify({ error: 'guest refused' })), errors: new Uint8Array() }) } }, /guest refused/],
  ]
  for (const [client, pattern] of cases) {
    const adapter = createAdapter(client)
    let error
    try {
      await adapter.rpc(vm, 'ping')
    } catch (caught) {
      error = caught
    }
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, pattern)
    assert.deepEqual(error.providerIds, ['mch_rpc'])
  }
  const good = createAdapter({
    machine: {
      exec: async () => ({ code: 0, output: Buffer.from(JSON.stringify({ value: 'db' })), errors: new Uint8Array() }),
    },
  })
  assert.equal(await good.rpc('mch_ok', 'ping'), 'db')
})

test('waitReady retains provider IDs when the SDK wait rejects', async () => {
  const client = {
    waitForReady: async () => {
      throw new Error('timed out waiting')
    },
  }
  const adapter = createAdapter(client)
  const point = { id: 'pnt_a', of: 'mch_a', disks: { boot: 'dsk_a' } }
  let error
  try {
    await adapter.waitReady(point, { of: 'mch_a' })
  } catch (caught) {
    error = caught
  }
  assert.ok(error instanceof ProviderError)
  assert.match(error.message, /timeout/)
  assert.deepEqual(error.providerIds, ['pnt_a', 'mch_a', 'dsk_a'])
})

for (const variant of ['failed', 'doubtful', 'no-boot']) {
  test(`waitReady retains provider IDs when Point.Ready reports ${variant}`, async () => {
    const env = await startEnvironment({
      handlers: {
        'Point.Ready': ({ request }) => {
          const point = {
            id: request.point,
            of: 'mch_other',
            shape: { kind: 'KIND_OCI', cpus: 1, memory: 536870912, devices: [] },
            disks: [{ name: 'boot', disk: 'dsk_frozen_other' }],
            ready: true,
            needs: { architecture: 'ARCHITECTURE_X86_64' },
            name: '',
            labels: {},
            tags: [],
          }
          if (variant === 'failed') point.failed = 'machine stopped'
          if (variant === 'doubtful') point.doubtful = 'layer in doubt'
          if (variant === 'no-boot') point.disks = []
          return point
        },
      },
    })
    try {
      const adapter = createAdapter(env.c)
      const group = await adapter.createPair(pairOptions())
      const point = await adapter.capture(group.db, 'fission-test-db')
      let error
      try {
        await adapter.waitReady(point, { of: group.db.id })
      } catch (caught) {
        error = caught
      }
      assert.ok(error instanceof ProviderError)
      if (variant === 'failed') assert.match(error.message, /failed/)
      if (variant === 'doubtful') assert.match(error.message, /doubtful/)
      if (variant === 'no-boot') assert.match(error.message, /not-ready/)
      for (const id of [point.id, point.of, point.disks.boot, group.db.id]) {
        assert.ok(error.providerIds.includes(id), `missing ${id} in ${error.providerIds.join(',')}`)
      }
      assert.deepEqual(error.providerIds, [...new Set(error.providerIds)])
    } finally {
      await env.close()
    }
  })
}

test('waitReady rejects a point that belongs to another machine and keeps its IDs', async () => {
  const client = {
    waitForReady: async point => ({ ...point, ready: true, of: 'mch_other' }),
  }
  const adapter = createAdapter(client)
  const point = { id: 'pnt_b', of: 'mch_b', disks: { boot: 'dsk_b' } }
  await assert.rejects(adapter.waitReady(point, { of: 'mch_expected' }), error => {
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, /not-ready/)
    for (const id of ['pnt_b', 'mch_b', 'dsk_b', 'mch_expected']) assert.ok(error.providerIds.includes(id))
    return true
  })
})

test('inventory retains provider IDs and partial reads when a list fails', async () => {
  const client = {
    machine: { list: async () => [{ id: 'mch_1' }, { id: 'mch_2' }] },
    disk: { list: async () => [{ id: 'dsk_1' }] },
    network: {
      list: async () => {
        throw new Error('network list unavailable')
      },
    },
    point: { list: async () => [{ id: 'pnt_1' }] },
  }
  const adapter = createAdapter(client)
  let error
  try {
    await adapter.inventory()
  } catch (caught) {
    error = caught
  }
  assert.ok(error instanceof ProviderError)
  assert.match(error.message, /networks/)
  assert.match(error.message, /network list unavailable/)
  assert.deepEqual(error.partial.machines, [{ id: 'mch_1' }, { id: 'mch_2' }])
  assert.deepEqual(error.partial.disks, [{ id: 'dsk_1' }])
  assert.deepEqual(error.partial.networks, [])
  assert.deepEqual(error.partial.points, [{ id: 'pnt_1' }])
  assert.deepEqual(error.partial.failed, ['networks'])
  assert.deepEqual(error.providerIds, ['mch_1', 'mch_2', 'dsk_1', 'pnt_1'])
})

test('cleanup helpers stop machines, remove resources and leave inventory empty', async () => {
  const env = await startEnvironment()
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const appPoint = await adapter.capture(group.app, 'fission-test-app')
    const dbPoint = await adapter.capture(group.db, 'fission-test-db')
    const readyApp = await adapter.waitReady(appPoint, { of: group.app.id })
    const readyDb = await adapter.waitReady(dbPoint, { of: group.db.id })

    await adapter.removePoint(readyDb)
    await adapter.removePoint(readyApp.id)
    await adapter.removeMachine(group.app.id)
    await adapter.removeMachine(group.db)
    await adapter.removeDisk(group.resources.disks.app)
    await adapter.removeDisk({ id: group.resources.disks.db })
    await adapter.removeNetwork(group.resources.network)

    const stops = env.plane.server.calls.filter(call => call.method === 'Machine.Stop')
    assert.equal(stops.length, 2)
    const inventory = await adapter.inventory()
    assert.deepEqual(inventory, { machines: [], disks: [], networks: [], points: [] })

    await assert.rejects(adapter.removeDisk('dsk_missing'), error => {
      assert.ok(error instanceof ProviderError)
      assert.deepEqual(error.providerIds, ['dsk_missing'])
      return true
    })
    await assert.rejects(adapter.removeMachine('mch_missing'), error => {
      assert.ok(error instanceof ProviderError)
      assert.deepEqual(error.providerIds, ['mch_missing'])
      return true
    })
    await assert.rejects(adapter.removePoint('pnt_missing'), error => {
      assert.ok(error instanceof ProviderError)
      assert.deepEqual(error.providerIds, ['pnt_missing'])
      return true
    })
    await assert.rejects(adapter.removeNetwork('net_missing'), error => {
      assert.ok(error instanceof ProviderError)
      assert.deepEqual(error.providerIds, ['net_missing'])
      return true
    })
  } finally {
    await env.close()
  }
})

test('inventorySnapshot returns a version-1 snapshot and wraps failures', async () => {
  const env = await startEnvironment()
  try {
    const adapter = createAdapter(env.c)
    const group = await adapter.createPair(pairOptions())
    const snap = await adapter.inventorySnapshot(new Date('2026-12-26T00:00:00.000Z'))
    assert.equal(snap.version, 1)
    assert.equal(snap.at, '2026-12-26T00:00:00.000Z')
    assert.equal(snap.cluster.leader, 'control-1')
    assert.equal(snap.cluster.build, 'fake')
    assert.ok(Array.isArray(snap.nodes))
    assert.ok(snap.nodes.length > 0)
    assert.deepEqual(
      snap.resources.machines.map(machine => machine.id).sort(),
      [group.resources.vms.app, group.resources.vms.db].sort(),
    )
    assert.deepEqual(snap.resources.networks.map(network => network.id), [group.resources.network])
    assert.equal(snap.resources.disks.length, 2)
    assert.equal(snap.resources.points.length, 0)
  } finally {
    await env.close()
  }

  const failing = createAdapter({
    cluster: {
      version: async () => {
        throw new Error('control unreachable')
      },
      totals: async () => ({}),
      leader: async () => ({ name: 'control-1' }),
    },
    node: { list: async () => [] },
    machine: { list: async () => [] },
    disk: { list: async () => [] },
    network: { list: async () => [] },
    point: { list: async () => [] },
  })
  await assert.rejects(failing.inventorySnapshot(), error => {
    assert.ok(error instanceof ProviderError)
    assert.match(error.message, /^inventory snapshot failed: control unreachable/)
    return true
  })
})

test('createAdapter rejects invalid options', () => {
  for (const options of [
    null,
    [],
    'options',
    { now: 5 },
    { sleep: 'later' },
    { log: {} },
    { deadlineMs: 0 },
    { deadlineMs: -1 },
    { deadlineMs: '100' },
    { rpcTimeoutMs: NaN },
    { pingTimeoutMs: Infinity },
    { pingIntervalMs: 0 },
  ]) {
    assert.throws(() => createAdapter({}, options), /adapter option/)
  }
  const adapter = createAdapter({}, { deadlineMs: 50, rpcTimeoutMs: 10, pingTimeoutMs: 20, pingIntervalMs: 5 })
  assert.equal(typeof adapter.clock.now(), 'number')
  assert.equal(typeof adapter.clock.elapsed(0), 'number')
})
