import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import {
  compareSnapshots,
  main,
  readSnapshot,
  snapshot,
  validateSnapshot,
  writeSnapshot
} from './inventory.mjs'

const script = fileURLToPath(new URL('./inventory.mjs', import.meta.url))
const at = new Date('2026-01-02T03:04:05.000Z')
const resourceKinds = ['machines', 'disks', 'networks', 'points']

async function fakeCluster() {
  const plane = await control()
  const client = await connect({ endpoint: 'https://test.local', apiKey: 'test' })
  return {
    plane,
    client,
    async close() {
      await client.close()
      await plane.close()
    }
  }
}

async function counts(client) {
  const [machines, disks, networks, points] = await Promise.all([
    client.machine.list(),
    client.disk.list(),
    client.network.list(),
    client.point.list()
  ])
  return { machines: machines.length, disks: disks.length, networks: networks.length, points: points.length }
}

function baseSnapshot() {
  return {
    version: 1,
    at: at.toISOString(),
    cluster: {
      leader: 'control-1',
      build: 'fake',
      differing: [],
      totals: {
        workers: 2,
        machines: 0,
        cpus: 8,
        memory: 1,
        memoryUsed: 0,
        pool: 1,
        poolUsed: 0,
        byArchitecture: [{ architecture: 'x86-64', workers: 2, machines: 0, cpus: 8, memory: 1, memoryUsed: 0 }]
      }
    },
    nodes: [
      { kind: 'control', name: 'control-1' },
      { kind: 'worker', name: 'worker-1' }
    ],
    resources: { machines: [], disks: [], networks: [], points: [] }
  }
}

function tempDirectory(t) {
  const directory = mkdtempSync(join(tmpdir(), 'fission-inventory-'))
  t.after(() => rmSync(directory, { recursive: true, force: true }))
  return directory
}

test('snapshot describes the default fake cluster without credentials', async () => {
  const { client, close } = await fakeCluster()
  try {
    const value = await snapshot(client, at)
    validateSnapshot(value)
    assert.equal(value.version, 1)
    assert.equal(value.at, at.toISOString())
    assert.equal(value.cluster.leader, 'control-1')
    assert.equal(value.cluster.build, 'fake')
    assert.deepEqual(value.cluster.differing, [])
    assert.equal(value.cluster.totals.workers, 2)
    assert.equal(value.cluster.totals.machines, 0)
    assert.deepEqual(value.cluster.totals.byArchitecture.map(entry => entry.architecture), ['x86-64'])
    assert.deepEqual(value.nodes.map(node => `${node.kind}:${node.name}`), [
      'control:control-1',
      'ingress:ingress-1',
      'worker:worker-1',
      'worker:worker-2'
    ])
    assert.equal(value.nodes.find(node => node.name === 'control-1').kind, 'control')
    assert.equal(value.nodes.find(node => node.name === 'ingress-1').kind, 'ingress')
    assert.equal(value.nodes.find(node => node.name === 'worker-1').kind, 'worker')
    assert.equal(value.nodes.find(node => node.name === 'worker-2').kind, 'worker')
    assert.equal(value.nodes.find(node => node.name === 'ingress-1').architecture, 'x86-64')
    const worker = value.nodes.find(node => node.name === 'worker-1')
    assert.equal(worker.architecture, 'x86-64')
    assert.equal(worker.cpus, 8)
    assert.equal(worker.memoryTotal, 32 * 1024 ** 3)
    assert.equal(worker.pool, 64 * 1024 ** 3)
    for (const kind of resourceKinds) assert.deepEqual(value.resources[kind], [])
    const text = JSON.stringify(value)
    for (const forbidden of ['test', 'apiKey', 'VIRTAX_API', 'secret', 'ticket']) {
      assert.ok(!text.toLowerCase().includes(forbidden.toLowerCase()), `snapshot must not contain ${forbidden}`)
    }
  } finally {
    await close()
  }
})

test('snapshot lists created resources sorted and does not mutate the cluster', async () => {
  const { client, close } = await fakeCluster()
  try {
    const network = await client.network.create({ name: 'inv-net' })
    const network2 = await client.network.create({ name: 'inv-net-2' })
    const disk = await client.disk.create({ size: 1024 ** 2, name: 'inv-disk' })
    const image = await client.image.oci('docker.io/example/fission:latest')
    const machine = await client.machine.create({
      name: 'inv-vm',
      from: image,
      devices: [client.machine.device.net({ name: 'main', network, egress: false })]
    })
    const point = await client.waitForReady(await client.machine.capture(machine, { name: 'inv-point' }))

    const before = await counts(client)
    const value = await snapshot(client, at)
    const after = await counts(client)
    assert.deepEqual(after, before)
    assert.ok(before.machines >= 1 && before.disks >= 3 && before.networks >= 2 && before.points >= 1)

    for (const kind of resourceKinds) {
      const ids = value.resources[kind].map(entry => entry.id)
      assert.deepEqual(ids, [...ids].sort(), `${kind} must be sorted by id`)
    }
    assert.deepEqual(value.resources.machines.map(entry => entry.id), [machine.id])
    assert.ok(value.resources.disks.some(entry => entry.id === image.disk))
    assert.ok(value.resources.disks.some(entry => entry.id === disk.id))
    assert.ok(value.resources.disks.some(entry => entry.id === point.disks.boot))
    assert.deepEqual(value.resources.networks.map(entry => entry.id), [network.id, network2.id].sort())
    assert.deepEqual(value.resources.points.map(entry => entry.id), [point.id])

    assert.deepEqual(value.resources.machines[0], {
      id: machine.id,
      name: 'inv-vm',
      phase: 'running',
      kind: 'oci',
      cpus: 1,
      memory: 1024 ** 3
    })
    assert.deepEqual(value.resources.points[0], {
      id: point.id,
      name: 'inv-point',
      of: machine.id,
      ready: true
    })
    assert.deepEqual(value.resources.disks.find(entry => entry.id === disk.id), {
      id: disk.id,
      name: 'inv-disk',
      size: 1024 ** 2,
      ready: true,
      frozen: false
    })
    const frozen = value.resources.disks.find(entry => entry.id === point.disks.boot)
    assert.equal(frozen.frozen, true)
    assert.equal(frozen.architecture, 'x86-64')
    assert.equal(value.cluster.totals.machines, 1)
  } finally {
    await close()
  }
})

test('two snapshots of the same state match', async () => {
  const { client, close } = await fakeCluster()
  try {
    await client.network.create({ name: 'same-state' })
    const before = await snapshot(client, at)
    const after = await snapshot(client, new Date(at.getTime() + 3600_000))
    assert.notEqual(before.at, after.at)
    assert.deepEqual(compareSnapshots(before, after), {
      match: true,
      cluster: { match: true, differences: [] },
      resources: {
        machines: { added: [], removed: [], match: true },
        disks: { added: [], removed: [], match: true },
        networks: { added: [], removed: [], match: true },
        points: { added: [], removed: [], match: true }
      }
    })
  } finally {
    await close()
  }
})

test('compareSnapshots detects added and removed IDs in every resource kind', () => {
  const ids = {
    machines: ['mch_a', 'mch_b'],
    disks: ['dsk_a', 'dsk_b'],
    networks: ['net_a', 'net_b'],
    points: ['pnt_a', 'pnt_b']
  }
  for (const kind of resourceKinds) {
    const before = baseSnapshot()
    const after = baseSnapshot()
    before.resources[kind] = [{ id: ids[kind][0] }, { id: 'shared' }]
    after.resources[kind] = [{ id: ids[kind][1] }, { id: 'shared' }]
    const report = compareSnapshots(before, after)
    assert.equal(report.match, false)
    assert.equal(report.cluster.match, true)
    assert.deepEqual(report.cluster.differences, [])
    assert.deepEqual(report.resources[kind], {
      added: [ids[kind][1]],
      removed: [ids[kind][0]],
      match: false
    })
    for (const other of resourceKinds.filter(other => other !== kind)) {
      assert.deepEqual(report.resources[other], { added: [], removed: [], match: true })
    }
    assert.deepEqual(JSON.parse(JSON.stringify(report)), report)
  }
})

test('compareSnapshots compares cluster identity only', () => {
  const before = baseSnapshot()

  let after = baseSnapshot()
  after.cluster.leader = 'control-2'
  let report = compareSnapshots(before, after)
  assert.equal(report.match, false)
  assert.deepEqual(report.cluster.differences, [
    { field: 'leader', before: 'control-1', after: 'control-2' }
  ])
  assert.equal(report.resources.machines.match, true)

  after = baseSnapshot()
  after.cluster.build = 'next'
  report = compareSnapshots(before, after)
  assert.equal(report.match, false)
  assert.deepEqual(report.cluster.differences, [
    { field: 'build', before: 'fake', after: 'next' }
  ])

  after = baseSnapshot()
  after.nodes = [{ kind: 'control', name: 'control-1' }, { kind: 'worker', name: 'worker-2' }]
  report = compareSnapshots(before, after)
  assert.equal(report.match, false)
  assert.deepEqual(report.cluster.differences, [
    {
      field: 'nodes',
      before: ['control:control-1', 'worker:worker-1'],
      after: ['control:control-1', 'worker:worker-2']
    }
  ])

  const noisyBefore = baseSnapshot()
  noisyBefore.at = '2026-01-01T00:00:00.000Z'
  noisyBefore.cluster.differing = ['worker-1']
  noisyBefore.cluster.totals.memoryUsed = 10
  noisyBefore.nodes = [
    { kind: 'worker', name: 'worker-1', health: 'alive', cpus: 8, poolFree: 100 },
    { kind: 'control', name: 'control-1', health: 'alive' }
  ]
  noisyBefore.resources.machines = [{ id: 'mch_x', phase: 'running', cpus: 2 }]
  const noisyAfter = baseSnapshot()
  noisyAfter.at = '2026-02-01T00:00:00.000Z'
  noisyAfter.cluster.differing = []
  noisyAfter.cluster.totals.memoryUsed = 99
  noisyAfter.nodes = [
    { kind: 'control', name: 'control-1', health: 'dead' },
    { kind: 'worker', name: 'worker-1', health: 'dead', cpus: 1, poolFree: 0 }
  ]
  noisyAfter.resources.machines = [{ id: 'mch_x', phase: 'stopped', cpus: 4 }]
  report = compareSnapshots(noisyBefore, noisyAfter)
  assert.equal(report.match, true)
  assert.deepEqual(report.cluster, { match: true, differences: [] })
})

test('validateSnapshot rejects malformed snapshots', () => {
  validateSnapshot(baseSnapshot())
  const bad = [
    ['non-object', null],
    ['array', []],
    ['string', 'snapshot'],
    ['number', 1],
    ['version 2', { ...baseSnapshot(), version: 2 }],
    ['missing cluster', (() => { const value = baseSnapshot(); delete value.cluster; return value })()],
    ['missing resources', (() => { const value = baseSnapshot(); delete value.resources; return value })()],
    ['missing nodes', (() => { const value = baseSnapshot(); delete value.nodes; return value })()],
    ['cluster leader not string', (() => { const value = baseSnapshot(); value.cluster.leader = 42; return value })()],
    ['cluster build not string', (() => { const value = baseSnapshot(); value.cluster.build = null; return value })()],
    ['cluster totals not object', (() => { const value = baseSnapshot(); value.cluster.totals = []; return value })()],
    ['resource list not array', (() => { const value = baseSnapshot(); value.resources.machines = {}; return value })()],
    ['node without name', (() => { const value = baseSnapshot(); value.nodes = [{ kind: 'worker' }]; return value })()]
  ]
  for (const kind of resourceKinds) {
    bad.push([`${kind} entry without id`, (() => {
      const value = baseSnapshot()
      value.resources[kind] = [{ name: 'missing-id' }]
      return value
    })()])
    bad.push([`${kind} entry with empty id`, (() => {
      const value = baseSnapshot()
      value.resources[kind] = [{ id: '' }]
      return value
    })()])
    bad.push([`${kind} entry not an object`, (() => {
      const value = baseSnapshot()
      value.resources[kind] = [null]
      return value
    })()])
  }
  for (const [label, value] of bad) assert.throws(() => validateSnapshot(value), Error, label)
})

test('CLI rejects missing, unknown and malformed arguments with usage on stderr', () => {
  const secret = 'super-secret-api-key-value'
  const env = { ...process.env, VIRTAX_API: 'https://127.0.0.1:1', VIRTAX_API_KEY: secret }
  for (const args of [[], ['bogus'], ['snapshot'], ['diff', 'only-one'], ['check'], ['check', 'a', 'b'], ['snapshot', 'a', 'b']]) {
    const result = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8', env })
    assert.equal(result.status, 2, `${args.join(' ')}: ${result.stderr}`)
    assert.match(result.stderr, /Usage: node scripts\/inventory\.mjs/)
    assert.equal(result.stdout, '')
    assert.ok(!result.stderr.includes(secret))
  }
})

test('CLI diff reports JSON and exits 2 for unreadable or malformed files', t => {
  const directory = tempDirectory(t)
  const before = join(directory, 'before.json')
  const after = join(directory, 'after.json')
  const bad = join(directory, 'bad.json')
  const base = baseSnapshot()
  writeSnapshot(before, base)
  writeSnapshot(after, base)

  let result = spawnSync(process.execPath, [script, 'diff', before, after], { encoding: 'utf8' })
  assert.equal(result.status, 0, result.stderr)
  assert.equal(JSON.parse(result.stdout).match, true)

  const changed = baseSnapshot()
  changed.cluster.leader = 'control-2'
  changed.resources.networks = [{ id: 'net_new' }]
  writeSnapshot(after, changed)
  result = spawnSync(process.execPath, [script, 'diff', before, after], { encoding: 'utf8' })
  assert.equal(result.status, 1, result.stderr)
  const report = JSON.parse(result.stdout)
  assert.equal(report.match, false)
  assert.deepEqual(report.cluster.differences, [
    { field: 'leader', before: 'control-1', after: 'control-2' }
  ])
  assert.deepEqual(report.resources.networks, { added: ['net_new'], removed: [], match: false })

  const secret = 'super-secret-api-key-value'
  writeFileSync(bad, '{not json')
  result = spawnSync(process.execPath, [script, 'diff', before, bad], {
    encoding: 'utf8',
    env: { ...process.env, VIRTAX_API_KEY: secret }
  })
  assert.equal(result.status, 2)
  assert.match(result.stderr, /not valid JSON/)
  assert.ok(!result.stderr.includes(secret))

  writeFileSync(bad, JSON.stringify({ version: 2 }))
  result = spawnSync(process.execPath, [script, 'diff', before, bad], { encoding: 'utf8' })
  assert.equal(result.status, 2)
  assert.match(result.stderr, /version/)

  result = spawnSync(process.execPath, [script, 'diff', before, join(directory, 'missing.json')], { encoding: 'utf8' })
  assert.equal(result.status, 2)
  assert.match(result.stderr, /cannot read snapshot/i)
})

test('main snapshot writes a snapshot and prints counts only', async t => {
  const directory = tempDirectory(t)
  const { client, close } = await fakeCluster()
  try {
    await client.network.create({ name: 'cli-net' })
    const path = join(directory, 'snapshot.json')
    const out = []
    const errors = []
    const code = await main(['snapshot', path], {
      client,
      now: () => at,
      stdout: line => out.push(line),
      stderr: line => errors.push(line)
    })
    assert.equal(code, 0)
    assert.deepEqual(errors, [])
    assert.deepEqual(out, ['snapshot: nodes=4 machines=0 disks=0 networks=1 points=0'])
    assert.ok(!out[0].includes('control-1') && !out[0].includes('net_'))
    const saved = readSnapshot(path)
    assert.equal(saved.cluster.leader, 'control-1')
    assert.equal(saved.resources.networks.length, 1)
    assert.equal(saved.at, at.toISOString())
  } finally {
    await close()
  }
})

test('main check matches a baseline and reports differences', async t => {
  const directory = tempDirectory(t)
  const { client, close } = await fakeCluster()
  try {
    await client.network.create({ name: 'check-net' })
    const baseline = join(directory, 'baseline.json')
    writeSnapshot(baseline, await snapshot(client, at))

    const out = []
    let code = await main(['check', baseline], {
      client,
      now: () => new Date(at.getTime() + 1000),
      stdout: line => out.push(line),
      stderr: line => out.push(line)
    })
    assert.equal(code, 0)
    assert.equal(JSON.parse(out.join('\n')).match, true)

    const changed = readSnapshot(baseline)
    changed.cluster.leader = 'control-2'
    writeSnapshot(baseline, changed)
    out.length = 0
    code = await main(['check', baseline], {
      client,
      now: () => at,
      stdout: line => out.push(line),
      stderr: line => out.push(line)
    })
    assert.equal(code, 1)
    const report = JSON.parse(out.join('\n'))
    assert.equal(report.match, false)
    assert.deepEqual(report.cluster.differences, [
      { field: 'leader', before: 'control-2', after: 'control-1' }
    ])
    assert.equal((await counts(client)).networks, 1)
  } finally {
    await close()
  }
})

test('main closes a connected client in finally on success and failure', async t => {
  const directory = tempDirectory(t)
  const baseline = join(directory, 'baseline.json')
  writeSnapshot(baseline, baseSnapshot())
  let closed = 0
  const stub = {
    cluster: {
      version: async () => ({ build: 'fake', differing: [] }),
      totals: async () => ({
        workers: 0,
        machines: 0,
        cpus: 0,
        memory: 0,
        memoryUsed: 0,
        pool: 0,
        poolUsed: 0,
        byArchitecture: []
      }),
      leader: async () => ({ name: 'control-1' })
    },
    node: { list: async () => [{ kind: 'control', name: 'control-1' }, { kind: 'worker', name: 'worker-1' }] },
    machine: { list: async () => [] },
    disk: { list: async () => [] },
    network: { list: async () => [] },
    point: { list: async () => [] },
    close: async () => { closed++ }
  }

  const code = await main(['check', baseline], {
    connect: async () => stub,
    now: () => at,
    stdout: () => {},
    stderr: () => {}
  })
  assert.equal(code, 0)
  assert.equal(closed, 1)

  const failing = {
    ...stub,
    machine: { list: async () => { throw new Error('boom') } },
    close: async () => { closed++ }
  }
  const errors = []
  const failedCode = await main(['snapshot', join(directory, 'out.json')], {
    connect: async () => failing,
    now: () => at,
    stdout: () => {},
    stderr: line => errors.push(line)
  })
  assert.equal(failedCode, 2)
  assert.equal(closed, 2)
  assert.ok(errors.join('\n').includes('boom'))
})

test('writeSnapshot and readSnapshot round-trip atomically in a temporary directory', t => {
  const directory = tempDirectory(t)
  const path = join(directory, 'snapshot.json')
  const value = baseSnapshot()
  writeSnapshot(path, value)
  assert.deepEqual(readSnapshot(path), value)
  writeSnapshot(path, { ...value, at: '2026-03-04T05:06:07.000Z' })
  assert.equal(readSnapshot(path).at, '2026-03-04T05:06:07.000Z')
  assert.deepEqual(readdirSync(directory), ['snapshot.json'])
  assert.equal(JSON.parse(readFileSync(path, 'utf8')).version, 1)

  assert.throws(() => writeSnapshot(path, { version: 2 }), /version/)
  assert.equal(readSnapshot(path).version, 1)

  const bad = join(directory, 'bad.json')
  writeFileSync(bad, '{')
  assert.throws(() => readSnapshot(bad), /not valid JSON/)
  writeFileSync(bad, JSON.stringify({ version: 2 }))
  assert.throws(() => readSnapshot(bad), /version/)
  assert.throws(() => readSnapshot(join(directory, 'missing.json')), /cannot read snapshot/i)
})
