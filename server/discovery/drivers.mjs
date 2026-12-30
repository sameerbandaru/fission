import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { randomBytes } from 'node:crypto'
import { fileURLToPath } from 'node:url'
import { connect } from 'virtax'
import { createAdapter } from '../virtax/adapter.mjs'
import { requireSameProof, verifyReceipts, planBarrierRecovery } from '../domain/coordinator.mjs'
import { validateProof } from '../domain/contracts.mjs'

const ticket = () => randomBytes(32).toString('hex')

async function barrier(rpc, group) {
  for (const [role, peer] of [['app', 'db'], ['db', 'app']]) {
    const ack = await rpc(group[role], 'arm', '1', '1', peer)
    assert.deepEqual(ack, { role, phase: 'armed', epoch: 1, generation: 1 })
  }
  const app = await rpc(group.app, 'seal', '1')
  const db = await rpc(group.db, 'seal', '1')
  verifyReceipts(app, db)
  return { app, db }
}

// Same guest messages and SQL observations in both backends.
export async function execute(rpc, group, proof, policy, schedule) {
  const check = async () => requireSameProof(await rpc(group.app, 'inspect'), proof)
  const observedProof = await check()
  for (const action of schedule.slice(0, -1)) {
    if (action === 'savepoint') assert.equal(await rpc(group.app, 'savepoint'), true)
    else if (action === 'read') await check()
    else throw Error('unknown operation')
  }
  const fault = schedule.at(-1)
  const token = ticket()
  if (fault !== 'normal') {
    assert.equal(await rpc(group.db, 'prepare', token, String(proof.backendPid)), true)
  }
  const client = await rpc(group.app, 'finish', fault, policy, group.ip, token)
  const beforeRecovery = fault === 'normal' ? null : await rpc(group.db, 'recover')
  const after = await rpc(group.db, 'observe')
  return { proof: observedProof, client, beforeRecovery, after }
}

export async function localDriver(debit) {
  const script = fileURLToPath(new URL('../../payment_local.py', import.meta.url))
  const child = spawn(process.env.FISSION_PYTHON || 'python', ['-u', script],
    { stdio: ['pipe', 'pipe', 'inherit'], windowsHide: true })
  const closed = once(child, 'close')
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]()
  async function rpc(...message) {
    child.stdin.write(JSON.stringify(message) + '\n')
    for (;;) {
      const { value, done } = await lines.next()
      if (done) throw Error('local PostgreSQL helper exited')
      if (!value.startsWith('{')) continue // pg_ctl startup progress
      const reply = JSON.parse(value)
      if (reply.error) throw Error(reply.operation + ': ' + reply.error)
      return reply.value
    }
  }
  const group = { app: 'app', db: 'db', ip: '127.0.0.1' }
  async function link() {
    const key = ticket()
    await rpc('db', 'listen', key)
    await rpc('app', 'join', group.ip, key)
    await rpc('db', 'joined')
  }
  return {
    source: 'local-postgresql',
    async run(policy, schedule) {
      await rpc('lab', 'create', debit)
      try {
        await link()
        const proof = validateProof(await rpc('app', 'inspect'))
        assert.equal(proof.balance, 1000 - debit)
        const receipts = await barrier(rpc, group)
        await link()
        const initial = await rpc('db', 'observe')
        return { initial, receipts, ...await execute(rpc, group, proof, policy, schedule) }
      } finally {
        await rpc('lab', 'close')
      }
    },
    async close() {
      child.stdin.end()
      assert.equal((await closed)[0], 0, 'local PostgreSQL cleanup failed')
    }
  }
}

export async function virtaxDriver(debit, injected) {
  const image = process.env.FISSION_PHASE5_IMAGE
  assert(image || injected, 'Set FISSION_PHASE5_IMAGE to the Phase 5 guest image')
  const client = injected ?? await connect()
  const adapter = createAdapter(client, { log: () => {} })
  const { rpc } = adapter
  const prefix = 'discovery-' + randomBytes(6).toString('hex')
  const owned = []
  const track = ({ kind, id }) => owned.push({ kind, id })
  const dispose = { network: adapter.removeNetwork, disk: adapter.removeDisk,
    vm: adapter.removeMachine, point: adapter.removePoint }
  async function cleanup(mark) {
    const failures = []
    for (const resource of owned.splice(mark).reverse()) {
      try { await dispose[resource.kind](resource.id) }
      catch { failures.push(resource) }
    }
    owned.push(...failures.reverse())
    if (failures.length) throw Error('Unresolved resources: ' + JSON.stringify(failures))
  }
  const pair = (label, points) => adapter.createPair({ label, name: prefix + '-' + label,
    image: image || 'docker.io/example/fission:phase5', debit, points,
    registryCredential: process.env.FISSION_REGISTRY_CREDENTIAL || undefined, onResource: track })
  let source, proof, baseline, receipts, serial = 0
  const points = {}
  async function confirmSource() {
    const current = requireSameProof(await adapter.inspect(source, 1000 - debit), proof)
    const ledger = await rpc(source.db, 'observe')
    assert.deepEqual(ledger, { balance: 1000, markers: [], effects: [] })
    return { proof: current, ledger }
  }
  async function close() {
    try {
      await cleanup(0)
      if (baseline) {
        const after = await adapter.inventory()
        for (const kind of Object.keys(baseline)) {
          const ids = rows => rows.map(row => row.id).sort()
          assert.deepEqual(ids(after[kind]), ids(baseline[kind]), 'inventory drift: ' + kind)
        }
      }
    } finally { await client.close() }
  }
  try {
    baseline = await adapter.inventory()
    source = await pair('source')
    proof = await adapter.inspect(source, 1000 - debit)
    try {
      receipts = await barrier(rpc, source)
      for (const role of ['db', 'app']) {
        const point = await adapter.capture(source[role], prefix + '-' + role)
        track({ kind: 'point', id: point.id })
        points[role] = await adapter.waitReady(point, { of: source[role].id })
        assert.equal(points[role].id, point.id)
      }
    } finally {
      const roles = ['db', 'app']
      const states = await Promise.all(roles.map(r => rpc(source[r], 'status')))
      const recovery = planBarrierRecovery(states, 1)
      if (recovery.action === 'relink') await adapter.link(source)
      else if (recovery.action === 'seal') {
        await rpc(source[recovery.role], 'seal', '1')
        await adapter.link(source)
      } else if (recovery.action === 'disarm') {
        for (const role of recovery.roles) await rpc(source[role], 'disarm', '1')
      } else throw Error('source barrier ambiguous')
      await confirmSource()
    }
  } catch (error) {
    await close()
    throw error
  }
  return {
    source: injected ? 'simulated' : 'live-virtax',
    async run(policy, schedule) {
      const mark = owned.length
      const lineage = { parent: source.resources, sourceBefore: proof }
      try {
        const child = await pair('trial-' + ++serial, points)
        const parent = source.resources
        const copy = child.resources
        assert.notEqual(parent.network, copy.network)
        for (const kind of ['vms', 'disks']) {
          assert.equal(new Set([...Object.values(parent[kind]), ...Object.values(copy[kind])]).size, 4)
        }
        const initial = await rpc(child.db, 'observe')
        assert.deepEqual(initial, { balance: 1000, markers: [], effects: [] })
        const observed = await execute(rpc, child, proof, policy, schedule)
        lineage.copy = copy
        return { initial, receipts, ...observed, lineage }
      } finally {
        try { lineage.sourceAfter = await confirmSource() } finally { await cleanup(mark) }
      }
    },
    close
  }
}
