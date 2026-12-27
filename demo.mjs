import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { pathToFileURL } from 'node:url'
import { connect } from 'virtax'
import { validateDebit } from './server/domain/contracts.mjs'
import {
  expectedOutcomes,
  planBarrierRecovery,
  requireSameProof,
  verifyReceipts,
} from './server/domain/coordinator.mjs'
import { createAdapter } from './server/virtax/adapter.mjs'

const roles = ['db', 'app']

export function verify(a, b, epoch = 1, generation = 1) {
  verifyReceipts(a, b, epoch, generation)
}

export function parseArgs(argv) {
  const options = { fail: false, probe: false }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--debit') {
      if ('debit' in options) throw Error('Duplicate argument: --debit')
      const raw = argv[++i]
      if (!/^[1-9]\d*$/.test(raw)) throw Error('Expected integer after --debit')
      options.debit = validateDebit(Number(raw))
      continue
    }
    if (arg === '--fail-after-db') {
      if (options.fail) throw Error('Duplicate argument: ' + arg)
      options.fail = true
    } else if (arg === '--probe') {
      if (options.probe) throw Error('Duplicate argument: ' + arg)
      options.probe = true
    } else {
      throw Error('Unknown argument: ' + arg)
    }
  }
  if (options.fail && options.probe) throw Error('--probe cannot be combined with --fail-after-db')
  return options
}

export async function demo(c, image, fail = false, options = {}) {
  if (options === null || typeof options !== 'object') throw Error('options must be an object')
  if (typeof fail !== 'boolean') throw Error('fail must be boolean')
  if (options.probe !== undefined && typeof options.probe !== 'boolean') throw Error('options.probe must be boolean')
  if (options.onEvidence !== undefined && typeof options.onEvidence !== 'function') throw Error('options.onEvidence must be a function')
  if (options.onCleanup !== undefined && typeof options.onCleanup !== 'function') throw Error('options.onCleanup must be a function')
  if (options.now !== undefined && typeof options.now !== 'function') throw Error('options.now must be a function')
  if (options.sleep !== undefined && typeof options.sleep !== 'function') throw Error('options.sleep must be a function')
  if (options.registryCredential !== undefined &&
    (typeof options.registryCredential !== 'string' || !options.registryCredential.trim())) {
    throw Error('registryCredential must be a non-empty string')
  }
  const registryCredential = options.registryCredential?.trim()
  const probe = options.probe === true
  const debit = validateDebit(options.debit === undefined ? 100 : options.debit)
  const { inside, outcomes } = expectedOutcomes(debit)
  if (probe && fail) throw Error('probe mode cannot be combined with fail')

  const prefix = 'fission-' + randomBytes(4).toString('hex')
  const cleanup = []
  const adapter = createAdapter(c, { now: options.now, sleep: options.sleep, log: console.log })
  function onResource({ kind, id }) {
    if (kind === 'network') cleanup.push(() => adapter.removeNetwork(id))
    else if (kind === 'disk') cleanup.push(() => adapter.removeDisk(id))
    else if (kind === 'vm') cleanup.push(() => adapter.removeMachine(id))
    else if (kind === 'point') cleanup.push(() => adapter.removePoint(id))
  }
  async function pair(label, points) {
    return adapter.createPair({
      label,
      name: prefix + '-' + label,
      image,
      debit,
      registryCredential,
      points,
      onResource,
    })
  }
  try {
    const source = await pair('source')
    const proof = await adapter.inspect(source, inside)
    console.log('Open transaction', proof)
    const start = adapter.clock.now()
    let app, db
    const epoch = 1 // This disposable demo performs one capture per fresh source.
    const points = {}
    try {
      for (const [role, peer] of [['app', 'db'], ['db', 'app']]) {
        const ack = await adapter.rpc(source[role], 'arm', String(epoch), '1', peer)
        assert.deepEqual(ack, { role, phase: 'armed', epoch, generation: 1 })
      }
      app = await adapter.rpc(source.app, 'seal', String(epoch))
      db = await adapter.rpc(source.db, 'seal', String(epoch))
      verify(app, db)
      for (const role of roles) {
        if (fail && role === 'app') throw Error('injected partial capture')
        const p = await adapter.capture(source[role], prefix + '-' + role)
        onResource({ kind: 'point', id: p.id })
        console.log('Captured', role, p.id)
        const ready = await adapter.waitReady(p, { of: source[role].id })
        points[role] = ready
      }
    } finally {
      if (app && db) {
        await adapter.link(source)
      } else {
        const states = await Promise.all(roles.map(role => adapter.rpc(source[role], 'status')))
        const recovery = planBarrierRecovery(states, epoch)
        if (recovery.action === 'relink') {
          await adapter.link(source)
        } else if (recovery.action === 'disarm') {
          for (const role of recovery.roles) await adapter.rpc(source[role], 'disarm', String(epoch))
        } else {
          throw Error('Cannot prove source recovery after an incomplete barrier')
        }
      }
      requireSameProof(await adapter.inspect(source, inside), proof)
      console.log('Source resumed', adapter.clock.elapsed(start), 'ms')
    }
    console.log('Group ready', app, db, points.app.id, points.db.id)
    if (probe) {
      const child = await pair('probe', points)
      const allVms = [...roles.map(role => source.resources.vms[role]), ...roles.map(role => child.resources.vms[role])]
      assert.equal(new Set(allVms).size, allVms.length, 'VM ids must be distinct')
      const allDisks = [...roles.map(role => source.resources.disks[role]), ...roles.map(role => child.resources.disks[role])]
      assert.equal(new Set(allDisks).size, allDisks.length, 'writable disks must be distinct')
      assert.notEqual(source.resources.network, child.resources.network, 'networks must be distinct')
      assert.notEqual(points.app.id, points.db.id, 'point ids must be distinct')
      for (const role of roles) {
        assert.equal(points[role].of, source.resources.vms[role], 'point must map to source VM')
        assert.equal(child.resources.points[role], points[role].id, 'child must restore mapped point')
      }
      const sourceBeforeCommit = requireSameProof(await adapter.inspect(source, inside), proof)
      const childBeforeCommit = requireSameProof(await adapter.inspect(child, inside), proof)
      assert.equal(await adapter.decide(child, 'commit'), true)
      const sourceAfterCommit = requireSameProof(await adapter.inspect(source, inside), proof)
      const sourceBalance = await adapter.balance(source)
      const childBalance = await adapter.balance(child)
      assert.equal(sourceBalance, 1000)
      assert.equal(childBalance, inside)
      const evidence = {
        mode: 'probe', run: prefix, debit,
        source: {
          network: source.resources.network,
          vms: { ...source.resources.vms },
          disks: { ...source.resources.disks }
        },
        child: {
          network: child.resources.network,
          vms: { ...child.resources.vms },
          disks: { ...child.resources.disks }
        },
        pointMapping: {
          app: { point: points.app.id, sourceVm: points.app.of },
          db: { point: points.db.id, sourceVm: points.db.of }
        },
        receipts: { app, db },
        proofs: { sourceBeforeCommit, childBeforeCommit, sourceAfterCommit },
        balances: { source: sourceBalance, child: childBalance },
        decision: { action: 'commit', committed: true }
      }
      if (options.onEvidence) await options.onEvidence(evidence)
      console.log('PASS probe commit', childBalance)
    } else {
      const results = []
      for (const [action, expected] of [['commit', outcomes.commit], ['rollback', outcomes.rollback], ['extra', outcomes.extra]]) {
        const branch = await pair(action, points)
        requireSameProof(await adapter.inspect(branch, inside), proof)
        assert.equal(await adapter.decide(branch, action), true)
        results.push({ branch, expected })
        for (const r of results) assert.equal(await adapter.balance(r.branch), r.expected)
        requireSameProof(await adapter.inspect(source, inside), proof)
        console.log('PASS', action, expected)
      }
    }
  } finally {
    const errors = []
    for (const dispose of cleanup.reverse()) {
      try { await dispose() } catch (e) { errors.push(e) }
    }
    const cleanupOutcome = { ok: errors.length === 0, errors: errors.map(() => 'resource removal failed') }
    if (options.onCleanup) {
      try { await options.onCleanup(cleanupOutcome) } catch (e) { errors.push(e) }
    }
    if (errors.length) throw new AggregateError(errors, 'Inspect remaining resources for ' + prefix)
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { fail, probe, debit } = parseArgs(process.argv.slice(2))
  assert(process.env.FISSION_IMAGE, 'Set FISSION_IMAGE to the guest OCI reference')
  const client = await connect()
  try {
    const options = { probe, debit }
    const registryCredential = process.env.FISSION_REGISTRY_CREDENTIAL?.trim()
    if (registryCredential) options.registryCredential = registryCredential
    if (probe) {
      options.onEvidence = evidence => console.log('PROOF ' + JSON.stringify(evidence))
      options.onCleanup = outcome => console.log('CLEANUP ' + JSON.stringify(outcome))
    }
    await demo(client, process.env.FISSION_IMAGE, fail, options)
  } finally { await client.close() }
}
