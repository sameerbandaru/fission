import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { demo, parseArgs, verify } from './demo.mjs'

test('reject missing, stale and mismatched barriers', () => {
  const a = {role: 'app', epoch: 1, generation: 1, sent: 2, received: 3}
  const db = {...a, role: 'db', sent: 3, received: 2}
  verify(a, db)
  for (const b of [undefined, a, {...db, epoch: 2}, {...db, generation: 2}, {...db, sent: 7}])
    assert.throws(() => verify(a,b))
})

test('reject invalid CLI arguments before API', () => {
  assert.throws(() => parseArgs(['--unknown']), /Unknown argument/)
  assert.throws(() => parseArgs(['--probe', '--probe']), /Duplicate argument/)
  assert.throws(() => parseArgs(['--probe', '--fail-after-db']), /cannot be combined/)
  assert.deepEqual(parseArgs(['--probe']), { fail: false, probe: true })
})

for (const fail of [false, true]) test(fail ? 'partial capture' : 'three forks', async () => {
  const { c, plane, roles, inspections } = await fakeEnvironment()
  try {
    const run = demo(c, 'docker.io/example/fission:latest', fail)
    if (fail) await assert.rejects(run, /injected partial capture/)
    else await run
    assert.equal(inspections(), fail ? 2 : 8)
    assert.equal(roles.size, fail ? 2 : 8)
    assert.equal((await c.machine.list()).length, 0)
    assert.equal((await c.point.list()).length, 0)
    assert.equal((await c.disk.list()).length, 0)
    assert.equal((await c.network.list()).length, 0)
  } finally {
    await c.close()
    await plane.close()
  }
})

const sample = { version: 1, appPid: 1, nonce: 'a'.repeat(32), backendPid: 2,
  xid: '123', tempUuid: '123e4567-e89b-42d3-a456-426614174000', balance: 900 }

test('reject invalid debits before allocation', async () => {
  for (const amount of [0, 801, -1, 1.5, null]) {
    assert.throws(() => parseArgs(['--debit', String(amount)]))
    await assert.rejects(demo(null, 'unused', false, { debit: amount }), /debit/)
  }
})

test('reject invalid registry credentials before allocation', async () => {
  for (const value of ['', '   ', 123, {}]) {
    await assert.rejects(demo(null, 'unused', false, { registryCredential: value }),
      /registryCredential must be a non-empty string/)
  }
})

test('credential for another registry fails the image pull and still cleans up', async () => {
  const env = await fakeEnvironment()
  try {
    const wrong = await env.c.registryCredential.create({
      registry: 'other.example', username: 'u', password: 'p', name: 'wrong'
    })
    await assert.rejects(
      demo(env.c, '10.45.225.97:5000/fission-guest:f17', false, { registryCredential: wrong.id }),
      /another registry/)
    assert.equal((await env.c.machine.list()).length, 0)
    assert.equal((await env.c.point.list()).length, 0)
    assert.equal((await env.c.disk.list()).length, 0)
    assert.equal((await env.c.network.list()).length, 0)
  } finally {
    await env.c.close()
    await env.plane.close()
  }
})

test('matching registry credential pulls the image and completes', async () => {
  const env = await fakeEnvironment()
  try {
    const matching = await env.c.registryCredential.create({
      registry: '10.45.225.97:5000', username: 'u', password: 'p', name: 'local'
    })
    await demo(env.c, '10.45.225.97:5000/fission-guest:f17', false, { registryCredential: matching.id })
    assert.equal(env.inspections(), 8)
    assert.equal((await env.c.machine.list()).length, 0)
    assert.equal((await env.c.point.list()).length, 0)
    assert.equal((await env.c.disk.list()).length, 0)
    assert.equal((await env.c.network.list()).length, 0)
  } finally {
    await env.c.close()
    await env.plane.close()
  }
})

test('custom debit 125 yields 875, 1000 and 675', async () => {
  const env = await fakeEnvironment({ debit: 125 })
  try {
    await demo(env.c, 'docker.io/example/fission:latest', false, parseArgs(['--debit','125']))
    assert.equal(env.inspections(), 8)
  } finally {
    await env.c.close()
    await env.plane.close()
  }
})

async function fakeEnvironment({ tamper = null, debit = 100 } = {}) {
  const roles = new Map()
  const balances = new Map()
  let db, next = 0, inspections = 0, commits = 0
  const plane = await control({exec({machine, command}) {
    const op = command[3]
    if (!roles.has(machine)) roles.set(machine, next++ % 2 ? 'app' : 'db')
    const role = roles.get(machine)
    let value = true
    if (op === 'ping') value = role
    if (op === 'listen') db = machine
    if (op === 'balance') value = balances.get(machine) ?? 1000
    if (op === 'inspect') {
      inspections++
      value = { ...sample, balance: 1000 - debit }
      if (tamper === 'missing' && inspections === 4) value = undefined
      if (tamper === 'tampered' && inspections === 4) value.nonce = 'b'.repeat(32)
    }
    if (op === 'arm') value = { role, phase: 'armed', generation: 1, epoch: 1 }
    if (op === 'seal') value = { role, generation: 1, epoch: 1, sent: 5, received: 5 }
    if (op === 'commit') { commits++; balances.set(db, 1000 - debit) }
    if (op === 'rollback') balances.set(db, 1000)
    if (op === 'extra') balances.set(db, 800 - debit)
    return {output:JSON.stringify({value})}
  }})
  const c = await connect({endpoint:'https://test.local',apiKey:'test'})
  return { plane, c, roles, inspections: () => inspections, commits: () => commits }
}

test('probe restores one child, captures pre-cleanup evidence and cleans up', async () => {
  const env = await fakeEnvironment()
  let evidence, preCleanup, cleanupOutcome
  try {
    await demo(env.c, 'docker.io/example/fission:latest', false, {
      probe: true,
      async onEvidence(value) {
        evidence = value
        preCleanup = {
          machines: (await env.c.machine.list()).length,
          networks: (await env.c.network.list()).length
        }
      },
      onCleanup(outcome) { cleanupOutcome = outcome }
    })
    assert.deepEqual(preCleanup, { machines: 4, networks: 2 })
    assert.deepEqual(cleanupOutcome, { ok: true, errors: [] })
    assert.equal(env.inspections(), 5)
    assert.equal(env.commits(), 1)
    assert.equal(env.roles.size, 4)
    assert.equal(evidence.mode, 'probe')
    const vms = [evidence.source.vms.app, evidence.source.vms.db, evidence.child.vms.app, evidence.child.vms.db]
    assert.equal(new Set(vms).size, 4)
    const disks = [evidence.source.disks.app, evidence.source.disks.db, evidence.child.disks.app, evidence.child.disks.db]
    assert.equal(new Set(disks).size, 4)
    assert.notEqual(evidence.source.network, evidence.child.network)
    assert.equal(evidence.pointMapping.app.sourceVm, evidence.source.vms.app)
    assert.equal(evidence.pointMapping.db.sourceVm, evidence.source.vms.db)
    assert.notEqual(evidence.pointMapping.app.point, evidence.pointMapping.db.point)
    assert.deepEqual(evidence.receipts, {
      app: { role: 'app', generation: 1, epoch: 1, sent: 5, received: 5 },
      db: { role: 'db', generation: 1, epoch: 1, sent: 5, received: 5 }
    })
    const proof = sample
    assert.deepEqual(evidence.proofs, {
      sourceBeforeCommit: proof,
      childBeforeCommit: proof,
      sourceAfterCommit: proof
    })
    assert.deepEqual(evidence.balances, { source: 1000, child: 900 })
    assert.deepEqual(evidence.decision, { action: 'commit', committed: true })
    assert.equal((await env.c.machine.list()).length, 0)
    assert.equal((await env.c.point.list()).length, 0)
    assert.equal((await env.c.disk.list()).length, 0)
    assert.equal((await env.c.network.list()).length, 0)
  } finally {
    await env.c.close()
    await env.plane.close()
  }
})

for (const tamper of ['missing', 'tampered']) test(`probe ${tamper} proof prevents commit and still cleans up`, async () => {
  const env = await fakeEnvironment({ tamper })
  try {
    await assert.rejects(demo(env.c, 'docker.io/example/fission:latest', false, { probe: true }))
    assert.equal(env.commits(), 0)
    assert.equal(env.roles.size, 4)
    assert.equal((await env.c.machine.list()).length, 0)
    assert.equal((await env.c.point.list()).length, 0)
    assert.equal((await env.c.disk.list()).length, 0)
    assert.equal((await env.c.network.list()).length, 0)
  } finally {
    await env.c.close()
    await env.plane.close()
  }
})
