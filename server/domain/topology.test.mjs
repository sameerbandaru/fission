import test from 'node:test'
import assert from 'node:assert/strict'
import {
  createSessionRegistry,
  normalizeV1Topology,
  validateMultiTopology,
  verifyMultiSessionReceipts,
} from './topology.mjs'

function contentionTopology() {
  return {
    version: 2,
    network: { id: 'net-src', egress: false },
    participants: [
      { id: 'app-a', role: 'app', vmId: 'vm-a', diskId: 'disk-a' },
      { id: 'app-b', role: 'app', vmId: 'vm-b', diskId: 'disk-b' },
      { id: 'db', role: 'db', vmId: 'vm-db', diskId: 'disk-db', ip: '10.0.0.2' },
    ],
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
  }
}

test('validateMultiTopology accepts two app participants and one db', () => {
  const topo = contentionTopology()
  assert.equal(validateMultiTopology(topo), topo)
})

test('validateMultiTopology rejects egress, reused disk, reused vm, missing session', () => {
  const egress = contentionTopology()
  egress.network.egress = true
  assert.throws(() => validateMultiTopology(egress), /egress/)

  const reusedDisk = contentionTopology()
  reusedDisk.participants[1].diskId = 'disk-a'
  assert.throws(() => validateMultiTopology(reusedDisk), /reused diskId/)

  const reusedVm = contentionTopology()
  reusedVm.participants[2].vmId = 'vm-a'
  assert.throws(() => validateMultiTopology(reusedVm), /reused vmId/)

  const missingSession = contentionTopology()
  missingSession.sessions.pop()
  assert.throws(() => validateMultiTopology(missingSession), /one entry per app/)

  const twoDbs = contentionTopology()
  twoDbs.participants.push({ id: 'db-2', role: 'db', vmId: 'vm-db2', diskId: 'disk-db2' })
  assert.throws(() => validateMultiTopology(twoDbs), /exactly 1 db/)
})

test('normalizeV1Topology converts single-pair v1 topology to v2', () => {
  const v2 = normalizeV1Topology({
    network: 'net-1',
    vms: { app: 'vm-app', db: 'vm-db' },
    disks: { app: 'disk-app', db: 'disk-db' },
    ip: '10.0.0.5',
  })
  assert.equal(v2.version, 2)
  assert.equal(v2.sessions.length, 1)
  assert.equal(v2.participants.length, 2)
})

test('session registry enforces independent monotonic generations and epochs', () => {
  const reg = createSessionRegistry(contentionTopology())
  reg.attach('app-a', 1)
  reg.attach('app-b', 1)
  reg.arm('app-a', 1)
  reg.arm('app-b', 1)
  reg.seal('app-a', 1)
  assert.equal(reg.get('app-a').phase, 'sealed')
  assert.equal(reg.get('app-b').phase, 'armed')
  assert.throws(() => reg.attach('app-a', 1), /must increase/)
  reg.attach('app-a', 2)
  assert.throws(() => reg.arm('app-a', 1), /already consumed/)
  reg.disarm('app-b', 1)
  assert.equal(reg.get('app-b').phase, 'open')
})

test('verifyMultiSessionReceipts checks reciprocity and exact session coverage', () => {
  const ok = verifyMultiSessionReceipts(
    2,
    ['app-a', 'app-b'],
    {
      'app-a': { role: 'app', epoch: 2, generation: 1, sent: 120, received: 240 },
      'app-b': { role: 'app', epoch: 2, generation: 2, sent: 80, received: 40 },
    },
    {
      'app-a': { role: 'db', epoch: 2, generation: 1, sent: 240, received: 120 },
      'app-b': { role: 'db', epoch: 2, generation: 2, sent: 40, received: 80 },
    },
  )
  assert.deepEqual(ok['app-a'], { epoch: 2, generation: 1, appToDb: 120, dbToApp: 240 })
  assert.deepEqual(ok['app-b'], { epoch: 2, generation: 2, appToDb: 80, dbToApp: 40 })

  // Missing session
  assert.throws(
    () => verifyMultiSessionReceipts(
      2,
      ['app-a', 'app-b'],
      { 'app-a': { role: 'app', epoch: 2, generation: 1, sent: 120, received: 240 } },
      {
        'app-a': { role: 'db', epoch: 2, generation: 1, sent: 240, received: 120 },
        'app-b': { role: 'db', epoch: 2, generation: 2, sent: 40, received: 80 },
      },
    ),
    /missing receipt/,
  )

  // Asymmetric bytes
  assert.throws(
    () => verifyMultiSessionReceipts(
      2,
      ['app-a'],
      { 'app-a': { role: 'app', epoch: 2, generation: 1, sent: 121, received: 240 } },
      { 'app-a': { role: 'db', epoch: 2, generation: 1, sent: 240, received: 120 } },
    ),
    /unmatched stream offsets/,
  )

  // Unexpected extra session
  assert.throws(
    () => verifyMultiSessionReceipts(
      2,
      ['app-a'],
      {
        'app-a': { role: 'app', epoch: 2, generation: 1, sent: 120, received: 240 },
        'app-c': { role: 'app', epoch: 2, generation: 1, sent: 10, received: 10 },
      },
      { 'app-a': { role: 'db', epoch: 2, generation: 1, sent: 240, received: 120 } },
    ),
    /unexpected session/,
  )
})
