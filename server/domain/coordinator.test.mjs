import test from 'node:test'
import assert from 'node:assert/strict'
import {
  compareProof,
  createClock,
  expectedOutcomes,
  planBarrierRecovery,
  requireSameProof,
  verifyReceipts,
} from './coordinator.mjs'

const proof = {
  version: 1,
  appPid: 11,
  nonce: 'a'.repeat(32),
  backendPid: 22,
  xid: '123',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 900,
}

const appReceipt = { role: 'app', epoch: 1, generation: 1, sent: 2, received: 3 }
const dbReceipt = { ...appReceipt, role: 'db', sent: 3, received: 2 }

test('verifyReceipts accepts a reciprocal pair for the expected epoch and generation', () => {
  verifyReceipts(appReceipt, dbReceipt)
  const epoch2 = { role: 'app', epoch: 2, generation: 5, sent: 9, received: 4 }
  verifyReceipts(epoch2, { ...epoch2, role: 'db', sent: 4, received: 9 }, 2, 5)
})

test('verifyReceipts rejects missing, wrong-role, stale and mismatched receipts', () => {
  for (const [a, b, epoch, generation] of [
    [undefined, dbReceipt],
    [appReceipt, undefined],
    [null, dbReceipt],
    [{ ...appReceipt, role: 'db' }, dbReceipt],
    [appReceipt, { ...dbReceipt, role: 'app' }],
    [appReceipt, { ...dbReceipt, epoch: 2 }],
    [appReceipt, { ...dbReceipt, generation: 2 }],
    [appReceipt, { ...dbReceipt, sent: 7 }],
    [{ ...appReceipt, received: 7 }, dbReceipt],
    [appReceipt, dbReceipt, 2, 1],
    [appReceipt, dbReceipt, 1, 2],
    [appReceipt, dbReceipt, 0, 1],
    [appReceipt, dbReceipt, 1, 1.5],
  ]) {
    assert.throws(() => verifyReceipts(a, b, epoch, generation), Error)
  }
  for (const field of ['epoch', 'generation', 'sent', 'received']) {
    for (const bad of [0, -1, 1.5, '1', NaN, undefined, Number.MAX_SAFE_INTEGER + 1]) {
      const broken = { ...appReceipt, [field]: bad }
      assert.throws(() => verifyReceipts(broken, dbReceipt), new RegExp(field), `${field}=${String(bad)}`)
    }
  }
})

test('compareProof reports equality and mismatches in canonical order', () => {
  assert.deepEqual(compareProof(proof, { ...proof }), { equal: true, mismatches: [] })
  const changed = {
    version: 1,
    appPid: 12,
    nonce: 'b'.repeat(32),
    backendPid: 23,
    xid: '124',
    tempUuid: '123e4567-e89b-42d3-a456-426614174001',
    balance: 899,
  }
  assert.deepEqual(compareProof(proof, changed), {
    equal: false,
    mismatches: ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance'],
  })
  assert.deepEqual(compareProof(proof, { ...proof, balance: 899 }), { equal: false, mismatches: ['balance'] })
  assert.deepEqual(compareProof(proof, { ...proof, xid: '999' }), { equal: false, mismatches: ['xid'] })
  assert.deepEqual(compareProof(proof, { ...proof, backendPid: 99 }), { equal: false, mismatches: ['backendPid'] })
  assert.deepEqual(compareProof(proof, { ...proof, tempUuid: '123e4567-e89b-42d3-a456-426614174001' }), {
    equal: false,
    mismatches: ['tempUuid'],
  })
})

test('compareProof rejects invalid or missing proofs', () => {
  for (const bad of [
    undefined,
    null,
    {},
    { ...proof, version: 2 },
    { ...proof, nonce: 'short' },
    { ...proof, extra: true },
    { ...proof, balance: -1 },
  ]) {
    assert.throws(() => compareProof(proof, bad))
    assert.throws(() => compareProof(bad, proof))
  }
})

test('requireSameProof returns the first proof when equal and names mismatches when not', () => {
  assert.equal(requireSameProof(proof, { ...proof }), proof)
  assert.throws(() => requireSameProof(proof, { ...proof, nonce: 'b'.repeat(32), balance: 800 }),
    /proof mismatch: nonce, balance/)
  assert.throws(() => requireSameProof(proof, null))
})

test('expectedOutcomes computes balances for valid debits and rejects invalid ones', () => {
  assert.deepEqual(expectedOutcomes(100), {
    inside: 900,
    outcomes: { commit: 900, rollback: 1000, extra: 700 },
  })
  assert.deepEqual(expectedOutcomes(125), {
    inside: 875,
    outcomes: { commit: 875, rollback: 1000, extra: 675 },
  })
  for (const bad of [0, 801, -1, 1.5, '100', null, undefined, NaN]) {
    assert.throws(() => expectedOutcomes(bad), /debit/)
  }
})

test('planBarrierRecovery relinks sealed states for the same epoch', () => {
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 1 },
    { role: 'db', phase: 'sealed', epoch: 1 },
  ], 1), { action: 'relink' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'db', phase: 'sealed', epoch: 3 },
    { role: 'app', phase: 'sealed', epoch: 3 },
  ], 3), { action: 'relink' })
})

test('planBarrierRecovery disarms open or armed states and names armed roles', () => {
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'open', epoch: 1 },
    { role: 'db', phase: 'open', epoch: 1 },
  ], 1), { action: 'disarm', roles: [] })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'armed', epoch: 1 },
    { role: 'db', phase: 'open', epoch: 1 },
  ], 1), { action: 'disarm', roles: ['app'] })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'open', epoch: 1 },
    { role: 'db', phase: 'armed', epoch: 1 },
  ], 1), { action: 'disarm', roles: ['db'] })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'armed', epoch: 1 },
    { role: 'db', phase: 'armed', epoch: 1 },
  ], 1), { action: 'disarm', roles: ['app', 'db'] })
})

test('planBarrierRecovery seals the armed peer when one role is already sealed for the epoch', () => {
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 2 },
    { role: 'db', phase: 'armed', epoch: 2 },
  ], 2), { action: 'seal', role: 'db' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'armed', epoch: 2 },
    { role: 'db', phase: 'sealed', epoch: 2 },
  ], 2), { action: 'seal', role: 'app' })
  // A stale epoch on either side is not a safe completion.
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 1 },
    { role: 'db', phase: 'armed', epoch: 2 },
  ], 2), { action: 'blocked' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 2 },
    { role: 'db', phase: 'armed', epoch: 1 },
  ], 2), { action: 'blocked' })
})

test('planBarrierRecovery blocks mixed, failed, stale or malformed states', () => {
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 1 },
    { role: 'db', phase: 'open', epoch: 1 },
  ], 1), { action: 'blocked' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'failed', epoch: 1 },
    { role: 'db', phase: 'open', epoch: 1 },
  ], 1), { action: 'blocked' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'sealed', epoch: 2 },
    { role: 'db', phase: 'sealed', epoch: 1 },
  ], 1), { action: 'blocked' })
  assert.deepEqual(planBarrierRecovery([
    { role: 'app', phase: 'armed', epoch: 1 },
    { role: 'db', phase: 'failed', epoch: 1 },
  ], 1), { action: 'blocked' })
  for (const bad of [
    undefined,
    null,
    {},
    [{ role: 'app', phase: 'open', epoch: 1 }],
    [
      { role: 'app', phase: 'open', epoch: 1 },
      { role: 'db', phase: 'open', epoch: 1 },
      { role: 'app', phase: 'open', epoch: 1 },
    ],
    [
      { role: 'app', phase: 'open', epoch: 1 },
      { role: 'app', phase: 'open', epoch: 1 },
    ],
    [
      { role: 'worker', phase: 'open', epoch: 1 },
      { role: 'db', phase: 'open', epoch: 1 },
    ],
    [
      { role: 'app', phase: 1, epoch: 1 },
      { role: 'db', phase: 'open', epoch: 1 },
    ],
    [
      { role: 'app', phase: 'open', epoch: 1.5 },
      { role: 'db', phase: 'open', epoch: 1 },
    ],
    [
      { role: 'app', phase: 'open', epoch: '1' },
      { role: 'db', phase: 'open', epoch: 1 },
    ],
    [null, { role: 'db', phase: 'open', epoch: 1 }],
  ]) {
    assert.throws(() => planBarrierRecovery(bad, 1), Error)
  }
})

test('createClock reads an injected sequence and measures elapsed time', () => {
  const values = [100, 130, 200]
  const clock = createClock(() => values.shift())
  assert.equal(clock.now(), 100)
  assert.equal(clock.now(), 130)
  assert.equal(clock.elapsed(150), 50)
  assert.deepEqual(values, [])
})

test('createClock tracks a mutable injected clock', () => {
  let time = 5
  const clock = createClock(() => time)
  assert.equal(clock.now(), 5)
  time = 12
  assert.equal(clock.elapsed(5), 7)
  assert.equal(clock.elapsed(12), 0)
})

test('createClock validates now and elapsed inputs', () => {
  for (const bad of ['now', 5, null, {}, []]) {
    assert.throws(() => createClock(bad), /now must be a function/)
  }
  for (const bad of [() => NaN, () => Infinity, () => '5', () => undefined, () => null]) {
    assert.throws(() => createClock(bad), /finite/)
  }
  const clock = createClock(() => 100)
  for (const bad of [NaN, Infinity, -Infinity, '5', undefined, null]) {
    assert.throws(() => clock.elapsed(bad), /finite/)
  }
  assert.ok(Math.abs(createClock().now() - Date.now()) < 1000)
})
