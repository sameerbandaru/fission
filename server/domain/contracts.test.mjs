import test from 'node:test';
import assert from 'node:assert/strict';
import {
  validateCommand,
  validateDebit,
  validateEvent,
  validateProof,
  validateRun,
} from './contracts.mjs';

const proof = {
  version: 1,
  appPid: 4101,
  nonce: '0123456789abcdef0123456789abcdef',
  backendPid: 5102,
  xid: '4242',
  tempUuid: '3f2c1a9e-8b7d-4c6e-9f10-2a3b4c5d6e7f',
  balance: 900,
};

const run = {
  version: 1,
  id: 'r7',
  revision: 4,
  phase: 'sealed',
  imageDigest: 'sha256:abc123',
  clusterId: 'cluster-1',
  source: { app: 'vm-app', db: 'vm-db' },
  nextEpoch: 3,
  openingAmount: 1000,
  debit: 100,
};

const event = {
  version: 1,
  run: 'r7',
  seq: 18,
  op: 'op4',
  at: '2026-12-28T11:12:13Z',
  type: 'participant.sealed',
  data: { role: 'app', epoch: 2, generation: 4, tx: 477, rx: 892 },
};

function command(type, payload = {}) {
  return {
    version: 1,
    requestId: 'req-1',
    runId: 'r7',
    expectedRevision: 4,
    type,
    ...payload,
  };
}

function without(object, key) {
  const copy = { ...object };
  delete copy[key];
  return copy;
}

test('valid contracts roundtrip unchanged', () => {
  assert.equal(validateProof(proof), proof);
  assert.equal(validateRun(run), run);
  assert.equal(validateEvent(event), event);
  assert.equal(validateDebit(100), 100);
  assert.equal(validateDebit(800), 800);
  const commands = [
    command('capture', { name: 'pre-cut' }),
    command('fork', { checkpointId: 'cp-1', count: 2 }),
    command('decision', { branchId: 'b1', decision: 'rollback' }),
    command('destroy', { confirm: 'r7' }),
    command('reconcile'),
  ];
  for (const value of commands) {
    assert.equal(validateCommand(value), value);
  }
});

test('rejects unknown fields and non-v1 versions', () => {
  assert.throws(() => validateProof({ ...proof, extra: true }), TypeError);
  assert.throws(() => validateRun({ ...run, version: 2 }), TypeError);
  assert.throws(() => validateRun({ ...run, version: '1' }), TypeError);
  assert.throws(() => validateEvent({ ...event, extra: true }), TypeError);
  assert.throws(() => validateCommand(command('captures', { name: 'x' })), TypeError);
});

test('rejects malformed amounts', () => {
  for (const amount of [-1, 0, 1.5, 801, 1001, '100', NaN, Infinity]) {
    assert.throws(() => validateDebit(amount), TypeError);
  }
  assert.throws(() => validateRun({ ...run, openingAmount: 999 }), TypeError);
  assert.throws(() => validateProof({ ...proof, balance: 1001 }), TypeError);
});

test('rejects malformed nonce, xid and UUID values', () => {
  assert.throws(() => validateProof({ ...proof, nonce: proof.nonce.toUpperCase() }), TypeError);
  assert.throws(() => validateProof({ ...proof, nonce: 123 }), TypeError);
  assert.throws(() => validateProof({ ...proof, xid: 4242 }), TypeError);
  assert.throws(() => validateProof({ ...proof, xid: '042' }), TypeError);
  assert.throws(() => validateProof({ ...proof, tempUuid: 123 }), TypeError);
});

test('rejects missing fields', () => {
  assert.throws(() => validateProof(without(proof, 'appPid')), TypeError);
  assert.throws(() => validateRun(without(run, 'clusterId')), TypeError);
  assert.throws(() => validateEvent({ ...event, data: without(event.data, 'tx') }), TypeError);
  assert.throws(
    () => validateCommand(without(command('capture', { name: 'x' }), 'expectedRevision')),
    TypeError,
  );
});

test('rejects invalid decisions, fork counts and destroy confirmation', () => {
  assert.throws(
    () => validateCommand(command('decision', { branchId: 'b1', decision: 'abort' })),
    TypeError,
  );
  assert.throws(() => validateCommand(command('fork', { checkpointId: 'cp-1', count: 4 })), TypeError);
  assert.throws(() => validateCommand(command('destroy', { confirm: 'r8' })), TypeError);
});

test('rejects unrecognized participant roles', () => {
  assert.throws(() => validateEvent({ ...event, data: { ...event.data, role: 'worker' } }), TypeError);
  assert.throws(() => validateEvent({ ...event, data: { ...event.data, role: 'APP' } }), TypeError);
});
