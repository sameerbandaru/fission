import test from 'node:test'
import assert from 'node:assert/strict'
import {
  compareFramedCutStates,
  verifyFramedCutProof,
  verifyFramedReceipts,
  verifyFramedReleasedState,
} from './framed.mjs'

const DIGEST = 'e'.repeat(64)
const READ_HASH = 'r'.repeat(64)
const QUERY_HASH = 'c'.repeat(64)

function receipt(role, sid, phase, epoch, gen, sent, received, acked, undelivered, staged) {
  return {
    role, sessionId: sid, phase, epoch, linkGeneration: gen, generation: gen,
    sentOffset: sent, receivedOffset: received, ackedOffset: acked,
    undelivered, staged, bytesFromLocal: 100, bytesToLocal: 94,
    releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
  }
}

function fixture() {
  const held = { seq: 3, length: 6, digest: DIGEST }
  const receipts = {
    transport: 'framed', transportVersion: 1, epoch: 1,
    generations: { 'app-a': 1, 'app-b': 1 },
    endpoints: {
      'app-a': {
        app: receipt('app', 'app-a', 'sealed', 1, 1, 10, 2, 10, [], held),
        db: receipt('db', 'app-a', 'sealed', 1, 1, 3, 10, 2, [{ ...held }], null),
      },
      'app-b': {
        app: receipt('app', 'app-b', 'sealed', 1, 1, 5, 5, 5, [], null),
        db: receipt('db', 'app-b', 'sealed', 1, 1, 5, 5, 5, [], null),
      },
    },
  }
  const proof = {
    version: 2, transport: 'framed', transportVersion: 1, epoch: 1,
    blocker: {
      sessionId: 'app-a', appPid: 10, nonce: 'a'.repeat(32), backendPid: 101, xid: '501',
      tempUuid: '11111111-1111-4111-8111-111111111111', debitBalance: 900,
      readState: 'running', registeredReadHash: READ_HASH,
    },
    waiter: {
      sessionId: 'app-b', appPid: 20, nonce: 'b'.repeat(32), backendPid: 202, xid: '502',
      tempUuid: '22222222-2222-4222-8222-222222222222', queryState: 'running',
      registeredQueryHash: QUERY_HASH, registeredQueryAmount: 300, admissionClosed: true,
    },
    observerBalance: 1000,
    graph: {
      version: 1, trackedPids: [101, 202],
      sessions: {
        101: {
          pid: 101, state: 'idle in transaction', waitEventType: 'Client', waitEvent: 'ClientRead',
          backendXid: '501', blockingPids: [],
          locks: [{ locktype: 'transactionid', mode: 'ExclusiveLock', granted: true }],
        },
        202: {
          pid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
          backendXid: '502', blockingPids: [101],
          locks: [{ locktype: 'transactionid', mode: 'ShareLock', granted: false }],
        },
      },
      edges: [{ blocker: 101, waiter: 202 }],
      summary: { sessionCount: 2, edgeCount: 1, blockedPids: [202] },
    },
    identities: {
      blocker: { backendPid: 101, state: 'idle in transaction', backendXid: '501', queryHash: 'd'.repeat(64) },
      waiter: {
        backendPid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
        backendXid: '502', blockingPids: [101], queryHash: QUERY_HASH,
      },
    },
    extraWriters: { clean: true, sessions: [], locks: [] },
    expectedEdge: { blocker: 101, waiter: 202 },
    heldFrame: { sessionId: 'app-a', ...held, messageType: 'Z', txState: 'T' },
    receipts,
    delivery: { sessionId: 'app-b', messageType: 'S', frameSeq: 5 },
    errors: [],
  }
  return proof
}

test('framed verifier accepts the complete held-frame proof', () => {
  const proof = fixture()
  assert.deepEqual(verifyFramedCutProof(proof), { ok: true, errors: [], receipts: verifyFramedReceipts(proof.receipts, { phases: ['sealed'] }).summary })
})

test('framed verifier rejects missing evidence, unheld frames and changed XIDs', () => {
  assert.equal(verifyFramedCutProof(null).ok, false)
  assert.equal(verifyFramedCutProof({}).ok, false)
  const unheld = fixture()
  unheld.receipts.endpoints['app-a'].app.staged = null
  assert.equal(verifyFramedCutProof(unheld).ok, false)
  const noUndelivered = fixture()
  noUndelivered.receipts.endpoints['app-a'].db.undelivered = []
  assert.equal(verifyFramedCutProof(noUndelivered).ok, false)
  const changedXid = fixture()
  changedXid.blocker.xid = '999'
  assert.match(verifyFramedCutProof(changedXid).errors.join(' '), /XID|blocker/)
  const noMarker = fixture()
  noMarker.heldFrame = null
  assert.equal(verifyFramedCutProof(noMarker).ok, false)
  const badReceipt = fixture()
  badReceipt.receipts.endpoints['app-b'].app.ackedOffset = 4
  assert.equal(verifyFramedCutProof(badReceipt).ok, false)
})

test('framed verifier rejects duplicate releases and wrong outcomes', () => {
  const released = fixture()
  released.blocker.readState = 'done'
  released.heldFrame = null
  released.receipts.epoch = 0
  released.receipts.generations = { 'app-a': 2, 'app-b': 2 }
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) {
      const r = released.receipts.endpoints[sid][role]
      r.phase = 'open'; r.epoch = 0; r.linkGeneration = 2; r.generation = 2
      r.undelivered = []; r.staged = null
    }
  }
  const a = released.receipts.endpoints['app-a']
  a.app.receivedOffset = 3; a.app.bytesToLocal = 100; a.app.releaseCount = 1; a.app.releasedReadyT = 1
  a.db.ackedOffset = 3
  const state = { proof: released, readResult: 900, observerBalance: 1000, receipts: released.receipts }
  assert.equal(verifyFramedReleasedState(state).ok, true)

  const duplicate = JSON.parse(JSON.stringify(state))
  duplicate.receipts.endpoints['app-a'].app.releaseCount = 2
  assert.match(verifyFramedReleasedState(duplicate).errors.join(' '), /exactly once/)

  const wrongResult = { ...state, readResult: 899 }
  assert.match(verifyFramedReleasedState(wrongResult).errors.join(' '), /900/)

  const stillHeld = JSON.parse(JSON.stringify(state))
  stillHeld.receipts.endpoints['app-a'].app.staged = { seq: 3, length: 6, digest: DIGEST }
  assert.match(verifyFramedReleasedState(stillHeld).errors.join(' '), /staged frame/)

  const wrongBalance = { ...state, observerBalance: 900 }
  assert.match(verifyFramedReleasedState(wrongBalance).errors.join(' '), /1000/)
})

test('framed released verifier enforces the full cut proof and release counters', () => {
  const released = fixture()
  released.blocker.readState = 'done'
  released.heldFrame = null
  released.receipts.epoch = 0
  released.receipts.generations = { 'app-a': 2, 'app-b': 2 }
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) {
      const r = released.receipts.endpoints[sid][role]
      r.phase = 'open'; r.epoch = 0; r.linkGeneration = 2; r.generation = 2
      r.undelivered = []; r.staged = null
    }
  }
  const a = released.receipts.endpoints['app-a']
  a.app.receivedOffset = 3; a.app.bytesToLocal = 100; a.app.releaseCount = 1; a.app.releasedReadyT = 1
  a.db.ackedOffset = 3
  const base = { proof: released, readResult: 900, observerBalance: 1000, receipts: released.receipts }
  assert.equal(verifyFramedReleasedState(base).ok, true)

  const extra = JSON.parse(JSON.stringify(base))
  extra.proof.extraWriters = { clean: false, sessions: [{ pid: 303 }], locks: [] }
  assert.match(verifyFramedReleasedState(extra).errors.join(' '), /extra database clients/)

  const wrongEdge = JSON.parse(JSON.stringify(base))
  wrongEdge.proof.graph.edges = [{ blocker: 202, waiter: 101 }]
  assert.match(verifyFramedReleasedState(wrongEdge).errors.join(' '), /edges do not match/)

  const openAdmission = JSON.parse(JSON.stringify(base))
  openAdmission.proof.waiter.admissionClosed = false
  assert.match(verifyFramedReleasedState(openAdmission).errors.join(' '), /admission/)

  const wrongVersion = JSON.parse(JSON.stringify(base))
  wrongVersion.proof.version = 1
  assert.match(verifyFramedReleasedState(wrongVersion).errors.join(' '), /version/)

  const wrongTransport = JSON.parse(JSON.stringify(base))
  wrongTransport.proof.transport = 'relay'
  assert.match(verifyFramedReleasedState(wrongTransport).errors.join(' '), /transport/)

  const wrongAmount = JSON.parse(JSON.stringify(base))
  wrongAmount.proof.waiter.registeredQueryAmount = 301
  assert.match(verifyFramedReleasedState(wrongAmount).errors.join(' '), /amount/)

  const extraRelease = JSON.parse(JSON.stringify(base))
  extraRelease.receipts.endpoints['app-b'].app.releaseCount = 1
  assert.match(verifyFramedReleasedState(extraRelease).errors.join(' '), /app-b\.app releaseCount/)

  const heldAgain = JSON.parse(JSON.stringify(base))
  heldAgain.proof.heldFrame = { sessionId: 'app-a', seq: 3, length: 6, digest: DIGEST, messageType: 'Z', txState: 'T' }
  assert.match(verifyFramedReleasedState(heldAgain).errors.join(' '), /heldFrame/)

  const epochMismatch = JSON.parse(JSON.stringify(base))
  epochMismatch.receipts.epoch = 9
  assert.match(verifyFramedReleasedState(epochMismatch).errors.join(' '), /receipts\.epoch/)

  const expectedEpoch = JSON.parse(JSON.stringify(base))
  assert.match(verifyFramedReleasedState(expectedEpoch, { epoch: 5 }).errors.join(' '), /expected 5/)
})

test('compareFramedCutStates detects held frame and identity drift', () => {
  const before = fixture()
  const after = fixture()
  assert.deepEqual(compareFramedCutStates(before, after), { match: true, mismatches: [] })
  after.heldFrame.seq = 4
  after.blocker.xid = '999'
  const result = compareFramedCutStates(before, after)
  assert.equal(result.match, false)
  assert.ok(result.mismatches.some(m => m.includes('heldFrame.seq')))
  assert.ok(result.mismatches.some(m => m.includes('blocker.xid')))
})
