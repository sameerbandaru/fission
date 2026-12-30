import test from 'node:test'
import assert from 'node:assert/strict'
import {
  compareContentionStates,
  sanitizeContentionProof,
  verifyContentionProof,
  verifyDeliveryBaseline,
} from './contention.mjs'

function snap(generation = 1, sent = 608, received = 897) {
  return { role: 'app', phase: 'open', epoch: 0, generation, sent, received }
}

function dbsnap(generation = 1, sent = 897, received = 608) {
  return { role: 'db', phase: 'open', epoch: 0, generation, sent, received }
}

function baseline() {
  const sessions = {
    'app-a': {
      app: { ...snap(1, 500, 700), role: 'app' },
      db: { ...dbsnap(1, 700, 500), role: 'db' },
    },
    'app-b': {
      app: { ...snap(1, 608, 897), role: 'app' },
      db: { ...dbsnap(1, 897, 608), role: 'db' },
    },
  }
  return {
    marker: {
      sessionId: 'app-b', generation: 1, appTxOffset: 608, sent: 608, received: 897,
      messageType: 'S',
    },
    sessions,
  }
}

function proof() {
  const base = baseline()
  return {
    version: 1,
    ok: true,
    errors: [],
    blocker: {
      sessionId: 'app-a', appPid: 10, nonce: 'a'.repeat(32), backendPid: 101,
      xid: '501', tempUuid: '11111111-1111-4111-8111-111111111111',
      queryState: 'done', insideBalance: 900, registeredQueryHash: null,
    },
    waiter: {
      sessionId: 'app-b', appPid: 20, nonce: 'b'.repeat(32), backendPid: 202,
      xid: '502', tempUuid: '22222222-2222-4222-8222-222222222222',
      queryState: 'running', registeredQueryHash: 'c'.repeat(64),
      registeredQueryAmount: 300, admissionClosed: true,
    },
    observerBalance: 1000,
    delivery: {
      marker: base.marker,
      baseline: base.sessions,
      current: JSON.parse(JSON.stringify(base.sessions)),
      unchanged: true,
    },
    graph: {
      version: 1,
      trackedPids: [101, 202],
      sessions: {
        101: {
          pid: 101, state: 'idle in transaction', waitEventType: 'Client',
          waitEvent: 'ClientRead', backendXid: '501', blockingPids: [],
          query: 'UPDATE account SET balance = balance - $1 WHERE id = 1 RETURNING balance',
          locks: [{ locktype: 'transactionid', mode: 'ExclusiveLock', granted: true }],
        },
        202: {
          pid: 202, state: 'active', waitEventType: 'Lock', waitEvent: 'transactionid',
          backendXid: '502', blockingPids: [101],
          query: 'UPDATE account SET balance = balance - $1 WHERE id = 1 RETURNING balance',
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
        backendXid: '502', blockingPids: [101], queryHash: 'c'.repeat(64),
      },
    },
    extraWriters: { clean: true, sessions: [], locks: [] },
    expectedEdge: { blocker: 101, waiter: 202 },
  }
}

const EXPECTED = {
  blockerSession: 'app-a',
  waiterSession: 'app-b',
  blockerBackendPid: 101,
  waiterBackendPid: 202,
  blockerXid: '501',
  waiterXid: '502',
  blockerAppPid: 10,
  waiterAppPid: 20,
  registeredQueryHash: 'c'.repeat(64),
  waiterDebit: 300,
  openingBalance: 1000,
  blockerInsideBalance: 900,
}

test('verifyContentionProof accepts a complete proof', () => {
  const result = verifyContentionProof(proof(), EXPECTED)
  assert.deepEqual(result, { ok: true, errors: [] })
})

test('verifyContentionProof rejects missing or changed delivery marker and later traffic', () => {
  const missing = proof()
  missing.delivery.marker = null
  assert.equal(verifyContentionProof(missing, EXPECTED).ok, false)

  const changed = proof()
  changed.delivery.marker.appTxOffset = 607
  assert.match(verifyContentionProof(changed, EXPECTED).errors.join(' '), /appTxOffset/)

  const later = proof()
  later.delivery.current['app-a'].app.sent += 5
  assert.match(verifyContentionProof(later, EXPECTED).errors.join(' '), /traffic after delivery/)

  const moved = proof()
  moved.delivery.current['app-b'].db.received += 1
  assert.equal(verifyContentionProof(moved, EXPECTED).ok, false)
})

test('verifyContentionProof rejects missing or changed edge, wrong blocker and XID mismatch', () => {
  const noEdge = proof()
  noEdge.graph.edges = []
  noEdge.graph.summary.edgeCount = 0
  noEdge.graph.summary.blockedPids = []
  assert.equal(verifyContentionProof(noEdge, EXPECTED).ok, false)

  const wrongBlocker = proof()
  wrongBlocker.graph.sessions[202].blockingPids = [999]
  wrongBlocker.graph.edges = [{ blocker: 999, waiter: 202 }]
  assert.match(verifyContentionProof(wrongBlocker, EXPECTED).errors.join(' '), /edges/)

  const changedXid = proof()
  changedXid.blocker.xid = '999'
  assert.match(verifyContentionProof(changedXid, EXPECTED).errors.join(' '), /blockerXid|XID/)

  const wrongQuery = proof()
  wrongQuery.identities.waiter.queryHash = 'e'.repeat(64)
  assert.match(verifyContentionProof(wrongQuery, EXPECTED).errors.join(' '), /registered update/)
})

test('verifyContentionProof rejects extra writers and incomplete identities', () => {
  const extra = proof()
  extra.extraWriters = {
    clean: false,
    sessions: [{ pid: 303, state: 'idle in transaction', backendXid: '503', queryHash: 'f'.repeat(64) }],
    locks: [],
  }
  assert.match(verifyContentionProof(extra, EXPECTED).errors.join(' '), /extra database clients/)

  const noPid = proof()
  noPid.waiter.backendPid = null
  assert.equal(verifyContentionProof(noPid, EXPECTED).ok, false)

  const notClosed = proof()
  notClosed.waiter.admissionClosed = false
  assert.match(verifyContentionProof(notClosed, EXPECTED).errors.join(' '), /admission/)
})

test('verifyDeliveryBaseline rejects non-reciprocal and incomplete snapshots', () => {
  const base = baseline()
  assert.deepEqual(verifyDeliveryBaseline(base), { ok: true, errors: [] })

  const bad = baseline()
  bad.sessions['app-a'].db.received = 501
  assert.equal(verifyDeliveryBaseline(bad).ok, false)

  const missing = baseline()
  delete missing.marker
  assert.deepEqual(verifyDeliveryBaseline(missing).errors, ['delivery marker missing'])
})

test('compareContentionStates detects identity and graph drift', () => {
  const before = proof()
  const after = proof()
  assert.deepEqual(compareContentionStates(before, after), { match: true, mismatches: [] })

  after.waiter.xid = '777'
  after.expectedEdge.blocker = 999
  const result = compareContentionStates(before, after)
  assert.equal(result.match, false)
  assert.ok(result.mismatches.some(m => m.includes('waiter.xid')))
  assert.ok(result.mismatches.some(m => m.includes('expected wait edge')))
})

test('sanitizeContentionProof removes raw query text', () => {
  const clean = sanitizeContentionProof(proof())
  for (const session of Object.values(clean.graph.sessions)) {
    assert.equal(session.query, undefined)
  }
  assert.equal(clean.graph.edges.length, 1)
})
