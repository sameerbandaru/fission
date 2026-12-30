import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import {
  openStore,
  SCHEMA_VERSION,
  WriterLockedError,
  ReadOnlyError,
  RevisionConflictError,
  RequestConflictError,
  NotFoundError,
  ImmutableError,
  ValidationError,
} from './store.mjs'

const STORE_URL = new URL('./store.mjs', import.meta.url).href

const EXPECTED_TABLES = [
  'schema_migrations',
  'runs',
  'operations',
  'resources',
  'checkpoints',
  'branches',
  'branch_steps',
  'events',
  'outbox',
  'writer_lock',
]

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), 'fission-store-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  return dir
}

function tempPath(t) {
  return join(tempDir(t), 'store.sqlite')
}

function makeClock(start = '2026-12-26T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

function openTest(path, extra = {}) {
  return openStore(path, { now: makeClock(), ...extra })
}

const RUN = {
  id: 'run-1',
  imageDigest: 'sha256:abc123',
  clusterId: 'cluster-1',
  source: { app: 'vm-app', db: 'vm-db' },
  debit: 100,
}

function capture(requestId, expectedRevision, name = 'p1') {
  return { requestId, runId: 'run-1', expectedRevision, type: 'capture', name }
}

// ---------------------------------------------------------------------------
// Migrations and options
// ---------------------------------------------------------------------------

test('migrations: fresh database reports latest schema version, creates tables, and reopening does not duplicate', (t) => {
  const path = tempPath(t)
  const store = openTest(path)
  assert.equal(SCHEMA_VERSION, 4)
  assert.equal(store.schemaVersion(), SCHEMA_VERSION)
  store.close()

  const raw = new DatabaseSync(path)
  const tables = raw
    .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
    .all()
    .map(row => row.name)
  for (const name of EXPECTED_TABLES) {
    assert.ok(tables.includes(name), `expected table ${name}`)
  }
  assert.equal(raw.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
  assert.equal(Number(raw.prepare('SELECT COUNT(*) AS n FROM schema_migrations').get().n), SCHEMA_VERSION)
  raw.close()

  const reopened = openTest(path)
  assert.equal(reopened.schemaVersion(), SCHEMA_VERSION)
  reopened.close()

  const rawAgain = new DatabaseSync(path)
  assert.equal(Number(rawAgain.prepare('SELECT COUNT(*) AS n FROM schema_migrations').get().n), SCHEMA_VERSION)
  rawAgain.close()
})

test('openStore validates options before opening the database', (t) => {
  const path = tempPath(t)
  const invalid = [
    () => openStore(42),
    () => openStore(''),
    () => openStore(path, null),
    () => openStore(path, { writer: 'yes' }),
    () => openStore(path, { now: 123 }),
    () => openStore(path, { ownerId: '' }),
    () => openStore(path, { hooks: { beforeCommit: 'nope' } }),
    () => openStore(path, { hooks: { afterCommit: 7 } }),
    () => openStore(path, { hooks: [] }),
  ]
  for (const call of invalid) {
    assert.throws(call, error => error instanceof ValidationError && error.code === 'invalid')
  }
})

test('in-memory store skips the writer lock and works end to end', () => {
  const store = openStore(':memory:', { now: makeClock() })
  store.createRun(RUN)
  const accepted = store.submitCommand(capture('req-1', 0))
  assert.equal(accepted.run.revision, 1)
  assert.equal(store.events('run-1').length, 2)
  assert.equal(store.pendingOutbox().length, 1)
  store.close()
  store.close()
})

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

test('createRun validates input without side effects', (t) => {
  const store = openTest(tempPath(t))
  const bad = [
    { ...RUN, debit: 0 },
    { ...RUN, debit: 801 },
    { ...RUN, debit: 100.5 },
    { ...RUN, debit: '100' },
    { ...RUN, source: { app: 'vm', db: 'vm' } },
    { ...RUN, openingAmount: 999 },
    { ...RUN, openingAmount: 2000 },
    { ...RUN, id: '' },
    { ...RUN, imageDigest: '  ' },
    { ...RUN, clusterId: null },
    { ...RUN, source: { app: 'vm', db: '' } },
  ]
  for (const input of bad) {
    assert.throws(
      () => store.createRun(input),
      error => error instanceof ValidationError && error.code === 'invalid',
      JSON.stringify(input),
    )
  }
  assert.throws(() => store.createRun(null), ValidationError)
  assert.throws(() => store.getRun('run-1'), error => error instanceof NotFoundError && error.code === 'not-found')
  assert.throws(() => store.events('run-1'), NotFoundError)
  store.close()
})

test('createRun persists defaults and emits the first event', (t) => {
  const store = openTest(tempPath(t))
  const run = store.createRun(RUN)
  assert.deepEqual(run, {
    id: 'run-1',
    revision: 0,
    phase: 'source',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'vm-app', db: 'vm-db' },
    nextEpoch: 1,
    openingAmount: 1000,
    debit: 100,
    createdAt: run.createdAt,
    updatedAt: run.createdAt,
  })
  assert.equal(typeof run.createdAt, 'string')
  assert.ok(!Number.isNaN(Date.parse(run.createdAt)))
  assert.deepEqual(store.getRun('run-1'), run)

  const [event] = store.events('run-1')
  assert.equal(event.run, 'run-1')
  assert.equal(event.seq, 1)
  assert.equal(event.op, null)
  assert.equal(event.type, 'run.created')
  assert.equal(typeof event.at, 'string')
  assert.deepEqual(event.data, {
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'vm-app', db: 'vm-db' },
    debit: 100,
    openingAmount: 1000,
  })

  assert.throws(() => store.createRun(RUN), ValidationError)
  assert.throws(() => store.getRun('missing'), NotFoundError)
  store.close()
})

test('createRun persists the contention workload with two sessions and emits it', (t) => {
  const store = openTest(tempPath(t))
  const contention = {
    id: 'run-c',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    transport: 'relay',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  }
  const run = store.createRun(contention)
  assert.deepEqual(run, {
    id: 'run-c',
    revision: 0,
    phase: 'source',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    transport: 'relay',
    proofVersion: 1,
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    nextEpoch: 1,
    openingAmount: 1000,
    debit: 100,
    createdAt: run.createdAt,
    updatedAt: run.createdAt,
  })
  assert.deepEqual(store.getRun('run-c'), run)
  const [event] = store.events('run-c')
  assert.equal(event.type, 'run.created')
  assert.deepEqual(event.data, {
    workload: 'contention',
    transport: 'relay',
    proofVersion: 1,
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
    openingAmount: 1000,
  })
  assert.deepEqual(store.snapshot('run-c').run, run)
  store.close()
})

test('createRun persists framed transport and proof version, rejecting pair+frames', (t) => {
  const store = openTest(tempPath(t))
  const framed = {
    id: 'run-f',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    transport: 'framed',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  }
  const run = store.createRun(framed)
  assert.equal(run.transport, 'framed')
  assert.equal(run.proofVersion, 2)
  assert.equal(store.events('run-f')[0].data.transport, 'framed')
  assert.equal(store.events('run-f')[0].data.proofVersion, 2)
  assert.throws(
    () => store.createRun({
      id: 'run-bad', imageDigest: 'sha256:abc123', clusterId: 'cluster-1',
      transport: 'framed', source: { app: 'vm-a', db: 'vm-db' }, debit: 100,
    }),
    error => error instanceof ValidationError && /pair workload does not support framed/.test(error.message),
  )
  assert.throws(() => store.getRun('run-bad'), NotFoundError)
  store.close()
})

test('createRun rejects invalid contention identities before any record or resource exists', (t) => {
  const store = openTest(tempPath(t))
  const base = {
    id: 'run-c',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  }
  const bad = [
    { ...base, source: { db: 'vm-db', 'app-a': 'vm-a' } },
    { ...base, source: { ...base.source, 'app-b': 'vm-a' } },
    { ...base, source: { ...base.source, 'app-c': 'vm-c' } },
    { ...base, sessions: base.sessions.slice(0, 1) },
    { ...base, sessions: [base.sessions[0], { ...base.sessions[0] }] },
    { ...base, sessions: [{ ...base.sessions[0], dbId: 'app-b' }, base.sessions[1]] },
    { ...base, workload: 'contention', sessions: undefined },
  ]
  for (const input of bad) {
    assert.throws(
      () => store.createRun(input),
      error => error instanceof ValidationError && error.code === 'invalid',
      JSON.stringify(input),
    )
  }
  assert.throws(() => store.getRun('run-c'), NotFoundError)
  assert.equal(store.resources().length, 0)
  store.close()
})

test('migration v1 journal keeps pair run shape and behavior after upgrading to v2', (t) => {
  const path = tempPath(t)
  const raw = new DatabaseSync(path)
  raw.exec(`
    CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
    INSERT INTO schema_migrations (version, applied_at) VALUES (1, '2026-12-26T00:00:00.000Z');
    CREATE TABLE runs (
      id TEXT PRIMARY KEY, revision INTEGER NOT NULL DEFAULT 0, phase TEXT NOT NULL,
      image_digest TEXT NOT NULL, cluster_id TEXT NOT NULL,
      source_app TEXT NOT NULL, source_db TEXT NOT NULL,
      next_epoch INTEGER NOT NULL DEFAULT 1, opening_amount INTEGER NOT NULL DEFAULT 1000,
      debit INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
    );
    CREATE TABLE operations (
      request_id TEXT PRIMARY KEY, input_digest TEXT NOT NULL, run_id TEXT NOT NULL REFERENCES runs(id),
      expected_revision INTEGER NOT NULL, state TEXT NOT NULL, revision INTEGER NOT NULL,
      payload TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, error TEXT
    );
    CREATE TABLE resources (
      id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT, logical_name TEXT NOT NULL,
      cluster TEXT, kind TEXT NOT NULL, provider_id TEXT NOT NULL,
      dependencies TEXT NOT NULL DEFAULT '[]', owner_evidence TEXT,
      lifecycle TEXT NOT NULL DEFAULT 'created', created_at TEXT NOT NULL,
      UNIQUE(kind, provider_id)
    );
    CREATE TABLE checkpoints (
      run_id TEXT NOT NULL REFERENCES runs(id), epoch INTEGER NOT NULL, status TEXT NOT NULL,
      source_proof TEXT, receipts TEXT, mapping TEXT, topology TEXT, publication_time TEXT,
      created_at TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY(run_id, epoch)
    );
    CREATE TABLE branches (
      branch_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(id), checkpoint_id TEXT,
      network_id TEXT, mapping TEXT, matched_proof TEXT, decision_intent TEXT,
      decision_receipt TEXT, final_observer INTEGER, state TEXT NOT NULL DEFAULT 'created',
      created_at TEXT NOT NULL, updated_at TEXT NOT NULL
    );
    CREATE TABLE events (
      run_id TEXT NOT NULL REFERENCES runs(id), seq INTEGER NOT NULL, operation_id TEXT,
      at TEXT NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id, seq)
    );
    CREATE TABLE outbox (
      id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL, kind TEXT NOT NULL,
      payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
      attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
      dispatched_at TEXT, error TEXT
    );
    CREATE TABLE writer_lock (
      id INTEGER PRIMARY KEY CHECK (id = 1), owner TEXT NOT NULL,
      pid INTEGER NOT NULL, acquired_at TEXT NOT NULL
    );
    INSERT INTO runs VALUES (
      'run-1', 0, 'source', 'sha256:abc123', 'cluster-1', 'vm-app', 'vm-db',
      1, 1000, 100, '2026-12-26T00:00:00.000Z', '2026-12-26T00:00:00.000Z'
    );
    INSERT INTO events VALUES (
      'run-1', 1, NULL, '2026-12-26T00:00:00.000Z', 'run.created',
      '{"imageDigest":"sha256:abc123","clusterId":"cluster-1","source":{"app":"vm-app","db":"vm-db"},"debit":100,"openingAmount":1000}'
    );
  `)
  raw.close()

  const store = openTest(path)
  assert.equal(store.schemaVersion(), 4)
  const run = store.getRun('run-1')
  assert.deepEqual(run, {
    id: 'run-1',
    revision: 0,
    phase: 'source',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    source: { app: 'vm-app', db: 'vm-db' },
    nextEpoch: 1,
    openingAmount: 1000,
    debit: 100,
    createdAt: '2026-12-26T00:00:00.000Z',
    updatedAt: '2026-12-26T00:00:00.000Z',
  })
  assert.equal(run.workload, undefined)
  assert.equal(run.sessions, undefined)
  assert.equal(store.events('run-1')[0].type, 'run.created')
  const accepted = store.submitCommand(capture('req-1', 0))
  assert.equal(accepted.run.revision, 1)
  assert.equal(accepted.operation.state, 'queued')
  store.close()
})

// ---------------------------------------------------------------------------
// Commands and operations
// ---------------------------------------------------------------------------

test('submitCommand accepts a command atomically', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)

  const result = store.submitCommand(capture('req-1', 0, 'point-a'))
  assert.equal(result.duplicate, false)
  assert.equal(result.run.revision, 1)
  assert.notEqual(result.run.updatedAt, result.run.createdAt)

  const op = result.operation
  assert.equal(op.requestId, 'req-1')
  assert.equal(op.runId, 'run-1')
  assert.equal(op.expectedRevision, 0)
  assert.equal(op.state, 'queued')
  assert.equal(op.revision, 1)
  assert.equal(op.error, null)
  assert.match(op.inputDigest, /^[0-9a-f]{64}$/)
  assert.deepEqual(op.payload, {
    version: 1,
    requestId: 'req-1',
    runId: 'run-1',
    expectedRevision: 0,
    type: 'capture',
    name: 'point-a',
  })
  assert.deepEqual(store.getOperation('req-1'), op)

  const outbox = store.pendingOutbox()
  assert.equal(outbox.length, 1)
  assert.equal(outbox[0].operationId, 'req-1')
  assert.equal(outbox[0].kind, 'capture')
  assert.equal(outbox[0].state, 'pending')
  assert.equal(outbox[0].attempts, 0)
  assert.equal(outbox[0].dispatchedAt, null)
  assert.equal(outbox[0].error, null)
  assert.deepEqual(outbox[0].payload, op.payload)

  const events = store.events('run-1')
  assert.deepEqual(
    events.map(event => [event.seq, event.type, event.op]),
    [
      [1, 'run.created', null],
      [2, 'command.accepted', 'req-1'],
    ],
  )
  assert.deepEqual(events[1].data, { type: 'capture', revision: 1, requestId: 'req-1' })

  assert.throws(() => store.getOperation('missing'), NotFoundError)
  store.close()
})

test('submitCommand resolves duplicates by requestId and digest before revision', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  const first = store.submitCommand(capture('req-1', 0, 'point-a'))
  const afterFirst = store.snapshot('run-1')

  const duplicate = store.submitCommand(capture('req-1', 0, 'point-a'))
  assert.equal(duplicate.duplicate, true)
  assert.deepEqual(duplicate.operation, first.operation)
  assert.equal(duplicate.run.revision, 1)
  assert.deepEqual(store.snapshot('run-1'), afterFirst)

  // Advance the revision; replaying the original command with its now-stale
  // expectedRevision still resolves to the original operation.
  const second = store.submitCommand(capture('req-2', 1, 'point-b'))
  assert.equal(second.run.revision, 2)
  const afterSecond = store.snapshot('run-1')

  const replay = store.submitCommand(capture('req-1', 0, 'point-a'))
  assert.equal(replay.duplicate, true)
  assert.equal(replay.operation.requestId, 'req-1')
  assert.equal(replay.run.revision, 2)
  assert.deepEqual(store.snapshot('run-1'), afterSecond)

  assert.throws(
    () => store.submitCommand(capture('req-1', 0, 'different-name')),
    error => error instanceof RequestConflictError && error.code === 'request-conflict',
  )
  assert.throws(
    () => store.submitCommand({
      requestId: 'req-1',
      runId: 'run-1',
      expectedRevision: 0,
      type: 'fork',
      checkpointId: 'cp-1',
      count: 1,
    }),
    RequestConflictError,
  )
  assert.deepEqual(store.snapshot('run-1'), afterSecond)
  store.close()
})

test('submitCommand rejects stale revisions, unknown runs and invalid payloads without side effects', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  store.submitCommand(capture('req-1', 0))
  const before = store.snapshot('run-1')

  assert.throws(
    () => store.submitCommand(capture('req-stale', 0, 'point-x')),
    error => {
      assert.ok(error instanceof RevisionConflictError)
      assert.equal(error.code, 'revision-conflict')
      assert.match(error.message, /0/)
      assert.match(error.message, /1/)
      return true
    },
  )
  assert.throws(
    () => store.submitCommand({ ...capture('req-unknown', 0), runId: 'missing' }),
    error => error instanceof NotFoundError && error.code === 'not-found',
  )

  const invalid = [
    { requestId: 'req-bad-1', runId: 'run-1', expectedRevision: 1, type: 'fork', checkpointId: 'cp-1', count: 0 },
    { requestId: 'req-bad-2', runId: 'run-1', expectedRevision: 1, type: 'fork', checkpointId: 'cp-1', count: 4 },
    { requestId: 'req-bad-3', runId: 'run-1', expectedRevision: 1, type: 'destroy', confirm: 'run-2' },
    { requestId: 'req-bad-4', runId: 'run-1', expectedRevision: 1, type: 'destroy' },
    { requestId: 'req-bad-5', runId: 'run-1', expectedRevision: 1, type: 'explode' },
    { requestId: '', runId: 'run-1', expectedRevision: 1, type: 'capture', name: 'p' },
    { requestId: 'req-bad-6', runId: 'run-1', expectedRevision: -1, type: 'capture', name: 'p' },
    { requestId: 'req-bad-7', runId: 'run-1', expectedRevision: 1, type: 'capture', name: 'p', extra: true },
    { requestId: 'req-bad-8', runId: 'run-1', expectedRevision: 1, type: 'decision', branchId: 'b1', decision: 'merge' },
    { requestId: 'req-bad-9', runId: 'run-1', expectedRevision: 1, type: 'capture' },
  ]
  for (const input of invalid) {
    assert.throws(
      () => store.submitCommand(input),
      error => error instanceof ValidationError && error.code === 'invalid',
      JSON.stringify(input),
    )
  }
  assert.throws(() => store.submitCommand(null), ValidationError)

  assert.deepEqual(store.snapshot('run-1'), before)
  assert.equal(store.getRun('run-1').revision, 1)
  assert.equal(store.pendingOutbox().length, 1)
  assert.equal(store.events('run-1').length, 2)
  store.close()
})

// ---------------------------------------------------------------------------
// Events and operation state
// ---------------------------------------------------------------------------

test('events are contiguous and setOperationState records state events', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  store.submitCommand(capture('req-1', 0))
  store.submitCommand({
    requestId: 'req-2',
    runId: 'run-1',
    expectedRevision: 1,
    type: 'fork',
    checkpointId: 'cp-1',
    count: 2,
  })

  const running = store.setOperationState('req-1', 'running')
  assert.equal(running.state, 'running')
  assert.equal(running.error, null)
  const failed = store.setOperationState('req-1', 'failed', { error: 'boom' })
  assert.equal(failed.state, 'failed')
  assert.equal(failed.error, 'boom')
  const custom = store.setOperationState('req-2', 'blocked', {
    error: 'needs review',
    eventType: 'operation.stuck',
  })
  assert.equal(custom.state, 'blocked')
  assert.equal(custom.error, 'needs review')
  assert.equal(custom.updatedAt !== running.updatedAt, true)

  const events = store.events('run-1')
  assert.deepEqual(events.map(event => event.seq), [1, 2, 3, 4, 5, 6])
  assert.deepEqual(
    events.map(event => event.type),
    ['run.created', 'command.accepted', 'command.accepted', 'operation.running', 'operation.failed', 'operation.stuck'],
  )
  assert.deepEqual(events.map(event => event.op), [null, 'req-1', 'req-2', 'req-1', 'req-1', 'req-2'])
  assert.deepEqual(events[3].data, { state: 'running', error: null })
  assert.deepEqual(events[4].data, { state: 'failed', error: 'boom' })
  assert.deepEqual(events[5].data, { state: 'blocked', error: 'needs review' })

  assert.deepEqual(store.events('run-1', { after: 3 }).map(event => event.seq), [4, 5, 6])
  assert.deepEqual(store.events('run-1', { after: 6 }), [])
  assert.throws(() => store.events('missing'), NotFoundError)
  assert.throws(() => store.events('run-1', { after: -1 }), ValidationError)
  assert.throws(() => store.setOperationState('missing', 'running'), NotFoundError)
  assert.throws(() => store.setOperationState('req-1', 'exploded'), ValidationError)

  const manual = store.appendEvent('run-1', 'note.added', { note: 'hi' }, { operationId: 'req-1' })
  assert.equal(manual.run, 'run-1')
  assert.equal(manual.seq, 7)
  assert.equal(manual.op, 'req-1')
  assert.equal(typeof manual.at, 'string')
  assert.equal(manual.type, 'note.added')
  assert.deepEqual(manual.data, { note: 'hi' })
  assert.deepEqual(store.events('run-1', { after: 6 }), [manual])
  assert.throws(() => store.appendEvent('missing', 'x', {}), NotFoundError)
  assert.throws(() => store.appendEvent('run-1', '', {}), ValidationError)
  assert.throws(() => store.appendEvent('run-1', 'x', 'not-an-object'), ValidationError)
  store.close()
})

// ---------------------------------------------------------------------------
// Outbox
// ---------------------------------------------------------------------------

test('outbox tracks pending, dispatched and failed entries', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  store.submitCommand(capture('req-1', 0))
  store.submitCommand(capture('req-2', 1))
  store.submitCommand(capture('req-3', 2))

  const pending = store.pendingOutbox()
  assert.deepEqual(pending.map(row => row.operationId), ['req-1', 'req-2', 'req-3'])
  const [first, second, third] = pending

  const dispatched = store.markOutboxDispatched(first.id)
  assert.equal(dispatched.state, 'dispatched')
  assert.equal(dispatched.attempts, 1)
  assert.equal(typeof dispatched.dispatchedAt, 'string')
  assert.equal(dispatched.error, null)

  // Second dispatch is a no-op: same attempts and timestamp.
  const again = store.markOutboxDispatched(first.id)
  assert.deepEqual(again, dispatched)

  const failed = store.markOutboxFailed(second.id, new Error('timeout'))
  assert.equal(failed.state, 'failed')
  assert.equal(failed.attempts, 1)
  assert.equal(failed.error, 'Error: timeout')
  assert.equal(failed.dispatchedAt, null)

  assert.deepEqual(store.pendingOutbox().map(row => row.id), [third.id])
  assert.throws(() => store.markOutboxDispatched(9999), NotFoundError)
  assert.throws(() => store.markOutboxFailed(9999, 'x'), NotFoundError)
  assert.throws(() => store.markOutboxDispatched('1'), ValidationError)

  const snapshot = store.snapshot('run-1')
  assert.deepEqual(snapshot.outbox, [dispatched, failed, third])
  store.close()
})

// ---------------------------------------------------------------------------
// Writer lock and read-only handles
// ---------------------------------------------------------------------------

test('writer lock: second writer rejected, read-only handle cannot mutate, close releases lock', (t) => {
  const path = tempPath(t)
  const clock = makeClock()
  const first = openStore(path, { now: clock })
  first.createRun(RUN)
  first.submitCommand(capture('req-1', 0))

  assert.throws(
    () => openStore(path, { now: clock }),
    error => {
      assert.ok(error instanceof WriterLockedError)
      assert.equal(error.code, 'writer-locked')
      assert.match(error.message, /pid/)
      return true
    },
  )

  const reader = openStore(path, { writer: false, now: clock })
  const snapshot = reader.snapshot('run-1')
  assert.equal(snapshot.run.revision, 1)
  assert.equal(reader.events('run-1').length, 2)
  assert.equal(reader.getRun('run-1').id, 'run-1')
  assert.equal(reader.getOperation('req-1').state, 'queued')
  assert.equal(reader.pendingOutbox().length, 1)
  assert.equal(reader.resources().length, 0)
  assert.equal(reader.checkpoints('run-1').length, 0)
  assert.equal(reader.branches('run-1').length, 0)
  assert.equal(reader.schemaVersion(), SCHEMA_VERSION)

  const mutations = [
    ['createRun', () => reader.createRun({ ...RUN, id: 'run-2' })],
    ['submitCommand', () => reader.submitCommand(capture('req-ro', 1))],
    ['setOperationState', () => reader.setOperationState('req-1', 'running')],
    ['appendEvent', () => reader.appendEvent('run-1', 'manual', {})],
    ['markOutboxDispatched', () => reader.markOutboxDispatched(1)],
    ['markOutboxFailed', () => reader.markOutboxFailed(1, 'boom')],
    ['addResource', () => reader.addResource({ logicalName: 'l', kind: 'k', providerId: 'p' })],
    ['setResourceLifecycle', () => reader.setResourceLifecycle('k', 'p', 'removed')],
    ['saveCheckpoint', () => reader.saveCheckpoint({ runId: 'run-1', epoch: 1, status: 'capturing' })],
    ['beginCapture', () => reader.beginCapture({ runId: 'run-1', proof: { balance: 900 } })],
    ['publishCheckpoint', () => reader.publishCheckpoint({
      runId: 'run-1',
      epoch: 1,
      sourceProof: {},
      receipts: {},
      mapping: {},
      topology: {},
    })],
    ['abortCapture', () => reader.abortCapture({
      runId: 'run-1',
      epoch: 1,
      status: 'aborted',
      reason: 'stop',
      resumed: true,
    })],
    ['saveBranch', () => reader.saveBranch({ branchId: 'b1', runId: 'run-1' })],
    ['recordDecision', () => reader.recordDecision('b1', { decision: 'commit' })],
    ['beginDecision', () => reader.beginDecision('b1', { decision: 'commit' })],
    ['completeDecision', () => reader.completeDecision('b1', { state: 'unknown' })],
  ]
  for (const [label, mutate] of mutations) {
    assert.throws(
      mutate,
      error => error instanceof ReadOnlyError && error.code === 'read-only',
      label,
    )
  }
  assert.deepEqual(reader.snapshot('run-1'), snapshot)
  reader.close()

  first.close()
  first.close() // idempotent

  const second = openStore(path, { now: clock })
  second.submitCommand(capture('req-2', 1))
  assert.equal(second.getRun('run-1').revision, 2)
  second.close()
})

test('writer lock: stale row with dead pid is reclaimed and the displaced writer cannot commit', (t) => {
  const path = tempPath(t)
  const clock = makeClock()
  const first = openStore(path, { now: clock, ownerId: 'owner-a' })
  first.createRun(RUN)

  // Simulate a crashed writer: lock row now points at a pid that does not exist.
  const raw = new DatabaseSync(path)
  raw.prepare('UPDATE writer_lock SET pid = 999999 WHERE id = 1').run()
  raw.close()

  const second = openStore(path, { now: clock, ownerId: 'owner-b' })
  assert.equal(second.getRun('run-1').id, 'run-1')

  // The displaced writer notices it no longer owns the lock before committing.
  assert.throws(
    () => first.createRun({ ...RUN, id: 'run-stolen' }),
    error => error instanceof WriterLockedError && error.code === 'writer-locked',
  )
  assert.throws(() => second.getRun('run-stolen'), NotFoundError)
  assert.deepEqual(second.events('run-1').map(event => event.type), ['run.created'])

  // Closing the displaced writer must not remove the new owner's lock row.
  first.close()
  second.createRun({ ...RUN, id: 'run-b' })
  assert.equal(second.getRun('run-b').id, 'run-b')
  second.close()

  const third = openStore(path, { now: clock, ownerId: 'owner-c' })
  assert.equal(third.getRun('run-b').id, 'run-b')
  third.close()
})

test('writer lock: a lock row owned by the same ownerId is reacquired', (t) => {
  const path = tempPath(t)
  const clock = makeClock()
  const first = openStore(path, { now: clock, ownerId: 'owner-a' })
  first.close()
  const second = openStore(path, { now: clock, ownerId: 'owner-a' })
  second.createRun(RUN)
  second.close()
})

// ---------------------------------------------------------------------------
// Commit hooks and crash windows
// ---------------------------------------------------------------------------

test('commit hooks run in order and a throwing beforeCommit rolls back', (t) => {
  const path = tempPath(t)
  const order = []
  const store = openStore(path, {
    now: makeClock(),
    hooks: {
      beforeCommit() {
        order.push('before')
      },
      afterCommit() {
        order.push('after')
      },
    },
  })
  store.createRun(RUN)
  assert.deepEqual(order, ['before', 'after'])
  store.close()

  const path2 = tempPath(t)
  const failing = openStore(path2, {
    now: makeClock(),
    hooks: {
      beforeCommit() {
        throw new Error('injected failure')
      },
    },
  })
  assert.throws(() => failing.createRun(RUN), /injected failure/)
  failing.close()

  const raw = new DatabaseSync(path2)
  assert.equal(Number(raw.prepare('SELECT COUNT(*) AS n FROM runs').get().n), 0)
  assert.equal(Number(raw.prepare('SELECT COUNT(*) AS n FROM events').get().n), 0)
  raw.close()

  const reopened = openTest(path2)
  assert.throws(() => reopened.getRun('run-1'), NotFoundError)
  reopened.close()
})

test('kill before commit: process exits inside beforeCommit, transaction is not durable', (t) => {
  const dir = tempDir(t)
  const path = join(dir, 'store.sqlite')
  let store = openTest(path)
  store.createRun(RUN)
  const before = store.snapshot('run-1')
  store.close()

  const child = join(dir, 'child-before.mjs')
  writeFileSync(
    child,
    `import { openStore } from ${JSON.stringify(STORE_URL)};
const store = openStore(process.env.FISSION_STORE_DB, {
  hooks: { beforeCommit() { process.exit(21); } },
});
store.submitCommand({ requestId: 'req-kill-before', runId: 'run-1', expectedRevision: 0, type: 'capture', name: 'p1' });
console.error('submitCommand unexpectedly returned');
process.exit(99);
`,
  )
  const result = spawnSync(process.execPath, [child], {
    env: { ...process.env, FISSION_STORE_DB: path },
    encoding: 'utf8',
  })
  assert.equal(result.status, 21, `stderr: ${result.stderr}`)

  store = openTest(path)
  assert.deepEqual(store.snapshot('run-1'), before)
  assert.equal(store.getRun('run-1').revision, 0)
  assert.deepEqual(store.events('run-1').map(event => event.type), ['run.created'])
  assert.equal(store.pendingOutbox().length, 0)
  assert.equal(store.resources().length, 0)
  assert.throws(() => store.getOperation('req-kill-before'), NotFoundError)
  store.close()
})

test('kill after commit: process exits inside afterCommit, committed state survives restart', (t) => {
  const dir = tempDir(t)
  const path = join(dir, 'store.sqlite')
  let store = openTest(path)
  store.createRun(RUN)
  store.close()

  const child = join(dir, 'child-after.mjs')
  writeFileSync(
    child,
    `import { openStore } from ${JSON.stringify(STORE_URL)};
const store = openStore(process.env.FISSION_STORE_DB, {
  hooks: { afterCommit() { process.exit(22); } },
});
store.submitCommand({ requestId: 'req-kill-after', runId: 'run-1', expectedRevision: 0, type: 'capture', name: 'p1' });
console.error('submitCommand unexpectedly returned');
process.exit(99);
`,
  )
  const result = spawnSync(process.execPath, [child], {
    env: { ...process.env, FISSION_STORE_DB: path },
    encoding: 'utf8',
  })
  assert.equal(result.status, 22, `stderr: ${result.stderr}`)

  store = openTest(path)
  assert.equal(store.getRun('run-1').revision, 1)
  const operation = store.getOperation('req-kill-after')
  assert.equal(operation.state, 'queued')
  assert.equal(operation.revision, 1)
  assert.deepEqual(operation.payload, {
    version: 1,
    requestId: 'req-kill-after',
    runId: 'run-1',
    expectedRevision: 0,
    type: 'capture',
    name: 'p1',
  })

  const pending = store.pendingOutbox()
  assert.equal(pending.length, 1)
  assert.equal(pending[0].operationId, 'req-kill-after')
  assert.equal(pending[0].kind, 'capture')
  assert.equal(pending[0].state, 'pending')
  assert.equal(pending[0].attempts, 0)
  assert.equal(pending[0].dispatchedAt, null)

  const events = store.events('run-1')
  assert.deepEqual(
    events.map(event => [event.seq, event.type, event.op]),
    [
      [1, 'run.created', null],
      [2, 'command.accepted', 'req-kill-after'],
    ],
  )
  const snapshot = store.snapshot('run-1')
  assert.deepEqual(snapshot.events, events)
  assert.equal(snapshot.run.revision, 1)
  assert.equal(snapshot.operations.length, 1)
  assert.deepEqual(snapshot.outbox, pending)

  const dispatched = store.markOutboxDispatched(pending[0].id)
  assert.equal(dispatched.state, 'dispatched')
  assert.equal(dispatched.attempts, 1)
  assert.equal(typeof dispatched.dispatchedAt, 'string')
  const secondDispatch = store.markOutboxDispatched(pending[0].id)
  assert.deepEqual(secondDispatch, dispatched)
  assert.equal(store.pendingOutbox().length, 0)
  store.close()
})

// ---------------------------------------------------------------------------
// Snapshot and events agree across restart
// ---------------------------------------------------------------------------

test('snapshot and events agree after close and reopen for writer and read-only handles', (t) => {
  const path = tempPath(t)
  const clock = makeClock()
  let store = openStore(path, { now: clock })

  store.createRun(RUN)
  store.submitCommand(capture('req-1', 0, 'p1'))
  store.submitCommand({
    requestId: 'req-2',
    runId: 'run-1',
    expectedRevision: 1,
    type: 'fork',
    checkpointId: 'cp-1',
    count: 2,
  })
  store.setOperationState('req-1', 'succeeded')
  store.addResource({
    operationId: 'req-1',
    logicalName: 'app-vm',
    cluster: 'cluster-1',
    kind: 'vm',
    providerId: 'provider-vm-1',
    dependencies: ['net-1'],
    ownerEvidence: { runId: 'run-1', tag: 'owned' },
  })
  store.saveCheckpoint({
    runId: 'run-1',
    epoch: 1,
    status: 'ready',
    sourceProof: { version: 1, balance: 900 },
    receipts: [{ role: 'app' }, { role: 'db' }],
    mapping: { app: { vm: 'vm-app' } },
    topology: { net: 'n1' },
  })
  store.saveBranch({
    branchId: 'branch-1',
    runId: 'run-1',
    checkpointId: 'cp-1',
    networkId: 'net-1',
    mapping: { app: { vm: 'vm-app' } },
    matchedProof: { app: { balance: 900 } },
    state: 'verified',
  })
  store.recordDecision('branch-1', {
    decision: 'commit',
    intent: { reason: 'matched' },
    receipt: { tx: 42 },
    finalObserver: 900,
  })

  const snapshot = store.snapshot('run-1')
  const events = store.events('run-1')
  assert.deepEqual(snapshot.events, events)
  assert.deepEqual(snapshot.run, store.getRun('run-1'))
  assert.equal(snapshot.operations.length, 2)
  assert.equal(snapshot.resources.length, 1)
  assert.equal(snapshot.checkpoints.length, 1)
  assert.equal(snapshot.branches.length, 1)
  assert.equal(snapshot.outbox.length, 2)
  assert.deepEqual(
    events.map(event => event.type),
    ['run.created', 'command.accepted', 'command.accepted', 'operation.succeeded', 'checkpoint.ready', 'branch.decision'],
  )
  events.forEach((event, index) => assert.equal(event.seq, index + 1))
  store.close()

  store = openStore(path, { now: clock })
  assert.deepEqual(store.snapshot('run-1'), snapshot)
  assert.deepEqual(store.events('run-1'), events)
  assert.equal(store.getRun('run-1').revision, 2)
  store.close()

  const reader = openStore(path, { writer: false, now: clock })
  assert.deepEqual(reader.snapshot('run-1'), snapshot)
  assert.deepEqual(reader.events('run-1'), events)
  reader.close()
})

// ---------------------------------------------------------------------------
// Checkpoints
// ---------------------------------------------------------------------------

test('checkpoints: ready requires all fields, ready is immutable, unique per run and epoch', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  const readyPayload = {
    runId: 'run-1',
    epoch: 1,
    status: 'ready',
    sourceProof: { version: 1, balance: 900 },
    receipts: [{ role: 'app' }, { role: 'db' }],
    mapping: { app: { vm: 'vm-app' }, db: { vm: 'vm-db' } },
    topology: { network: 'n1' },
  }

  assert.throws(() => store.saveCheckpoint({ runId: 'run-1', epoch: 1, status: 'ready' }), ValidationError)
  assert.throws(
    () => store.saveCheckpoint({ ...readyPayload, topology: null }),
    error => error instanceof ValidationError && error.code === 'invalid',
  )
  assert.throws(() => store.saveCheckpoint({ ...readyPayload, epoch: 0 }), ValidationError)
  assert.throws(() => store.saveCheckpoint({ ...readyPayload, epoch: 1.5 }), ValidationError)
  assert.throws(() => store.saveCheckpoint({ ...readyPayload, status: 'published' }), ValidationError)
  assert.throws(() => store.saveCheckpoint({ ...readyPayload, runId: 'missing' }), NotFoundError)

  const capturing = store.saveCheckpoint({
    runId: 'run-1',
    epoch: 1,
    status: 'capturing',
    sourceProof: { version: 1, balance: 900 },
  })
  assert.equal(capturing.status, 'capturing')
  assert.equal(capturing.publicationTime, null)
  assert.deepEqual(capturing.sourceProof, { version: 1, balance: 900 })
  assert.equal(capturing.receipts, null)

  const pending = store.saveCheckpoint({ runId: 'run-1', epoch: 1, status: 'pending' })
  assert.equal(pending.createdAt, capturing.createdAt)
  assert.notEqual(pending.updatedAt, capturing.updatedAt)
  assert.equal(pending.sourceProof, null) // omitted fields overwrite on update

  const ready = store.saveCheckpoint(readyPayload)
  assert.equal(ready.status, 'ready')
  assert.equal(ready.createdAt, capturing.createdAt)
  assert.equal(typeof ready.publicationTime, 'string')
  assert.deepEqual(ready.receipts, readyPayload.receipts)
  assert.deepEqual(ready.mapping, readyPayload.mapping)
  assert.deepEqual(ready.topology, readyPayload.topology)

  assert.throws(
    () => store.saveCheckpoint(readyPayload),
    error => error instanceof ImmutableError && error.code === 'immutable',
  )
  assert.throws(
    () => store.saveCheckpoint({ runId: 'run-1', epoch: 1, status: 'aborted' }),
    ImmutableError,
  )
  assert.deepEqual(store.checkpoint('run-1', 1), ready)
  assert.throws(() => store.checkpoint('run-1', 2), NotFoundError)
  assert.throws(() => store.checkpoint('missing', 1), NotFoundError)

  store.saveCheckpoint({ runId: 'run-1', epoch: 2, status: 'aborted' })
  store.saveCheckpoint({ runId: 'run-1', epoch: 2, status: 'failed', sourceProof: { error: 'x' } })
  assert.deepEqual(store.checkpoints('run-1').map(checkpoint => checkpoint.epoch), [1, 2])

  const checkpointEvents = store.events('run-1').filter(event => event.type.startsWith('checkpoint.'))
  assert.deepEqual(
    checkpointEvents.map(event => [event.type, event.data]),
    [
      ['checkpoint.capturing', { epoch: 1, status: 'capturing' }],
      ['checkpoint.pending', { epoch: 1, status: 'pending' }],
      ['checkpoint.ready', { epoch: 1, status: 'ready' }],
      ['checkpoint.aborted', { epoch: 2, status: 'aborted' }],
      ['checkpoint.failed', { epoch: 2, status: 'failed' }],
    ],
  )
  store.close()
})

// ---------------------------------------------------------------------------
// Branches and decisions
// ---------------------------------------------------------------------------

test('branches: one decision per branch, saveBranch update, unknown branch', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)

  assert.throws(() => store.saveBranch({ branchId: '', runId: 'run-1' }), ValidationError)
  assert.throws(() => store.saveBranch({ branchId: 'b1', runId: '' }), ValidationError)
  assert.throws(() => store.saveBranch({ branchId: 'b1', runId: 'missing' }), NotFoundError)

  const created = store.saveBranch({
    branchId: 'b1',
    runId: 'run-1',
    checkpointId: 'cp-1',
    networkId: 'net-1',
    mapping: { app: { vm: 'vm-app' } },
    matchedProof: { app: { balance: 900 } },
  })
  assert.equal(created.branchId, 'b1')
  assert.equal(created.runId, 'run-1')
  assert.equal(created.checkpointId, 'cp-1')
  assert.equal(created.networkId, 'net-1')
  assert.deepEqual(created.mapping, { app: { vm: 'vm-app' } })
  assert.deepEqual(created.matchedProof, { app: { balance: 900 } })
  assert.equal(created.decisionIntent, null)
  assert.equal(created.decisionReceipt, null)
  assert.equal(created.finalObserver, null)
  assert.equal(created.state, 'created')
  assert.deepEqual(store.branch('b1'), created)
  assert.throws(() => store.branch('missing'), NotFoundError)

  const updated = store.saveBranch({
    branchId: 'b1',
    runId: 'run-1',
    checkpointId: 'cp-1',
    networkId: 'net-2',
    state: 'verified',
  })
  assert.equal(updated.createdAt, created.createdAt)
  assert.notEqual(updated.updatedAt, created.updatedAt)
  assert.equal(updated.networkId, 'net-2')
  assert.equal(updated.state, 'verified')

  assert.throws(() => store.recordDecision('missing', { decision: 'commit' }), NotFoundError)
  assert.throws(() => store.recordDecision('b1', { decision: 'merge' }), ValidationError)
  assert.throws(() => store.recordDecision('b1', { decision: 'commit', finalObserver: 'high' }), ValidationError)

  const decided = store.recordDecision('b1', {
    decision: 'commit',
    intent: { reason: 'matched' },
    receipt: { tx: 42, status: 'committed' },
    finalObserver: 900,
  })
  assert.deepEqual(decided.decisionIntent, { reason: 'matched', decision: 'commit' })
  assert.deepEqual(decided.decisionReceipt, { tx: 42, status: 'committed' })
  assert.equal(decided.finalObserver, 900)
  assert.equal(decided.createdAt, created.createdAt)
  assert.equal(decided.state, 'verified')

  assert.throws(
    () => store.recordDecision('b1', { decision: 'rollback' }),
    error => error instanceof ImmutableError && error.code === 'immutable',
  )
  assert.throws(
    () => store.saveBranch({ branchId: 'b1', runId: 'run-1', state: 'quarantined' }),
    ImmutableError,
  )
  assert.deepEqual(store.branch('b1'), decided)

  const decisionEvent = store.events('run-1').at(-1)
  assert.equal(decisionEvent.type, 'branch.decision')
  assert.equal(decisionEvent.op, null)
  assert.deepEqual(decisionEvent.data, {
    branchId: 'b1',
    decision: 'commit',
    receipt: { tx: 42, status: 'committed' },
    finalObserver: 900,
  })

  store.saveBranch({ branchId: 'a2', runId: 'run-1', state: 'verified' })
  store.saveBranch({ branchId: 'a1', runId: 'run-1', state: 'verified' })
  const rolledBack = store.recordDecision('a1', { decision: 'rollback' })
  assert.deepEqual(rolledBack.decisionIntent, { decision: 'rollback' })
  assert.equal(rolledBack.decisionReceipt, null)
  assert.equal(rolledBack.finalObserver, null)
  assert.deepEqual(store.branches('run-1').map(branch => branch.branchId), ['a1', 'a2', 'b1'])
  store.close()
})

test('branches: only verified branches can record decisions', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)

  const created = store.saveBranch({ branchId: 'b-created', runId: 'run-1' })
  assert.equal(created.state, 'created')
  assert.throws(
    () => store.recordDecision('b-created', { decision: 'commit' }),
    error => error instanceof ValidationError &&
      error.code === 'invalid' &&
      error.message === 'branch b-created is created and cannot record a decision',
  )
  assert.equal(store.branch('b-created').decisionIntent, null)
  assert.ok(!store.events('run-1').some(event => event.type === 'branch.decision'))

  store.saveBranch({ branchId: 'b-quarantined', runId: 'run-1', state: 'quarantined' })
  assert.throws(
    () => store.recordDecision('b-quarantined', { decision: 'commit' }),
    error => error instanceof ValidationError &&
      error.code === 'invalid' &&
      error.message === 'branch b-quarantined is quarantined and cannot record a decision',
  )
  assert.equal(store.branch('b-quarantined').decisionIntent, null)

  // A quarantined branch stays rejected even if it was verified earlier.
  store.saveBranch({ branchId: 'b-flipped', runId: 'run-1', state: 'verified' })
  store.saveBranch({ branchId: 'b-flipped', runId: 'run-1', state: 'quarantined' })
  assert.throws(
    () => store.recordDecision('b-flipped', { decision: 'rollback' }),
    error => error instanceof ValidationError && /is quarantined/.test(error.message),
  )

  store.saveBranch({ branchId: 'b-verified', runId: 'run-1', state: 'verified' })
  const decided = store.recordDecision('b-verified', { decision: 'commit' })
  assert.deepEqual(decided.decisionIntent, { decision: 'commit' })
  assert.equal(decided.state, 'verified')
  store.close()
})

test('decisions: beginDecision requires a verified branch and persists intent', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  store.saveBranch({ branchId: 'b-created', runId: 'run-1', state: 'created' })
  store.saveBranch({ branchId: 'b-quarantined', runId: 'run-1', state: 'quarantined' })
  store.saveBranch({ branchId: 'b-verified', runId: 'run-1', state: 'verified' })

  assert.throws(() => store.beginDecision('', { decision: 'commit' }), ValidationError)
  assert.throws(() => store.beginDecision('b-verified', { decision: 'merge' }), ValidationError)
  assert.throws(() => store.beginDecision('b-verified', { decision: 'commit', intent: [] }), ValidationError)
  assert.throws(() => store.beginDecision('missing', { decision: 'commit' }), NotFoundError)
  assert.throws(
    () => store.beginDecision('b-created', { decision: 'commit' }),
    error => error instanceof ValidationError && error.code === 'invalid' &&
      error.message === 'branch b-created is created and cannot begin a decision',
  )
  assert.throws(
    () => store.beginDecision('b-quarantined', { decision: 'rollback' }),
    error => error instanceof ValidationError &&
      error.message === 'branch b-quarantined is quarantined and cannot begin a decision',
  )
  assert.equal(store.branch('b-verified').decisionIntent, null)
  assert.equal(store.branch('b-verified').state, 'verified')
  assert.ok(!store.events('run-1').some(event => event.type === 'branch.decision.intent'))

  const begun = store.beginDecision('b-verified', {
    decision: 'commit',
    intent: { requestId: 'req-1', expectedObserver: 900 },
  })
  assert.equal(begun.state, 'deciding')
  assert.deepEqual(begun.decisionIntent, {
    requestId: 'req-1',
    expectedObserver: 900,
    decision: 'commit',
  })
  assert.equal(begun.decisionReceipt, null)
  assert.equal(begun.finalObserver, null)
  const event = store.events('run-1').at(-1)
  assert.equal(event.type, 'branch.decision.intent')
  assert.equal(event.op, null)
  assert.deepEqual(event.data, {
    branchId: 'b-verified',
    decision: 'commit',
    intent: { requestId: 'req-1', expectedObserver: 900 },
  })

  // A competing beginDecision is rejected and leaves state unchanged.
  assert.throws(
    () => store.beginDecision('b-verified', { decision: 'rollback' }),
    error => error instanceof ImmutableError && error.code === 'immutable' &&
      error.message === 'branch b-verified already has a decision',
  )
  assert.equal(store.branch('b-verified').state, 'deciding')
  assert.equal(store.branch('b-verified').decisionIntent.decision, 'commit')
  // saveBranch cannot overwrite a branch with a decision intent.
  assert.throws(
    () => store.saveBranch({ branchId: 'b-verified', runId: 'run-1', state: 'verified' }),
    ImmutableError,
  )
  store.close()
})

test('decisions: completeDecision decided is terminal and unknown can become decided', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  store.saveBranch({ branchId: 'b1', runId: 'run-1', state: 'verified' })
  store.saveBranch({ branchId: 'b2', runId: 'run-1', state: 'verified' })
  store.saveBranch({ branchId: 'b3', runId: 'run-1', state: 'verified' })

  // Completing before begin throws ValidationError; unknown branch is NotFound.
  assert.throws(
    () => store.completeDecision('b1', {
      state: 'decided',
      receipt: { acknowledged: true },
      finalObserver: 900,
    }),
    error => error instanceof ValidationError && error.code === 'invalid' &&
      /no decision intent/.test(error.message),
  )
  assert.throws(() => store.completeDecision('missing', { state: 'unknown' }), NotFoundError)

  store.beginDecision('b1', { decision: 'commit', intent: { requestId: 'req-1' } })
  assert.throws(() => store.completeDecision('b1', { state: 'done' }), ValidationError)
  assert.throws(
    () => store.completeDecision('b1', { state: 'decided', receipt: null, finalObserver: 900 }),
    ValidationError,
  )
  assert.throws(
    () => store.completeDecision('b1', {
      state: 'decided',
      receipt: { acknowledged: true },
      finalObserver: null,
    }),
    ValidationError,
  )
  assert.throws(
    () => store.completeDecision('b1', {
      state: 'decided',
      receipt: [],
      finalObserver: 900,
    }),
    ValidationError,
  )
  assert.throws(
    () => store.completeDecision('b1', { state: 'unknown', finalObserver: -1 }),
    ValidationError,
  )
  assert.throws(
    () => store.completeDecision('b1', { state: 'unknown', reason: '' }),
    ValidationError,
  )
  assert.equal(store.branch('b1').state, 'deciding')

  const decided = store.completeDecision('b1', {
    state: 'decided',
    receipt: { acknowledged: true },
    finalObserver: 900,
  })
  assert.equal(decided.state, 'decided')
  assert.deepEqual(decided.decisionReceipt, { acknowledged: true })
  assert.equal(decided.finalObserver, 900)
  assert.deepEqual(decided.decisionIntent, { requestId: 'req-1', decision: 'commit' })
  let event = store.events('run-1').at(-1)
  assert.equal(event.type, 'branch.decided')
  assert.equal(event.op, null)
  assert.deepEqual(event.data, {
    branchId: 'b1',
    decision: 'commit',
    receipt: { acknowledged: true },
    finalObserver: 900,
  })

  // decided is terminal.
  assert.throws(
    () => store.completeDecision('b1', {
      state: 'decided',
      receipt: { acknowledged: true },
      finalObserver: 900,
    }),
    error => error instanceof ImmutableError && error.code === 'immutable' &&
      /already decided/.test(error.message),
  )
  assert.throws(
    () => store.completeDecision('b1', { state: 'unknown', reason: 'late' }),
    ImmutableError,
  )
  assert.equal(store.branch('b1').state, 'decided')
  assert.deepEqual(store.branch('b1').decisionReceipt, { acknowledged: true })

  // Unknown persists without a receipt and blocks until a receipt is available.
  store.beginDecision('b2', {
    decision: 'rollback',
    intent: { requestId: 'req-2', expectedObserver: 1000 },
  })
  const unknown = store.completeDecision('b2', {
    state: 'unknown',
    finalObserver: 1000,
    reason: 'reply lost',
  })
  assert.equal(unknown.state, 'unknown')
  assert.equal(unknown.decisionReceipt, null)
  assert.equal(unknown.finalObserver, 1000)
  assert.deepEqual(unknown.decisionIntent, {
    requestId: 'req-2',
    expectedObserver: 1000,
    decision: 'rollback',
  })
  event = store.events('run-1').at(-1)
  assert.equal(event.type, 'branch.decision.unknown')
  assert.equal(event.op, null)
  assert.deepEqual(event.data, {
    branchId: 'b2',
    decision: 'rollback',
    reason: 'reply lost',
    receipt: null,
    finalObserver: 1000,
  })
  // Unknown -> decided still requires receipt and observer.
  assert.throws(
    () => store.completeDecision('b2', { state: 'decided', receipt: null, finalObserver: 1000 }),
    ValidationError,
  )
  assert.equal(store.branch('b2').state, 'unknown')
  // Unknown -> unknown remains allowed.
  assert.equal(store.completeDecision('b2', { state: 'unknown', reason: 'still unknown' }).state, 'unknown')
  // Unknown -> decided is allowed once a receipt becomes available.
  const recovered = store.completeDecision('b2', {
    state: 'decided',
    receipt: { recovered: true, observer: 1000 },
    finalObserver: 1000,
  })
  assert.equal(recovered.state, 'decided')
  assert.deepEqual(recovered.decisionReceipt, { recovered: true, observer: 1000 })
  assert.equal(recovered.finalObserver, 1000)
  event = store.events('run-1').at(-1)
  assert.equal(event.type, 'branch.decided')
  assert.deepEqual(event.data, {
    branchId: 'b2',
    decision: 'rollback',
    receipt: { recovered: true, observer: 1000 },
    finalObserver: 1000,
  })
  assert.throws(() => store.completeDecision('b2', { state: 'unknown' }), ImmutableError)

  // A branch that never began cannot complete.
  assert.throws(() => store.completeDecision('b3', { state: 'unknown' }), ValidationError)
  store.close()
})

// ---------------------------------------------------------------------------
// Resources
// ---------------------------------------------------------------------------

test('resources: addResource is idempotent by kind and providerId, lifecycle updates', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)

  const first = store.addResource({
    operationId: 'req-1',
    logicalName: 'app-vm',
    cluster: 'cluster-1',
    kind: 'vm',
    providerId: 'provider-1',
    dependencies: ['net-1', 'disk-1'],
    ownerEvidence: { runId: 'run-1', nonce: 'abc' },
  })
  assert.equal(first.id, 1)
  assert.equal(first.operationId, 'req-1')
  assert.equal(first.logicalName, 'app-vm')
  assert.equal(first.cluster, 'cluster-1')
  assert.equal(first.kind, 'vm')
  assert.equal(first.providerId, 'provider-1')
  assert.deepEqual(first.dependencies, ['net-1', 'disk-1'])
  assert.deepEqual(first.ownerEvidence, { runId: 'run-1', nonce: 'abc' })
  assert.equal(first.lifecycle, 'created')
  assert.equal(typeof first.createdAt, 'string')

  // Same kind + providerId: existing row returned unchanged.
  const duplicate = store.addResource({
    logicalName: 'different-name',
    kind: 'vm',
    providerId: 'provider-1',
    lifecycle: 'removed',
  })
  assert.deepEqual(duplicate, first)

  // Same providerId with a different kind is a distinct resource.
  const second = store.addResource({
    logicalName: 'app-disk',
    kind: 'disk',
    providerId: 'provider-1',
  })
  assert.equal(second.id, 2)
  assert.deepEqual(second.dependencies, [])
  assert.equal(second.ownerEvidence, null)
  assert.deepEqual(store.resources().map(resource => resource.id), [1, 2])

  const removed = store.setResourceLifecycle('vm', 'provider-1', 'removed')
  assert.equal(removed.id, 1)
  assert.equal(removed.lifecycle, 'removed')
  assert.deepEqual(removed.ownerEvidence, first.ownerEvidence)
  assert.equal(removed.createdAt, first.createdAt)

  assert.throws(() => store.setResourceLifecycle('vm', 'missing', 'removed'), NotFoundError)
  assert.throws(() => store.setResourceLifecycle('vm', 'provider-1', ''), ValidationError)
  assert.throws(() => store.addResource({ logicalName: '', kind: 'vm', providerId: 'p2' }), ValidationError)
  assert.throws(() => store.addResource({ logicalName: 'x', kind: '', providerId: 'p2' }), ValidationError)
  assert.throws(() => store.addResource({ logicalName: 'x', kind: 'vm', providerId: '' }), ValidationError)
  assert.throws(
    () => store.addResource({ logicalName: 'x', kind: 'vm', providerId: 'p2', dependencies: 'net-1' }),
    ValidationError,
  )
  store.close()
})

// ---------------------------------------------------------------------------
// Capture lifecycle: begin, publish, abort
// ---------------------------------------------------------------------------

const PROOF = {
  version: 1,
  appPid: 1,
  nonce: 'a'.repeat(32),
  backendPid: 2,
  xid: '123',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 900,
}
const TOPOLOGY = { network: 'net-1', vms: { app: 'vm-app', db: 'vm-db' }, disks: { app: 'd1', db: 'd2' }, ip: '10.0.0.2' }
const RECEIPTS = {
  app: { role: 'app', epoch: 1, generation: 1, sent: 5, received: 5 },
  db: { role: 'db', epoch: 1, generation: 1, sent: 5, received: 5 },
}
const MAPPING = {
  app: { point: 'pnt-app', sourceVm: 'vm-app', disk: 'dsk-app', of: 'vm-app' },
  db: { point: 'pnt-db', sourceVm: 'vm-db', disk: 'dsk-db', of: 'vm-db' },
}

test('terminal checkpoints can never become ready through saveCheckpoint or publishCheckpoint', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  for (const [epoch, status] of [[1, 'aborted'], [2, 'blocked'], [3, 'failed']]) {
    store.saveCheckpoint({ runId: 'run-1', epoch, status, sourceProof: PROOF, topology: TOPOLOGY })
    assert.throws(
      () => store.saveCheckpoint({
        runId: 'run-1',
        epoch,
        status: 'ready',
        sourceProof: PROOF,
        receipts: RECEIPTS,
        mapping: MAPPING,
        topology: TOPOLOGY,
      }),
      error => error instanceof ImmutableError && error.code === 'immutable',
      `${status} via saveCheckpoint`,
    )
    assert.throws(
      () => store.publishCheckpoint({
        runId: 'run-1',
        epoch,
        sourceProof: PROOF,
        receipts: RECEIPTS,
        mapping: MAPPING,
        topology: TOPOLOGY,
      }),
      error => error instanceof ImmutableError && error.code === 'immutable',
      `${status} via publishCheckpoint`,
    )
    assert.equal(store.checkpoint('run-1', epoch).status, status)
  }
  // Terminal statuses may still move among themselves.
  const updated = store.saveCheckpoint({ runId: 'run-1', epoch: 1, status: 'failed', sourceProof: PROOF })
  assert.equal(updated.status, 'failed')
  assert.equal(updated.publicationTime, null)
  assert.equal(updated.createdAt, store.checkpoint('run-1', 1).createdAt)
  store.close()
})

test('beginCapture allocates the next epoch, marks the run capturing and records intent', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  const begun = store.beginCapture({ runId: 'run-1', requestId: 'req-1', proof: PROOF, topology: TOPOLOGY })
  assert.equal(begun.epoch, 1)
  assert.equal(begun.run.phase, 'capturing')
  assert.equal(begun.run.nextEpoch, 2)
  assert.equal(begun.checkpoint.status, 'capturing')
  assert.equal(begun.checkpoint.epoch, 1)
  assert.deepEqual(begun.checkpoint.sourceProof, PROOF)
  assert.deepEqual(begun.checkpoint.topology, TOPOLOGY)
  assert.equal(begun.checkpoint.receipts, null)
  assert.equal(begun.checkpoint.mapping, null)
  assert.equal(begun.checkpoint.publicationTime, null)
  assert.equal(store.getRun('run-1').phase, 'capturing')

  const [event] = store.events('run-1').filter(item => item.type === 'capture.started')
  assert.equal(event.op, 'req-1')
  assert.deepEqual(event.data, { epoch: 1, proof: PROOF, topology: TOPOLOGY })

  // Cannot begin another capture while one is capturing.
  assert.throws(
    () => store.beginCapture({ runId: 'run-1', proof: PROOF }),
    error => error instanceof ValidationError && error.code === 'invalid',
  )
  assert.equal(store.getRun('run-1').nextEpoch, 2)
  assert.equal(store.checkpoints('run-1').length, 1)

  for (const bad of [
    { runId: '', proof: PROOF },
    { runId: 'run-1', proof: null },
    { runId: 'run-1', proof: [] },
    { runId: 'run-1', proof: PROOF, requestId: '' },
    { runId: 'run-1', proof: PROOF, topology: 'net' },
    null,
  ]) {
    assert.throws(() => store.beginCapture(bad), ValidationError, JSON.stringify(bad))
  }
  assert.throws(() => store.beginCapture({ runId: 'missing', proof: PROOF }), NotFoundError)
  store.close()
})

test('publishCheckpoint atomically marks the checkpoint ready and the run ready', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)
  const { epoch } = store.beginCapture({ runId: 'run-1', requestId: 'req-1', proof: PROOF, topology: TOPOLOGY })
  store.saveCheckpoint({
    runId: 'run-1',
    epoch,
    status: 'pending',
    sourceProof: PROOF,
    receipts: RECEIPTS,
    topology: TOPOLOGY,
  })
  const before = store.checkpoint('run-1', epoch)

  const ready = store.publishCheckpoint({
    runId: 'run-1',
    epoch,
    sourceProof: PROOF,
    receipts: RECEIPTS,
    mapping: MAPPING,
    topology: TOPOLOGY,
    requestId: 'req-1',
  })
  assert.equal(ready.status, 'ready')
  assert.equal(ready.epoch, 1)
  assert.equal(ready.createdAt, before.createdAt)
  assert.notEqual(ready.updatedAt, before.updatedAt)
  assert.equal(typeof ready.publicationTime, 'string')
  assert.deepEqual(ready.sourceProof, PROOF)
  assert.deepEqual(ready.receipts, RECEIPTS)
  assert.deepEqual(ready.mapping, MAPPING)
  assert.deepEqual(ready.topology, TOPOLOGY)

  const run = store.getRun('run-1')
  assert.equal(run.phase, 'ready')
  assert.equal(run.nextEpoch, 2)

  const events = store.events('run-1')
  const published = events.filter(item => item.type === 'checkpoint.ready')
  assert.equal(published.length, 1)
  assert.equal(published[0].op, 'req-1')
  assert.deepEqual(published[0].data, { epoch: 1, mapping: MAPPING, receipts: RECEIPTS })

  assert.throws(
    () => store.publishCheckpoint({
      runId: 'run-1',
      epoch,
      sourceProof: PROOF,
      receipts: RECEIPTS,
      mapping: MAPPING,
      topology: TOPOLOGY,
    }),
    ImmutableError,
  )
  assert.throws(
    () => store.publishCheckpoint({
      runId: 'run-1',
      epoch: 9,
      sourceProof: PROOF,
      receipts: RECEIPTS,
      mapping: MAPPING,
      topology: TOPOLOGY,
    }),
    NotFoundError,
  )
  for (const bad of [
    { runId: 'run-1', epoch: 1, sourceProof: null, receipts: RECEIPTS, mapping: MAPPING, topology: TOPOLOGY },
    { runId: 'run-1', epoch: 1, sourceProof: PROOF, receipts: null, mapping: MAPPING, topology: TOPOLOGY },
    { runId: 'run-1', epoch: 1, sourceProof: PROOF, receipts: RECEIPTS, mapping: null, topology: TOPOLOGY },
    { runId: 'run-1', epoch: 1, sourceProof: PROOF, receipts: RECEIPTS, mapping: MAPPING, topology: null },
    { runId: 'run-1', epoch: 0, sourceProof: PROOF, receipts: RECEIPTS, mapping: MAPPING, topology: TOPOLOGY },
    { runId: 'run-1', epoch: 1, sourceProof: PROOF, receipts: RECEIPTS, mapping: MAPPING, topology: TOPOLOGY, requestId: '' },
  ]) {
    assert.throws(() => store.publishCheckpoint(bad), ValidationError, JSON.stringify(bad))
  }
  store.close()
})

test('abortCapture records aborted or blocked outcomes and preserves existing receipts and mapping', (t) => {
  const store = openTest(tempPath(t))
  store.createRun(RUN)

  // Aborted with resume verified: run returns to source.
  const first = store.beginCapture({ runId: 'run-1', requestId: 'req-1', proof: PROOF, topology: TOPOLOGY })
  store.saveCheckpoint({
    runId: 'run-1',
    epoch: first.epoch,
    status: 'pending',
    sourceProof: PROOF,
    receipts: RECEIPTS,
    mapping: MAPPING,
    topology: TOPOLOGY,
  })
  const aborted = store.abortCapture({
    runId: 'run-1',
    epoch: first.epoch,
    status: 'aborted',
    reason: 'injected failure',
    resumed: true,
  })
  assert.equal(aborted.status, 'aborted')
  assert.equal(aborted.publicationTime, null)
  assert.deepEqual(aborted.receipts, RECEIPTS)
  assert.deepEqual(aborted.mapping, MAPPING)
  assert.equal(store.getRun('run-1').phase, 'source')
  const abortedEvent = store.events('run-1').filter(item => item.type === 'capture.aborted').at(-1)
  assert.equal(abortedEvent.op, null)
  assert.deepEqual(abortedEvent.data, {
    epoch: 1,
    reason: 'injected failure',
    resumed: true,
    receipts: RECEIPTS,
    mapping: MAPPING,
  })

  // Blocked: run is left blocked, new receipts and mapping are stored.
  const second = store.beginCapture({ runId: 'run-1', requestId: 'req-2', proof: PROOF, topology: TOPOLOGY })
  assert.equal(second.epoch, 2)
  const newReceipts = { app: { role: 'app', epoch: 2 }, db: { role: 'db', epoch: 2 } }
  const newMapping = { app: { point: 'pnt-2' }, db: { point: 'pnt-3' } }
  const blocked = store.abortCapture({
    runId: 'run-1',
    epoch: 2,
    status: 'blocked',
    reason: 'cannot prove resume',
    receipts: newReceipts,
    mapping: newMapping,
    resumed: false,
  })
  assert.equal(blocked.status, 'blocked')
  assert.deepEqual(blocked.receipts, newReceipts)
  assert.deepEqual(blocked.mapping, newMapping)
  assert.equal(store.getRun('run-1').phase, 'blocked')
  const blockedEvent = store.events('run-1').filter(item => item.type === 'capture.blocked').at(-1)
  assert.deepEqual(blockedEvent.data, {
    epoch: 2,
    reason: 'cannot prove resume',
    resumed: false,
    receipts: newReceipts,
    mapping: newMapping,
  })

  // A blocked run cannot start a new capture.
  assert.throws(
    () => store.beginCapture({ runId: 'run-1', proof: PROOF }),
    error => error instanceof ValidationError && error.code === 'invalid',
  )

  // Aborting a ready checkpoint is refused.
  store.saveCheckpoint({ runId: 'run-1', epoch: 3, status: 'capturing' })
  store.publishCheckpoint({
    runId: 'run-1',
    epoch: 3,
    sourceProof: PROOF,
    receipts: RECEIPTS,
    mapping: MAPPING,
    topology: TOPOLOGY,
  })
  assert.throws(
    () => store.abortCapture({
      runId: 'run-1',
      epoch: 3,
      status: 'aborted',
      reason: 'too late',
      resumed: true,
    }),
    ImmutableError,
  )

  // Validation and lookup errors.
  assert.throws(
    () => store.abortCapture({ runId: 'run-1', epoch: 1, status: 'ready', reason: 'x', resumed: true }),
    ValidationError,
  )
  assert.throws(
    () => store.abortCapture({ runId: 'run-1', epoch: 1, status: 'aborted', reason: '', resumed: true }),
    ValidationError,
  )
  assert.throws(
    () => store.abortCapture({ runId: 'run-1', epoch: 1, status: 'aborted', reason: 'x', resumed: 'yes' }),
    ValidationError,
  )
  assert.throws(
    () => store.abortCapture({ runId: 'run-1', epoch: 99, status: 'aborted', reason: 'x', resumed: true }),
    NotFoundError,
  )
  store.close()
})
