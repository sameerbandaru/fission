import { createHash, randomUUID } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import { validateCommand, validateDebit } from '../domain/contracts.mjs'
import { validateWorkload } from '../domain/workload.mjs'
import { endingSteps, isContentionEnding } from '../domain/contention.mjs'

const OPERATION_STATES = ['queued', 'running', 'succeeded', 'failed', 'blocked', 'unknown']
const CHECKPOINT_STATUSES = ['capturing', 'pending', 'ready', 'aborted', 'failed', 'blocked']
const TERMINAL_CHECKPOINT_STATUSES = ['aborted', 'blocked', 'failed']
const DECISIONS = [
  'commit', 'rollback', 'extra',
  'a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit',
]

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

export class StoreError extends Error {
  constructor(message, code) {
    super(message)
    this.name = new.target.name
    this.code = code
  }
}

export class WriterLockedError extends StoreError {
  constructor(message = 'another writer holds the store lock') {
    super(message, 'writer-locked')
  }
}

export class ReadOnlyError extends StoreError {
  constructor(message = 'store is open read-only') {
    super(message, 'read-only')
  }
}

export class RevisionConflictError extends StoreError {
  constructor(message = 'run revision conflict') {
    super(message, 'revision-conflict')
  }
}

export class RequestConflictError extends StoreError {
  constructor(message = 'request ID was already used with a different payload') {
    super(message, 'request-conflict')
  }
}

export class NotFoundError extends StoreError {
  constructor(message = 'record not found') {
    super(message, 'not-found')
  }
}

export class ImmutableError extends StoreError {
  constructor(message = 'record is immutable') {
    super(message, 'immutable')
  }
}

export class ValidationError extends StoreError {
  constructor(message = 'invalid input') {
    super(message, 'invalid')
  }
}

// ---------------------------------------------------------------------------
// Migrations
// ---------------------------------------------------------------------------

const MIGRATIONS = [
  {
    version: 1,
    up(db) {
      db.exec(`
        CREATE TABLE runs (
          id TEXT PRIMARY KEY,
          revision INTEGER NOT NULL DEFAULT 0,
          phase TEXT NOT NULL,
          image_digest TEXT NOT NULL,
          cluster_id TEXT NOT NULL,
          source_app TEXT NOT NULL,
          source_db TEXT NOT NULL,
          next_epoch INTEGER NOT NULL DEFAULT 1,
          opening_amount INTEGER NOT NULL DEFAULT 1000,
          debit INTEGER NOT NULL,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE operations (
          request_id TEXT PRIMARY KEY,
          input_digest TEXT NOT NULL,
          run_id TEXT NOT NULL REFERENCES runs(id),
          expected_revision INTEGER NOT NULL,
          state TEXT NOT NULL,
          revision INTEGER NOT NULL,
          payload TEXT NOT NULL,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          error TEXT
        );

        CREATE TABLE resources (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          operation_id TEXT,
          logical_name TEXT NOT NULL,
          cluster TEXT,
          kind TEXT NOT NULL,
          provider_id TEXT NOT NULL,
          dependencies TEXT NOT NULL DEFAULT '[]',
          owner_evidence TEXT,
          lifecycle TEXT NOT NULL DEFAULT 'created',
          created_at TEXT NOT NULL,
          UNIQUE(kind, provider_id)
        );

        CREATE TABLE checkpoints (
          run_id TEXT NOT NULL REFERENCES runs(id),
          epoch INTEGER NOT NULL,
          status TEXT NOT NULL,
          source_proof TEXT,
          receipts TEXT,
          mapping TEXT,
          topology TEXT,
          publication_time TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          PRIMARY KEY(run_id, epoch)
        );

        CREATE TABLE branches (
          branch_id TEXT PRIMARY KEY,
          run_id TEXT NOT NULL REFERENCES runs(id),
          checkpoint_id TEXT,
          network_id TEXT,
          mapping TEXT,
          matched_proof TEXT,
          decision_intent TEXT,
          decision_receipt TEXT,
          final_observer INTEGER,
          state TEXT NOT NULL DEFAULT 'created',
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE events (
          run_id TEXT NOT NULL REFERENCES runs(id),
          seq INTEGER NOT NULL,
          operation_id TEXT,
          at TEXT NOT NULL,
          type TEXT NOT NULL,
          data TEXT NOT NULL,
          PRIMARY KEY(run_id, seq)
        );

        CREATE TABLE outbox (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          operation_id TEXT NOT NULL,
          kind TEXT NOT NULL,
          payload TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          dispatched_at TEXT,
          error TEXT
        );

        CREATE TABLE writer_lock (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          owner TEXT NOT NULL,
          pid INTEGER NOT NULL,
          acquired_at TEXT NOT NULL
        );
      `)
    },
  },
  {
    // F77: add the contention workload without touching existing pair rows.
    // Existing journals default to workload='pair' and null workload_spec, so
    // mapRun keeps returning the exact v1 shape for pair runs.
    version: 2,
    up(db) {
      db.exec(`
        ALTER TABLE runs ADD COLUMN workload TEXT NOT NULL DEFAULT 'pair';
        ALTER TABLE runs ADD COLUMN workload_spec TEXT;
      `)
    },
  },
  {
    // F81: durable ordered steps for a reserved multi-session contention ending.
    version: 3,
    up(db) {
      db.exec(`
        CREATE TABLE branch_steps (
          branch_id TEXT NOT NULL REFERENCES branches(branch_id),
          step_index INTEGER NOT NULL,
          step_id TEXT NOT NULL,
          state TEXT NOT NULL,
          intent TEXT,
          receipt TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          PRIMARY KEY(branch_id, step_index)
        );
      `)
    },
  },
  {
    // F88: opt-in framed transport and proof version for contention runs.
    // Older runs keep relay transport and proof version 1.
    version: 4,
    up(db) {
      db.exec(`
        ALTER TABLE runs ADD COLUMN transport TEXT NOT NULL DEFAULT 'relay';
        ALTER TABLE runs ADD COLUMN proof_version INTEGER NOT NULL DEFAULT 1;
      `)
    },
  },
]

export const SCHEMA_VERSION = MIGRATIONS[MIGRATIONS.length - 1].version
export const LATEST_SCHEMA_VERSION = SCHEMA_VERSION

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function requireObject(value, label) {
  if (!isPlainObject(value)) throw new ValidationError(`${label} must be an object`)
  return value
}

function requireString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ValidationError(`${label} must be a non-empty string`)
  }
  return value
}

function requireInteger(value, label, min = 0) {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min) {
    throw new ValidationError(`${label} must be an integer >= ${min}`)
  }
  return value
}

function requireOneOf(value, allowed, label) {
  if (typeof value !== 'string' || !allowed.includes(value)) {
    throw new ValidationError(`${label} must be one of ${allowed.join(', ')}`)
  }
  return value
}

function toJson(value, label) {
  let text
  try {
    text = JSON.stringify(value)
  } catch {
    throw new ValidationError(`${label} must be JSON-serializable`)
  }
  if (text === undefined) throw new ValidationError(`${label} must be JSON-serializable`)
  return text
}

function parseJson(text) {
  return JSON.parse(text)
}

function parseJsonOrNull(text) {
  return text === null || text === undefined ? null : JSON.parse(text)
}

function canonicalStringify(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) {
    return `[${value.map(item => canonicalStringify(item === undefined ? null : item)).join(',')}]`
  }
  const keys = Object.keys(value)
    .filter(key => value[key] !== undefined)
    .sort()
  return `{${keys.map(key => `${JSON.stringify(key)}:${canonicalStringify(value[key])}`).join(',')}}`
}

function isPidAlive(pid) {
  if (typeof pid !== 'number' || !Number.isInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    // ESRCH means no such process. Anything else (e.g. EPERM) means it exists.
    return error?.code !== 'ESRCH'
  }
}

function isMemoryPath(path) {
  return path === ':memory:' || path.startsWith('file::memory:') || path.includes('mode=memory')
}

// ---------------------------------------------------------------------------
// Row mappers (SQLite columns -> plain camelCase JS objects)
// ---------------------------------------------------------------------------

function mapRun(row) {
  if (row.workload === 'contention') {
    const spec = parseJsonOrNull(row.workload_spec)
    if (!isPlainObject(spec) || !isPlainObject(spec.source) || !Array.isArray(spec.sessions)) {
      throw new ValidationError(`run ${row.id} has invalid contention workload data`)
    }
    return {
      id: row.id,
      revision: Number(row.revision),
      phase: row.phase,
      imageDigest: row.image_digest,
      clusterId: row.cluster_id,
      workload: 'contention',
      transport: row.transport ?? 'relay',
      proofVersion: Number(row.proof_version ?? 1),
      source: spec.source,
      sessions: spec.sessions,
      nextEpoch: Number(row.next_epoch),
      openingAmount: Number(row.opening_amount),
      debit: Number(row.debit),
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    }
  }
  return {
    id: row.id,
    revision: Number(row.revision),
    phase: row.phase,
    imageDigest: row.image_digest,
    clusterId: row.cluster_id,
    source: { app: row.source_app, db: row.source_db },
    nextEpoch: Number(row.next_epoch),
    openingAmount: Number(row.opening_amount),
    debit: Number(row.debit),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function mapOperation(row) {
  return {
    requestId: row.request_id,
    inputDigest: row.input_digest,
    runId: row.run_id,
    expectedRevision: Number(row.expected_revision),
    state: row.state,
    revision: Number(row.revision),
    payload: parseJson(row.payload),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    error: row.error ?? null,
  }
}

function mapResource(row) {
  return {
    id: Number(row.id),
    operationId: row.operation_id ?? null,
    logicalName: row.logical_name,
    cluster: row.cluster ?? null,
    kind: row.kind,
    providerId: row.provider_id,
    dependencies: parseJson(row.dependencies),
    ownerEvidence: parseJsonOrNull(row.owner_evidence),
    lifecycle: row.lifecycle,
    createdAt: row.created_at,
  }
}

function mapCheckpoint(row) {
  return {
    runId: row.run_id,
    epoch: Number(row.epoch),
    status: row.status,
    sourceProof: parseJsonOrNull(row.source_proof),
    receipts: parseJsonOrNull(row.receipts),
    mapping: parseJsonOrNull(row.mapping),
    topology: parseJsonOrNull(row.topology),
    publicationTime: row.publication_time ?? null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function mapBranch(row) {
  return {
    branchId: row.branch_id,
    runId: row.run_id,
    checkpointId: row.checkpoint_id ?? null,
    networkId: row.network_id ?? null,
    mapping: parseJsonOrNull(row.mapping),
    matchedProof: parseJsonOrNull(row.matched_proof),
    decisionIntent: parseJsonOrNull(row.decision_intent),
    decisionReceipt: parseJsonOrNull(row.decision_receipt),
    finalObserver: row.final_observer === null || row.final_observer === undefined ? null : Number(row.final_observer),
    state: row.state,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function mapStep(row) {
  return {
    branchId: row.branch_id,
    stepIndex: Number(row.step_index),
    stepId: row.step_id,
    state: row.state,
    intent: parseJsonOrNull(row.intent),
    receipt: parseJsonOrNull(row.receipt),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

function mapEvent(row) {
  return {
    run: row.run_id,
    seq: Number(row.seq),
    op: row.operation_id ?? null,
    at: row.at,
    type: row.type,
    data: parseJson(row.data),
  }
}

function mapOutbox(row) {
  return {
    id: Number(row.id),
    operationId: row.operation_id,
    kind: row.kind,
    payload: parseJson(row.payload),
    state: row.state,
    attempts: Number(row.attempts),
    createdAt: row.created_at,
    dispatchedAt: row.dispatched_at ?? null,
    error: row.error ?? null,
  }
}

// ---------------------------------------------------------------------------
// Migration runner
// ---------------------------------------------------------------------------

function applyMigrations(db, now) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      version INTEGER PRIMARY KEY,
      applied_at TEXT NOT NULL
    )
  `)
  const applied = new Set(db.prepare('SELECT version FROM schema_migrations').all().map(row => Number(row.version)))
  for (const migration of MIGRATIONS) {
    if (applied.has(migration.version)) continue
    db.exec('BEGIN IMMEDIATE')
    let committed = false
    try {
      // Re-check inside the write transaction in case another process migrated first.
      const present = db.prepare('SELECT 1 AS found FROM schema_migrations WHERE version = ?').get(migration.version)
      if (!present) {
        migration.up(db)
        db.prepare('INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)').run(migration.version, now())
      }
      db.exec('COMMIT')
      committed = true
    } catch (error) {
      if (!committed) {
        try {
          db.exec('ROLLBACK')
        } catch {}
      }
      throw error
    }
  }
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

class Store {
  #db
  #memory
  #writer
  #now
  #ownerId
  #hooks
  #closed = false

  constructor({ db, memory, writer, now, ownerId, hooks }) {
    this.#db = db
    this.#memory = memory
    this.#writer = writer
    this.#now = now
    this.#ownerId = ownerId
    this.#hooks = hooks
  }

  // -- lifecycle ------------------------------------------------------------

  #ensureOpen() {
    if (this.#closed) {
      const error = new Error('store is closed')
      error.code = 'closed'
      throw error
    }
  }

  #requireWritable() {
    this.#ensureOpen()
    if (!this.#writer) throw new ReadOnlyError('store was opened read-only (writer: false)')
  }

  #timestamp() {
    const value = this.#now()
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new ValidationError('now() must return a non-empty ISO-8601 UTC timestamp string')
    }
    return value
  }

  #assertLockHeld() {
    if (!this.#writer || this.#memory) return
    const row = this.#db.prepare('SELECT owner, pid FROM writer_lock WHERE id = 1').get()
    if (!row || row.owner !== this.#ownerId) {
      const held = row ? ` (now held by ${row.owner}, pid ${row.pid})` : ''
      throw new WriterLockedError(`writer lock is no longer held by ${this.#ownerId}${held}`)
    }
  }

  #mutate(fn) {
    this.#requireWritable()
    const db = this.#db
    db.exec('BEGIN IMMEDIATE')
    let committed = false
    try {
      const result = fn()
      this.#assertLockHeld()
      const beforeCommit = this.#hooks.beforeCommit
      if (beforeCommit) beforeCommit()
      db.exec('COMMIT')
      committed = true
      const afterCommit = this.#hooks.afterCommit
      if (afterCommit) afterCommit()
      return result
    } catch (error) {
      if (!committed) {
        try {
          db.exec('ROLLBACK')
        } catch {}
      }
      throw error
    }
  }

  #read(fn) {
    this.#ensureOpen()
    const db = this.#db
    db.exec('BEGIN')
    try {
      const result = fn()
      db.exec('COMMIT')
      return result
    } catch (error) {
      try {
        db.exec('ROLLBACK')
      } catch {}
      throw error
    }
  }

  acquireWriterLock() {
    this.#ensureOpen()
    const db = this.#db
    db.exec('BEGIN IMMEDIATE')
    let committed = false
    try {
      const row = db.prepare('SELECT owner, pid FROM writer_lock WHERE id = 1').get()
      if (row && row.owner !== this.#ownerId && isPidAlive(Number(row.pid))) {
        throw new WriterLockedError(
          `writer lock held by owner ${row.owner} (pid ${row.pid})`,
        )
      }
      db.prepare(
        `INSERT INTO writer_lock (id, owner, pid, acquired_at) VALUES (1, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET
           owner = excluded.owner,
           pid = excluded.pid,
           acquired_at = excluded.acquired_at`,
      ).run(this.#ownerId, process.pid, this.#timestamp())
      db.exec('COMMIT')
      committed = true
    } catch (error) {
      if (!committed) {
        try {
          db.exec('ROLLBACK')
        } catch {}
      }
      throw error
    }
  }

  close() {
    if (this.#closed) return
    this.#closed = true
    try {
      if (this.#writer && !this.#memory) {
        try {
          this.#db.exec('BEGIN IMMEDIATE')
          let committed = false
          try {
            this.#db.prepare('DELETE FROM writer_lock WHERE id = 1 AND owner = ?').run(this.#ownerId)
            this.#db.exec('COMMIT')
            committed = true
          } catch {
            if (!committed) {
              try {
                this.#db.exec('ROLLBACK')
              } catch {}
            }
          }
        } catch {}
      }
    } finally {
      try {
        this.#db.close()
      } catch {}
    }
  }

  schemaVersion() {
    this.#ensureOpen()
    const row = this.#db.prepare('SELECT COUNT(*) AS count FROM schema_migrations').get()
    return Number(row.count)
  }

  // -- internal lookups -----------------------------------------------------

  #runRow(id) {
    const row = this.#db.prepare('SELECT * FROM runs WHERE id = ?').get(id)
    if (!row) throw new NotFoundError(`run ${id} not found`)
    return row
  }

  #runById(id) {
    return mapRun(this.#runRow(id))
  }

  #operationById(requestId) {
    const row = this.#db.prepare('SELECT * FROM operations WHERE request_id = ?').get(requestId)
    if (!row) throw new NotFoundError(`operation ${requestId} not found`)
    return mapOperation(row)
  }

  #branchById(branchId) {
    const row = this.#db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
    if (!row) throw new NotFoundError(`branch ${branchId} not found`)
    return mapBranch(row)
  }

  #insertEvent(runId, type, data, operationId) {
    const db = this.#db
    const row = db.prepare('SELECT COALESCE(MAX(seq), 0) AS seq FROM events WHERE run_id = ?').get(runId)
    const seq = Number(row.seq) + 1
    const at = this.#timestamp()
    db.prepare(
      'INSERT INTO events (run_id, seq, operation_id, at, type, data) VALUES (?, ?, ?, ?, ?, ?)',
    ).run(runId, seq, operationId, at, type, JSON.stringify(data))
    return { run: runId, seq, op: operationId, at, type, data }
  }

  // -- runs -----------------------------------------------------------------

  createRun(input) {
    this.#requireWritable()
    const {
      id, imageDigest, clusterId, source, debit, openingAmount = 1000, workload, sessions,
      transport,
    } = requireObject(input, 'createRun')
    requireString(id, 'run.id')
    requireString(imageDigest, 'run.imageDigest')
    requireString(clusterId, 'run.clusterId')
    let spec
    try {
      spec = validateWorkload({ workload, source, sessions, transport })
    } catch (error) {
      throw new ValidationError(error.message)
    }
    try {
      validateDebit(debit)
    } catch (error) {
      throw new ValidationError(error.message)
    }
    if (openingAmount !== 1000) throw new ValidationError('run.openingAmount must be 1000')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT id FROM runs WHERE id = ?').get(id)
      if (existing) throw new ValidationError(`run ${id} already exists`)
      const at = this.#timestamp()
      if (spec.kind === 'contention') {
        const workloadSpec = JSON.stringify({ source: spec.source, sessions: spec.sessions })
        const proofVersion = spec.transport === 'framed' ? 2 : 1
        db.prepare(
          `INSERT INTO runs (
             id, revision, phase, image_digest, cluster_id, source_app, source_db,
             next_epoch, opening_amount, debit, created_at, updated_at, workload, workload_spec,
             transport, proof_version
           ) VALUES (?, 0, 'source', ?, ?, ?, ?, 1, ?, ?, ?, ?, 'contention', ?, ?, ?)`,
        ).run(
          id, imageDigest, clusterId, spec.source['app-a'], spec.source.db,
          openingAmount, debit, at, at, workloadSpec, spec.transport, proofVersion,
        )
        this.#insertEvent(
          id,
          'run.created',
          {
            workload: 'contention',
            transport: spec.transport,
            proofVersion,
            imageDigest,
            clusterId,
            source: spec.source,
            sessions: spec.sessions,
            debit,
            openingAmount,
          },
          null,
        )
      } else {
        db.prepare(
          `INSERT INTO runs (
             id, revision, phase, image_digest, cluster_id, source_app, source_db,
             next_epoch, opening_amount, debit, created_at, updated_at
           ) VALUES (?, 0, 'source', ?, ?, ?, ?, 1, ?, ?, ?, ?)`,
        ).run(id, imageDigest, clusterId, spec.source.app, spec.source.db, openingAmount, debit, at, at)
        this.#insertEvent(
          id,
          'run.created',
          {
            imageDigest,
            clusterId,
            source: { app: spec.source.app, db: spec.source.db },
            debit,
            openingAmount,
          },
          null,
        )
      }
      return this.#runById(id)
    })
  }

  getRun(id) {
    this.#ensureOpen()
    requireString(id, 'run id')
    return this.#runById(id)
  }

  // -- events ---------------------------------------------------------------

  events(runId, options = {}) {
    this.#ensureOpen()
    requireString(runId, 'runId')
    requireObject(options, 'events options')
    const { after = 0 } = options
    requireInteger(after, 'after', 0)
    this.#runRow(runId)
    return this.#db
      .prepare('SELECT * FROM events WHERE run_id = ? AND seq > ? ORDER BY seq ASC')
      .all(runId, after)
      .map(mapEvent)
  }

  appendEvent(runId, type, data = {}, options = {}) {
    this.#requireWritable()
    requireString(runId, 'runId')
    requireString(type, 'event type')
    requireObject(data, 'event data')
    requireObject(options, 'appendEvent options')
    const { operationId = null } = options
    if (operationId !== null) requireString(operationId, 'operationId')
    toJson(data, 'event data')
    return this.#mutate(() => {
      this.#runRow(runId)
      return this.#insertEvent(runId, type, data, operationId)
    })
  }

  // -- snapshot -------------------------------------------------------------

  snapshot(runId) {
    this.#ensureOpen()
    requireString(runId, 'runId')
    return this.#read(() => {
      const db = this.#db
      const run = this.#runById(runId)
      return {
        run,
        operations: db
          .prepare('SELECT * FROM operations WHERE run_id = ? ORDER BY revision ASC, created_at ASC')
          .all(runId)
          .map(mapOperation),
        resources: db.prepare('SELECT * FROM resources ORDER BY id ASC').all().map(mapResource),
        checkpoints: db
          .prepare('SELECT * FROM checkpoints WHERE run_id = ? ORDER BY epoch ASC')
          .all(runId)
          .map(mapCheckpoint),
        branches: db
          .prepare('SELECT * FROM branches WHERE run_id = ? ORDER BY branch_id ASC')
          .all(runId)
          .map(row => run.workload === 'contention'
            ? { ...mapBranch(row), steps: this.branchSteps(row.branch_id) }
            : mapBranch(row)),
        events: db
          .prepare('SELECT * FROM events WHERE run_id = ? ORDER BY seq ASC')
          .all(runId)
          .map(mapEvent),
        outbox: db.prepare('SELECT * FROM outbox ORDER BY id ASC').all().map(mapOutbox),
      }
    })
  }

  // -- commands / operations ------------------------------------------------

  submitCommand(input) {
    this.#requireWritable()
    requireObject(input, 'command')
    const { version: _ignoredVersion, requestId, runId, expectedRevision, type, ...payload } = input
    const command = { version: 1, requestId, runId, expectedRevision, type, ...payload }
    try {
      validateCommand(command)
    } catch (error) {
      throw new ValidationError(error.message)
    }
    const digest = createHash('sha256').update(canonicalStringify(command)).digest('hex')
    const payloadText = JSON.stringify(command)
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM operations WHERE request_id = ?').get(requestId)
      if (existing) {
        if (existing.input_digest !== digest) {
          throw new RequestConflictError(
            `request ${requestId} was already accepted with a different payload`,
          )
        }
        return {
          operation: mapOperation(existing),
          duplicate: true,
          run: this.#runById(existing.run_id),
        }
      }
      const run = this.#runById(runId)
      if (run.revision !== expectedRevision) {
        throw new RevisionConflictError(
          `expected revision ${expectedRevision} does not match current revision ${run.revision}`,
        )
      }
      const revision = run.revision + 1
      const at = this.#timestamp()
      db.prepare('UPDATE runs SET revision = ?, updated_at = ? WHERE id = ?').run(revision, at, runId)
      db.prepare(
        `INSERT INTO operations (
           request_id, input_digest, run_id, expected_revision, state, revision,
           payload, created_at, updated_at, error
         ) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?, NULL)`,
      ).run(requestId, digest, runId, expectedRevision, revision, payloadText, at, at)
      db.prepare(
        `INSERT INTO outbox (operation_id, kind, payload, state, attempts, created_at)
         VALUES (?, ?, ?, 'pending', 0, ?)`,
      ).run(requestId, type, payloadText, at)
      this.#insertEvent(
        runId,
        'command.accepted',
        { type, revision, requestId },
        requestId,
      )
      return {
        operation: this.#operationById(requestId),
        duplicate: false,
        run: this.#runById(runId),
      }
    })
  }

  getOperation(requestId) {
    this.#ensureOpen()
    requireString(requestId, 'requestId')
    return this.#operationById(requestId)
  }

  setOperationState(requestId, state, options = {}) {
    this.#requireWritable()
    requireString(requestId, 'requestId')
    requireOneOf(state, OPERATION_STATES, 'state')
    requireObject(options, 'setOperationState options')
    const { error = null, eventType } = options
    if (error !== null) requireString(error, 'error')
    if (eventType !== undefined) requireString(eventType, 'eventType')
    return this.#mutate(() => {
      const existing = this.#operationById(requestId)
      const at = this.#timestamp()
      this.#db
        .prepare('UPDATE operations SET state = ?, error = ?, updated_at = ? WHERE request_id = ?')
        .run(state, error, at, requestId)
      this.#insertEvent(
        existing.runId,
        eventType ?? `operation.${state}`,
        { state, error },
        requestId,
      )
      return this.#operationById(requestId)
    })
  }

  // -- outbox ---------------------------------------------------------------

  pendingOutbox() {
    this.#ensureOpen()
    return this.#db
      .prepare("SELECT * FROM outbox WHERE state = 'pending' ORDER BY id ASC")
      .all()
      .map(mapOutbox)
  }

  markOutboxDispatched(id) {
    this.#requireWritable()
    requireInteger(id, 'outbox id', 1)
    return this.#mutate(() => {
      const db = this.#db
      const row = db.prepare('SELECT * FROM outbox WHERE id = ?').get(id)
      if (!row) throw new NotFoundError(`outbox entry ${id} not found`)
      if (row.state === 'dispatched') return mapOutbox(row)
      db.prepare(
        "UPDATE outbox SET state = 'dispatched', attempts = attempts + 1, dispatched_at = ? WHERE id = ?",
      ).run(this.#timestamp(), id)
      return mapOutbox(db.prepare('SELECT * FROM outbox WHERE id = ?').get(id))
    })
  }

  markOutboxFailed(id, error) {
    this.#requireWritable()
    requireInteger(id, 'outbox id', 1)
    return this.#mutate(() => {
      const db = this.#db
      const row = db.prepare('SELECT * FROM outbox WHERE id = ?').get(id)
      if (!row) throw new NotFoundError(`outbox entry ${id} not found`)
      db.prepare(
        "UPDATE outbox SET state = 'failed', attempts = attempts + 1, error = ? WHERE id = ?",
      ).run(String(error), id)
      return mapOutbox(db.prepare('SELECT * FROM outbox WHERE id = ?').get(id))
    })
  }

  // -- resources ------------------------------------------------------------

  addResource(input) {
    this.#requireWritable()
    const {
      operationId = null,
      logicalName,
      cluster = null,
      kind,
      providerId,
      dependencies = [],
      ownerEvidence = null,
      lifecycle = 'created',
    } = requireObject(input, 'addResource')
    if (operationId !== null) requireString(operationId, 'operationId')
    requireString(logicalName, 'logicalName')
    if (cluster !== null) requireString(cluster, 'cluster')
    requireString(kind, 'kind')
    requireString(providerId, 'providerId')
    if (!Array.isArray(dependencies)) throw new ValidationError('dependencies must be an array')
    requireString(lifecycle, 'lifecycle')
    const dependenciesText = toJson(dependencies, 'dependencies')
    const evidenceText = ownerEvidence === null ? null : toJson(ownerEvidence, 'ownerEvidence')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db
        .prepare('SELECT * FROM resources WHERE kind = ? AND provider_id = ?')
        .get(kind, providerId)
      if (existing) return mapResource(existing)
      const result = db
        .prepare(
          `INSERT INTO resources (
             operation_id, logical_name, cluster, kind, provider_id, dependencies,
             owner_evidence, lifecycle, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(operationId, logicalName, cluster, kind, providerId, dependenciesText, evidenceText, lifecycle, this.#timestamp())
      const row = db.prepare('SELECT * FROM resources WHERE id = ?').get(Number(result.lastInsertRowid))
      return mapResource(row)
    })
  }

  resources() {
    this.#ensureOpen()
    return this.#db.prepare('SELECT * FROM resources ORDER BY id ASC').all().map(mapResource)
  }

  setResourceLifecycle(kind, providerId, lifecycle) {
    this.#requireWritable()
    requireString(kind, 'kind')
    requireString(providerId, 'providerId')
    requireString(lifecycle, 'lifecycle')
    return this.#mutate(() => {
      const db = this.#db
      const result = db
        .prepare('UPDATE resources SET lifecycle = ? WHERE kind = ? AND provider_id = ?')
        .run(lifecycle, kind, providerId)
      if (Number(result.changes) === 0) {
        throw new NotFoundError(`resource ${kind}/${providerId} not found`)
      }
      return mapResource(
        db.prepare('SELECT * FROM resources WHERE kind = ? AND provider_id = ?').get(kind, providerId),
      )
    })
  }

  // -- checkpoints ----------------------------------------------------------

  saveCheckpoint(input) {
    this.#requireWritable()
    const {
      runId,
      epoch,
      status,
      sourceProof = null,
      receipts = null,
      mapping = null,
      topology = null,
    } = requireObject(input, 'saveCheckpoint')
    requireString(runId, 'runId')
    requireInteger(epoch, 'epoch', 1)
    requireOneOf(status, CHECKPOINT_STATUSES, 'status')
    if (status === 'ready') {
      for (const [label, value] of [
        ['sourceProof', sourceProof],
        ['receipts', receipts],
        ['mapping', mapping],
        ['topology', topology],
      ]) {
        if (value === null || value === undefined) {
          throw new ValidationError(`${label} is required when checkpoint status is ready`)
        }
      }
    }
    const sourceProofText = sourceProof === null ? null : toJson(sourceProof, 'sourceProof')
    const receiptsText = receipts === null ? null : toJson(receipts, 'receipts')
    const mappingText = mapping === null ? null : toJson(mapping, 'mapping')
    const topologyText = topology === null ? null : toJson(topology, 'topology')
    return this.#mutate(() => {
      const db = this.#db
      this.#runRow(runId)
      const existing = db
        .prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?')
        .get(runId, epoch)
      if (existing && existing.status === 'ready') {
        throw new ImmutableError(`checkpoint ${runId} epoch ${epoch} is ready and immutable`)
      }
      if (existing && status === 'ready' && TERMINAL_CHECKPOINT_STATUSES.includes(existing.status)) {
        throw new ImmutableError(
          `checkpoint ${runId} epoch ${epoch} is ${existing.status} and cannot become ready`,
        )
      }
      const at = this.#timestamp()
      let publicationTime = existing ? existing.publication_time : null
      if (status === 'ready' && publicationTime === null) publicationTime = at
      if (existing) {
        db.prepare(
          `UPDATE checkpoints
             SET status = ?, source_proof = ?, receipts = ?, mapping = ?, topology = ?,
                 publication_time = ?, updated_at = ?
             WHERE run_id = ? AND epoch = ?`,
        ).run(status, sourceProofText, receiptsText, mappingText, topologyText, publicationTime, at, runId, epoch)
      } else {
        db.prepare(
          `INSERT INTO checkpoints (
             run_id, epoch, status, source_proof, receipts, mapping, topology,
             publication_time, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(runId, epoch, status, sourceProofText, receiptsText, mappingText, topologyText, publicationTime, at, at)
      }
      this.#insertEvent(runId, `checkpoint.${status}`, { epoch, status }, null)
      return mapCheckpoint(
        db.prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?').get(runId, epoch),
      )
    })
  }

  beginCapture(input) {
    this.#requireWritable()
    const {
      runId,
      requestId = null,
      proof,
      topology = null,
    } = requireObject(input, 'beginCapture')
    requireString(runId, 'runId')
    if (requestId !== null) requireString(requestId, 'requestId')
    requireObject(proof, 'proof')
    if (topology !== null) requireObject(topology, 'topology')
    const proofText = toJson(proof, 'proof')
    const topologyText = topology === null ? null : toJson(topology, 'topology')
    return this.#mutate(() => {
      const db = this.#db
      const run = this.#runById(runId)
      if (run.phase !== 'source' && run.phase !== 'ready') {
        throw new ValidationError(`run ${runId} phase ${run.phase} cannot begin a capture`)
      }
      const epoch = run.nextEpoch
      const at = this.#timestamp()
      db.prepare(
        "UPDATE runs SET next_epoch = ?, phase = 'capturing', updated_at = ? WHERE id = ?",
      ).run(epoch + 1, at, runId)
      db.prepare(
        `INSERT INTO checkpoints (
           run_id, epoch, status, source_proof, receipts, mapping, topology,
           publication_time, created_at, updated_at
         ) VALUES (?, ?, 'capturing', ?, NULL, NULL, ?, NULL, ?, ?)`,
      ).run(runId, epoch, proofText, topologyText, at, at)
      this.#insertEvent(runId, 'capture.started', { epoch, proof, topology }, requestId)
      return {
        epoch,
        run: this.#runById(runId),
        checkpoint: mapCheckpoint(
          db.prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?').get(runId, epoch),
        ),
      }
    })
  }

  publishCheckpoint(input) {
    this.#requireWritable()
    const {
      runId,
      epoch,
      sourceProof,
      receipts,
      mapping,
      topology,
      requestId = null,
    } = requireObject(input, 'publishCheckpoint')
    requireString(runId, 'runId')
    requireInteger(epoch, 'epoch', 1)
    requireObject(sourceProof, 'sourceProof')
    requireObject(receipts, 'receipts')
    requireObject(mapping, 'mapping')
    requireObject(topology, 'topology')
    if (requestId !== null) requireString(requestId, 'requestId')
    const sourceProofText = toJson(sourceProof, 'sourceProof')
    const receiptsText = toJson(receipts, 'receipts')
    const mappingText = toJson(mapping, 'mapping')
    const topologyText = toJson(topology, 'topology')
    return this.#mutate(() => {
      const db = this.#db
      this.#runRow(runId)
      const existing = db
        .prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?')
        .get(runId, epoch)
      if (!existing) throw new NotFoundError(`checkpoint ${runId} epoch ${epoch} not found`)
      if (existing.status === 'ready') {
        throw new ImmutableError(`checkpoint ${runId} epoch ${epoch} is ready and immutable`)
      }
      if (TERMINAL_CHECKPOINT_STATUSES.includes(existing.status)) {
        throw new ImmutableError(
          `checkpoint ${runId} epoch ${epoch} is ${existing.status} and cannot become ready`,
        )
      }
      const at = this.#timestamp()
      db.prepare(
        `UPDATE checkpoints
           SET status = 'ready', source_proof = ?, receipts = ?, mapping = ?, topology = ?,
               publication_time = ?, updated_at = ?
           WHERE run_id = ? AND epoch = ?`,
      ).run(sourceProofText, receiptsText, mappingText, topologyText, at, at, runId, epoch)
      db.prepare("UPDATE runs SET phase = 'ready', updated_at = ? WHERE id = ?").run(at, runId)
      this.#insertEvent(runId, 'checkpoint.ready', { epoch, mapping, receipts }, requestId)
      return mapCheckpoint(
        db.prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?').get(runId, epoch),
      )
    })
  }

  abortCapture(input) {
    this.#requireWritable()
    const {
      runId,
      epoch,
      status,
      reason,
      receipts = null,
      mapping = null,
      resumed,
    } = requireObject(input, 'abortCapture')
    requireString(runId, 'runId')
    requireInteger(epoch, 'epoch', 1)
    requireOneOf(status, ['aborted', 'blocked'], 'status')
    requireString(reason, 'reason')
    if (receipts !== null) requireObject(receipts, 'receipts')
    if (mapping !== null) requireObject(mapping, 'mapping')
    if (typeof resumed !== 'boolean') throw new ValidationError('resumed must be a boolean')
    const receiptsText = receipts === null ? null : toJson(receipts, 'receipts')
    const mappingText = mapping === null ? null : toJson(mapping, 'mapping')
    return this.#mutate(() => {
      const db = this.#db
      this.#runRow(runId)
      const existing = db
        .prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?')
        .get(runId, epoch)
      if (!existing) throw new NotFoundError(`checkpoint ${runId} epoch ${epoch} not found`)
      if (existing.status === 'ready') {
        throw new ImmutableError(`checkpoint ${runId} epoch ${epoch} is ready and immutable`)
      }
      const at = this.#timestamp()
      db.prepare(
        `UPDATE checkpoints
           SET status = ?, receipts = ?, mapping = ?, updated_at = ?
           WHERE run_id = ? AND epoch = ?`,
      ).run(
        status,
        receiptsText === null ? existing.receipts : receiptsText,
        mappingText === null ? existing.mapping : mappingText,
        at,
        runId,
        epoch,
      )
      db.prepare('UPDATE runs SET phase = ?, updated_at = ? WHERE id = ?').run(
        resumed ? 'source' : 'blocked',
        at,
        runId,
      )
      this.#insertEvent(
        runId,
        status === 'blocked' ? 'capture.blocked' : 'capture.aborted',
        {
          epoch,
          reason,
          resumed,
          receipts: receiptsText === null ? parseJsonOrNull(existing.receipts) : receipts,
          mapping: mappingText === null ? parseJsonOrNull(existing.mapping) : mapping,
        },
        null,
      )
      return mapCheckpoint(
        db.prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?').get(runId, epoch),
      )
    })
  }

  checkpoint(runId, epoch) {
    this.#ensureOpen()
    requireString(runId, 'runId')
    requireInteger(epoch, 'epoch', 1)
    const row = this.#db
      .prepare('SELECT * FROM checkpoints WHERE run_id = ? AND epoch = ?')
      .get(runId, epoch)
    if (!row) throw new NotFoundError(`checkpoint ${runId} epoch ${epoch} not found`)
    return mapCheckpoint(row)
  }

  checkpoints(runId) {
    this.#ensureOpen()
    requireString(runId, 'runId')
    return this.#db
      .prepare('SELECT * FROM checkpoints WHERE run_id = ? ORDER BY epoch ASC')
      .all(runId)
      .map(mapCheckpoint)
  }

  // -- branches -------------------------------------------------------------

  saveBranch(input) {
    this.#requireWritable()
    const {
      branchId,
      runId,
      checkpointId = null,
      networkId = null,
      mapping = null,
      matchedProof = null,
      state = 'created',
    } = requireObject(input, 'saveBranch')
    requireString(branchId, 'branchId')
    requireString(runId, 'runId')
    if (checkpointId !== null) requireString(checkpointId, 'checkpointId')
    if (networkId !== null) requireString(networkId, 'networkId')
    requireString(state, 'state')
    const mappingText = mapping === null ? null : toJson(mapping, 'mapping')
    const matchedProofText = matchedProof === null ? null : toJson(matchedProof, 'matchedProof')
    return this.#mutate(() => {
      const db = this.#db
      this.#runRow(runId)
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (existing && existing.decision_intent !== null) {
        throw new ImmutableError(`branch ${branchId} already has a recorded decision`)
      }
      const at = this.#timestamp()
      if (existing) {
        db.prepare(
          `UPDATE branches
             SET run_id = ?, checkpoint_id = ?, network_id = ?, mapping = ?, matched_proof = ?,
                 state = ?, updated_at = ?
             WHERE branch_id = ?`,
        ).run(runId, checkpointId, networkId, mappingText, matchedProofText, state, at, branchId)
      } else {
        db.prepare(
          `INSERT INTO branches (
             branch_id, run_id, checkpoint_id, network_id, mapping, matched_proof,
             state, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(branchId, runId, checkpointId, networkId, mappingText, matchedProofText, state, at, at)
      }
      return this.#branchById(branchId)
    })
  }

  recordDecision(branchId, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    const {
      decision,
      intent = null,
      receipt = null,
      finalObserver = null,
    } = requireObject(options, 'recordDecision')
    requireOneOf(decision, DECISIONS, 'decision')
    if (intent !== null) requireObject(intent, 'intent')
    if (finalObserver !== null) requireInteger(finalObserver, 'finalObserver', 0)
    const intentText = toJson({ ...(intent ?? {}), decision }, 'decision intent')
    const receiptText = receipt === null ? null : toJson(receipt, 'receipt')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.state !== 'verified') {
        throw new ValidationError(`branch ${branchId} is ${existing.state} and cannot record a decision`)
      }
      if (existing.decision_intent !== null) {
        throw new ImmutableError(`branch ${branchId} already has a recorded decision`)
      }
      const at = this.#timestamp()
      db.prepare(
        `UPDATE branches
           SET decision_intent = ?, decision_receipt = ?, final_observer = ?, updated_at = ?
           WHERE branch_id = ?`,
      ).run(intentText, receiptText, finalObserver, at, branchId)
      this.#insertEvent(
        existing.run_id,
        'branch.decision',
        { branchId, decision, receipt, finalObserver },
        null,
      )
      return this.#branchById(branchId)
    })
  }

  beginDecision(branchId, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    const { decision, intent = null } = requireObject(options, 'beginDecision')
    requireOneOf(decision, DECISIONS, 'decision')
    if (intent !== null) requireObject(intent, 'intent')
    const intentText = toJson({ ...(intent ?? {}), decision }, 'decision intent')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.decision_intent !== null) {
        throw new ImmutableError(`branch ${branchId} already has a decision`)
      }
      if (existing.state !== 'verified') {
        throw new ValidationError(`branch ${branchId} is ${existing.state} and cannot begin a decision`)
      }
      const at = this.#timestamp()
      db.prepare(
        `UPDATE branches
           SET decision_intent = ?, state = 'deciding', updated_at = ?
           WHERE branch_id = ?`,
      ).run(intentText, at, branchId)
      this.#insertEvent(
        existing.run_id,
        'branch.decision.intent',
        { branchId, decision, intent },
        null,
      )
      return this.#branchById(branchId)
    })
  }

  completeDecision(branchId, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    const {
      state = 'decided',
      receipt = null,
      finalObserver = null,
      reason = null,
    } = requireObject(options, 'completeDecision')
    requireOneOf(state, ['decided', 'unknown'], 'state')
    if (receipt !== null) requireObject(receipt, 'receipt')
    if (finalObserver !== null) requireInteger(finalObserver, 'finalObserver', 0)
    if (reason !== null) requireString(reason, 'reason')
    if (state === 'decided') {
      if (receipt === null) {
        throw new ValidationError('receipt is required when completing a decision as decided')
      }
      if (finalObserver === null) {
        throw new ValidationError('finalObserver is required when completing a decision as decided')
      }
    }
    const receiptText = receipt === null ? null : toJson(receipt, 'receipt')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.decision_intent === null) {
        throw new ValidationError(`branch ${branchId} has no decision intent`)
      }
      if (existing.state === 'decided') {
        throw new ImmutableError(`branch ${branchId} is already decided`)
      }
      if (existing.state !== 'deciding' && existing.state !== 'unknown') {
        throw new ImmutableError(`branch ${branchId} is ${existing.state} and cannot complete a decision`)
      }
      const at = this.#timestamp()
      db.prepare(
        `UPDATE branches
           SET state = ?, decision_receipt = ?, final_observer = ?, updated_at = ?
           WHERE branch_id = ?`,
      ).run(state, receiptText, finalObserver, at, branchId)
      const decision = parseJson(existing.decision_intent).decision
      if (state === 'decided') {
        this.#insertEvent(
          existing.run_id,
          'branch.decided',
          { branchId, decision, receipt, finalObserver },
          null,
        )
      } else {
        this.#insertEvent(
          existing.run_id,
          'branch.decision.unknown',
          { branchId, decision, reason, receipt, finalObserver },
          null,
        )
      }
      return this.#branchById(branchId)
    })
  }

  reserveEnding(branchId, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    const { ending } = requireObject(options, 'reserveEnding')
    if (!isContentionEnding(ending)) {
      throw new ValidationError(`unknown contention ending ${JSON.stringify(ending)}`)
    }
    const steps = endingSteps(ending)
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.decision_intent !== null) {
        throw new ImmutableError(`branch ${branchId} already has a reserved ending`)
      }
      if (existing.state !== 'verified') {
        throw new ValidationError(`branch ${branchId} is ${existing.state} and cannot reserve an ending`)
      }
      const at = this.#timestamp()
      const intent = { decision: ending, ending, steps }
      db.prepare(
        "UPDATE branches SET decision_intent = ?, state = 'deciding', updated_at = ? WHERE branch_id = ?",
      ).run(JSON.stringify(intent), at, branchId)
      for (let index = 0; index < steps.length; index++) {
        db.prepare(
          `INSERT INTO branch_steps (
             branch_id, step_index, step_id, state, intent, receipt, created_at, updated_at
           ) VALUES (?, ?, ?, 'pending', ?, NULL, ?, ?)`,
        ).run(
          branchId, index, steps[index].stepId,
          JSON.stringify({ ...steps[index], stepIndex: index }), at, at,
        )
      }
      this.#insertEvent(
        existing.run_id,
        'branch.resolution.reserved',
        { branchId, ending, steps },
        null,
      )
      return { branch: this.#branchById(branchId), steps: this.branchSteps(branchId) }
    })
  }

  branchSteps(branchId) {
    this.#ensureOpen()
    requireString(branchId, 'branchId')
    return this.#db
      .prepare('SELECT * FROM branch_steps WHERE branch_id = ? ORDER BY step_index ASC')
      .all(branchId)
      .map(mapStep)
  }

  beginStep(branchId, stepIndex, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    requireInteger(stepIndex, 'stepIndex', 0)
    const { intent = null } = requireObject(options, 'beginStep')
    if (intent !== null) requireObject(intent, 'intent')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.state !== 'deciding') {
        throw new ValidationError(`branch ${branchId} is ${existing.state} and cannot begin a step`)
      }
      const steps = this.branchSteps(branchId)
      const step = steps[stepIndex]
      if (!step) throw new NotFoundError(`branch ${branchId} step ${stepIndex} not found`)
      if (step.state !== 'pending') {
        throw new ImmutableError(`branch ${branchId} step ${stepIndex} is ${step.state}`)
      }
      if (steps.slice(0, stepIndex).some(previous => previous.state !== 'done')) {
        throw new ValidationError(`branch ${branchId} step ${stepIndex} has unconfirmed predecessors`)
      }
      const at = this.#timestamp()
      const payload = { ...(intent ?? {}), stepId: step.stepId, stepIndex }
      db.prepare(
        "UPDATE branch_steps SET state = 'running', intent = ?, updated_at = ? WHERE branch_id = ? AND step_index = ?",
      ).run(JSON.stringify(payload), at, branchId, stepIndex)
      this.#insertEvent(
        existing.run_id,
        'branch.step.intent',
        { branchId, stepIndex, stepId: step.stepId, intent: payload },
        null,
      )
      return mapStep(
        db.prepare('SELECT * FROM branch_steps WHERE branch_id = ? AND step_index = ?').get(branchId, stepIndex),
      )
    })
  }

  completeStep(branchId, stepIndex, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    requireInteger(stepIndex, 'stepIndex', 0)
    const { receipt } = requireObject(options, 'completeStep')
    requireObject(receipt, 'receipt')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      if (existing.state !== 'deciding') {
        throw new ValidationError(`branch ${branchId} is ${existing.state} and cannot complete a step`)
      }
      const row = db
        .prepare('SELECT * FROM branch_steps WHERE branch_id = ? AND step_index = ?')
        .get(branchId, stepIndex)
      if (!row) throw new NotFoundError(`branch ${branchId} step ${stepIndex} not found`)
      if (row.state !== 'running') {
        throw new ValidationError(`branch ${branchId} step ${stepIndex} is ${row.state}, expected running`)
      }
      const at = this.#timestamp()
      db.prepare(
        "UPDATE branch_steps SET state = 'done', receipt = ?, updated_at = ? WHERE branch_id = ? AND step_index = ?",
      ).run(JSON.stringify(receipt), at, branchId, stepIndex)
      this.#insertEvent(
        existing.run_id,
        'branch.step.completed',
        { branchId, stepIndex, stepId: row.step_id, receipt },
        null,
      )
      return mapStep(
        db.prepare('SELECT * FROM branch_steps WHERE branch_id = ? AND step_index = ?').get(branchId, stepIndex),
      )
    })
  }

  markStepUnknown(branchId, stepIndex, options = {}) {
    this.#requireWritable()
    requireString(branchId, 'branchId')
    requireInteger(stepIndex, 'stepIndex', 0)
    const { reason, receipt = null } = requireObject(options, 'markStepUnknown')
    requireString(reason, 'reason')
    if (receipt !== null) requireObject(receipt, 'receipt')
    return this.#mutate(() => {
      const db = this.#db
      const existing = db.prepare('SELECT * FROM branches WHERE branch_id = ?').get(branchId)
      if (!existing) throw new NotFoundError(`branch ${branchId} not found`)
      const row = db
        .prepare('SELECT * FROM branch_steps WHERE branch_id = ? AND step_index = ?')
        .get(branchId, stepIndex)
      if (!row) throw new NotFoundError(`branch ${branchId} step ${stepIndex} not found`)
      if (row.state !== 'running') {
        throw new ValidationError(`branch ${branchId} step ${stepIndex} is ${row.state}, expected running`)
      }
      const at = this.#timestamp()
      const receiptText = receipt === null ? null : JSON.stringify({ ...receipt, reason })
      db.prepare(
        "UPDATE branch_steps SET state = 'unknown', receipt = ?, updated_at = ? WHERE branch_id = ? AND step_index = ?",
      ).run(receiptText, at, branchId, stepIndex)
      db.prepare("UPDATE branches SET state = 'unknown', updated_at = ? WHERE branch_id = ?").run(at, branchId)
      this.#insertEvent(
        existing.run_id,
        'branch.step.unknown',
        { branchId, stepIndex, stepId: row.step_id, reason, receipt },
        null,
      )
      return mapStep(
        db.prepare('SELECT * FROM branch_steps WHERE branch_id = ? AND step_index = ?').get(branchId, stepIndex),
      )
    })
  }

  branch(branchId) {
    this.#ensureOpen()
    requireString(branchId, 'branchId')
    return this.#branchById(branchId)
  }

  branches(runId) {
    this.#ensureOpen()
    requireString(runId, 'runId')
    return this.#db
      .prepare('SELECT * FROM branches WHERE run_id = ? ORDER BY branch_id ASC')
      .all(runId)
      .map(mapBranch)
  }
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

export function openStore(path, options = {}) {
  if (typeof path !== 'string' || path.trim().length === 0) {
    throw new ValidationError('store path must be a non-empty string')
  }
  if (!isPlainObject(options)) throw new ValidationError('store options must be an object')
  const writer = options.writer === undefined ? true : options.writer
  if (typeof writer !== 'boolean') throw new ValidationError('options.writer must be a boolean')
  const now = options.now === undefined ? () => new Date().toISOString() : options.now
  if (typeof now !== 'function') throw new ValidationError('options.now must be a function')
  const ownerId = options.ownerId === undefined ? randomUUID() : options.ownerId
  if (typeof ownerId !== 'string' || ownerId.trim().length === 0) {
    throw new ValidationError('options.ownerId must be a non-empty string')
  }
  const hooks = options.hooks === undefined ? {} : options.hooks
  if (!isPlainObject(hooks)) throw new ValidationError('options.hooks must be an object')
  for (const key of ['beforeCommit', 'afterCommit']) {
    if (hooks[key] !== undefined && typeof hooks[key] !== 'function') {
      throw new ValidationError(`options.hooks.${key} must be a function`)
    }
  }

  const memory = isMemoryPath(path)
  const db = new DatabaseSync(path)
  try {
    db.exec('PRAGMA busy_timeout = 5000')
    if (!memory) db.exec('PRAGMA journal_mode = WAL')
    db.exec('PRAGMA synchronous = FULL')
    db.exec('PRAGMA foreign_keys = ON')
    const stamp = () => {
      const value = now()
      if (typeof value !== 'string' || value.trim().length === 0) {
        throw new ValidationError('now() must return a non-empty ISO-8601 UTC timestamp string')
      }
      return value
    }
    applyMigrations(db, stamp)
  } catch (error) {
    try {
      db.close()
    } catch {}
    throw error
  }

  const store = new Store({ db, memory, writer, now, ownerId, hooks })
  if (writer && !memory) {
    try {
      store.acquireWriterLock()
    } catch (error) {
      try {
        db.close()
      } catch {}
      throw error
    }
  }
  return store
}
