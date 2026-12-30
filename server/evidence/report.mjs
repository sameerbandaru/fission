import { expectedOutcomes } from '../domain/coordinator.mjs'
import { ValidationError } from '../store/store.mjs'
import { compareSnapshots, validateSnapshot } from '../../scripts/inventory.mjs'

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

import { CONTENTION_OUTCOMES } from '../domain/contention.mjs'

export const KINDS = ['pause', 'branch', 'cold-query', 'restored-query']
export const EVIDENCE_SOURCES = ['simulated', 'local-postgresql', 'live-virtax', 'unknown']

const P95_MIN_SAMPLES = 20
const REDACTED = '[redacted]'
const SENSITIVE_KEY = /secret|token|ticket|password|credential|apikey|authorization|^query$|^sql$/i

const FAILED_OPERATION_STATES = ['failed', 'blocked', 'unknown']
const FAILED_CHECKPOINT_STATUSES = ['aborted', 'blocked', 'failed']
const FAILED_BRANCH_STATES = ['quarantined', 'unknown']

// ---------------------------------------------------------------------------
// Small validation helpers
// ---------------------------------------------------------------------------

function isPlainObject(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const prototype = Object.getPrototypeOf(value)
  return prototype === Object.prototype || prototype === null
}

function requirePlainObject(value, label) {
  if (!isPlainObject(value)) throw new ValidationError(`${label} must be an object`)
  return value
}

function requireNonEmptyString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ValidationError(`${label} must be a non-empty string`)
  }
  return value
}

function requireFiniteNumber(value, label) {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new ValidationError(`${label} must be a finite number`)
  }
  return value
}

function requireArray(value, label) {
  if (!Array.isArray(value)) throw new ValidationError(`${label} must be an array`)
  return value
}

function requireOneOf(value, allowed, label) {
  if (typeof value !== 'string' || !allowed.includes(value)) {
    throw new ValidationError(`${label} must be one of ${allowed.join(', ')}`)
  }
  return value
}

// ---------------------------------------------------------------------------
// Part A: timings
// ---------------------------------------------------------------------------

function normalizeSample(sample, label = 'sample') {
  requirePlainObject(sample, label)
  const { kind, name, branchId, ms } = sample
  requireOneOf(kind, KINDS, `${label}.kind`)
  if (name !== undefined) requireNonEmptyString(name, `${label}.name`)
  if (branchId !== undefined) requireNonEmptyString(branchId, `${label}.branchId`)
  if (typeof ms !== 'number' || !Number.isFinite(ms) || ms < 0) {
    throw new ValidationError(`${label}.ms must be a finite number >= 0`)
  }
  const normalized = { kind, ms }
  if (name !== undefined) normalized.name = name
  if (branchId !== undefined) normalized.branchId = branchId
  return normalized
}

function median(sorted) {
  const n = sorted.length
  const mid = Math.floor(n / 2)
  if (n % 2 === 1) return sorted[mid]
  return (sorted[mid - 1] + sorted[mid]) / 2
}

// Validates samples, groups them by kind, and computes per-kind statistics.
// p95 is reported only with at least 20 comparable samples (nearest rank).
export function summarizeTimings(samples) {
  requireArray(samples, 'samples')
  const normalized = samples.map((sample, index) => normalizeSample(sample, `samples[${index}]`))
  const byKind = new Map()
  for (const sample of normalized) {
    if (!byKind.has(sample.kind)) byKind.set(sample.kind, [])
    byKind.get(sample.kind).push(sample.ms)
  }
  const summary = {}
  for (const kind of KINDS) {
    const values = byKind.get(kind)
    if (!values || values.length === 0) continue
    const sorted = [...values].sort((a, b) => a - b)
    const count = sorted.length
    const entry = {
      count,
      medianMs: median(sorted),
      minMs: sorted[0],
      maxMs: sorted[count - 1],
    }
    if (count >= P95_MIN_SAMPLES) {
      entry.p95Ms = sorted[Math.ceil(0.95 * count) - 1]
    }
    summary[kind] = entry
  }
  return { unit: 'ms', samples: normalized, summary }
}

// Records monotonic timing samples. The default clock is performance.now(),
// which is monotonic and unaffected by wall-clock adjustments.
export class TimingRecorder {
  #now
  #samples = []

  constructor(options = {}) {
    if (!isPlainObject(options)) throw new ValidationError('options must be an object')
    const { now = () => performance.now() } = options
    if (typeof now !== 'function') throw new ValidationError('now must be a function')
    this.#now = now
  }

  start() {
    const start = this.#now()
    if (typeof start !== 'number' || !Number.isFinite(start)) {
      throw new ValidationError('clock must return a finite number')
    }
    return { start }
  }

  stop(token, options = {}) {
    requirePlainObject(token, 'token')
    requirePlainObject(options, 'options')
    const { kind, name, branchId } = options
    if (typeof token.start !== 'number' || !Number.isFinite(token.start)) {
      throw new ValidationError('token.start must be a finite number')
    }
    const end = this.#now()
    if (typeof end !== 'number' || !Number.isFinite(end)) {
      throw new ValidationError('clock must return a finite number')
    }
    const elapsed = end - token.start
    if (!Number.isFinite(elapsed) || elapsed < 0) {
      throw new ValidationError('clock moved backwards or produced an invalid duration')
    }
    return this.record(kind, elapsed, { name, branchId })
  }

  record(kind, ms, meta = {}) {
    requirePlainObject(meta, 'meta')
    const sample = { kind, ms }
    if (meta.name !== undefined) sample.name = meta.name
    if (meta.branchId !== undefined) sample.branchId = meta.branchId
    const normalized = normalizeSample(sample, 'sample')
    this.#samples.push(normalized)
    return { ...normalized }
  }

  samples() {
    return this.#samples.map(sample => ({ ...sample }))
  }

  reset() {
    this.#samples = []
  }
}

// ---------------------------------------------------------------------------
// Part B: redaction and report builder
// ---------------------------------------------------------------------------

// Recursively redacts sensitive object keys and, when supplied, every
// occurrence of the secret inside string values.
export function redactReport(value, secret = null) {
  const needle = typeof secret === 'string' && secret.length > 0 ? secret : null
  const visit = item => {
    if (typeof item === 'string') {
      return needle === null ? item : item.split(needle).join(REDACTED)
    }
    if (Array.isArray(item)) return item.map(visit)
    if (isPlainObject(item)) {
      const out = {}
      for (const [key, child] of Object.entries(item)) {
        out[key] = SENSITIVE_KEY.test(key) ? REDACTED : visit(child)
      }
      return out
    }
    return item
  }
  return visit(value)
}

function validateRun(run) {
  requirePlainObject(run, 'snapshot.run')
  requireNonEmptyString(run.id, 'snapshot.run.id')
  if (typeof run.revision !== 'number' || !Number.isSafeInteger(run.revision) || run.revision < 0) {
    throw new ValidationError('snapshot.run.revision must be an integer >= 0')
  }
  requireNonEmptyString(run.phase, 'snapshot.run.phase')
  requireNonEmptyString(run.imageDigest, 'snapshot.run.imageDigest')
  requireNonEmptyString(run.clusterId, 'snapshot.run.clusterId')
  requirePlainObject(run.source, 'snapshot.run.source')
  if (run.workload === 'contention') {
    for (const id of ['app-a', 'app-b']) requireNonEmptyString(run.source[id], 'snapshot.run.source.' + id)
  } else requireNonEmptyString(run.source.app, 'snapshot.run.source.app')
  requireNonEmptyString(run.source.db, 'snapshot.run.source.db')
  requireFiniteNumber(run.debit, 'snapshot.run.debit')
  requireFiniteNumber(run.openingAmount, 'snapshot.run.openingAmount')
  return run
}

function validateSnapshotShape(snapshot) {
  requirePlainObject(snapshot, 'snapshot')
  validateRun(snapshot.run)
  for (const key of ['operations', 'checkpoints', 'branches', 'events', 'resources']) {
    requireArray(snapshot[key], `snapshot.${key}`)
    snapshot[key].forEach((entry, index) => {
      requirePlainObject(entry, `snapshot.${key}[${index}]`)
    })
  }
  return snapshot
}

function validateInventory(inventory) {
  if (inventory === null || inventory === undefined) {
    return { baseline: null, after: null }
  }
  requirePlainObject(inventory, 'inventory')
  const baseline = inventory.baseline ?? null
  const after = inventory.after ?? null
  for (const [label, value] of [['baseline', baseline], ['after', after]]) {
    if (value === null) continue
    try {
      validateSnapshot(value)
    } catch (error) {
      throw new ValidationError(`inventory.${label}: ${error.message}`)
    }
  }
  return { baseline, after }
}

function deriveLineageSource(topology) {
  if (!isPlainObject(topology)) return null
  const pickPair = value => {
    if (!isPlainObject(value)) return null
    if ('app-a' in value) return { 'app-a': value['app-a'], 'app-b': value['app-b'], db: value.db }
    return { app: value.app ?? null, db: value.db ?? null }
  }
  return {
    network: topology.network ?? null,
    vms: pickPair(topology.vms),
    disks: pickPair(topology.disks),
    ip: topology.ip ?? null,
  }
}

function latestCheckpointTopology(checkpoints) {
  let readyWithTopology = null
  let anyWithTopology = null
  for (const checkpoint of checkpoints) {
    if (!isPlainObject(checkpoint.topology)) continue
    anyWithTopology = checkpoint
    if (checkpoint.status === 'ready') readyWithTopology = checkpoint
  }
  return (readyWithTopology ?? anyWithTopology)?.topology ?? null
}

function operationType(operation) {
  if (typeof operation.type === 'string' && operation.type.length > 0) return operation.type
  if (isPlainObject(operation.payload) && typeof operation.payload.type === 'string') {
    return operation.payload.type
  }
  return null
}

function branchDecision(branch) {
  const decision = isPlainObject(branch.decisionIntent) ? branch.decisionIntent.decision : null
  return typeof decision === 'string' && decision.length > 0 ? decision : null
}

// Latest event of one of the given types for a branch, by sequence number.
function latestBranchEvent(events, branchId, types) {
  let found = null
  for (const event of events) {
    if (!types.includes(event.type)) continue
    if (!isPlainObject(event.data) || event.data.branchId !== branchId) continue
    if (found === null || Number(event.seq ?? 0) >= Number(found.seq ?? 0)) found = event
  }
  return found
}

function latestCheckpointEvent(events, epoch, types) {
  let found = null
  for (const event of events) {
    if (!types.includes(event.type)) continue
    if (!isPlainObject(event.data) || event.data.epoch !== epoch) continue
    if (found === null || Number(event.seq ?? 0) >= Number(found.seq ?? 0)) found = event
  }
  return found
}

export function buildReport({
  snapshot,
  evidenceSource = 'unknown',
  timings = [],
  inventory = null,
  secret = null,
  now = () => new Date().toISOString(),
} = {}) {
  validateSnapshotShape(snapshot)
  requireOneOf(evidenceSource, EVIDENCE_SOURCES, 'evidenceSource')
  if (typeof now !== 'function') throw new ValidationError('now must be a function')
  if (secret !== null && typeof secret !== 'string') {
    throw new ValidationError('secret must be null or a string')
  }
  const timingReport = summarizeTimings(timings)
  const { baseline, after } = validateInventory(inventory)

  const run = snapshot.run
  let outcomesByDecision
  try {
    outcomesByDecision = run.workload === 'contention' ? CONTENTION_OUTCOMES : expectedOutcomes(run.debit).outcomes
  } catch (error) {
    throw new ValidationError(`snapshot.run.debit: ${error.message}`)
  }

  const generatedAt = now()
  if (typeof generatedAt !== 'string' || generatedAt.trim().length === 0) {
    throw new ValidationError('now() must return a non-empty timestamp string')
  }

  const checkpoints = snapshot.checkpoints
  const branches = snapshot.branches
  const operations = snapshot.operations
  const events = snapshot.events

  // -- lineage --------------------------------------------------------------
  const lineageTopology = latestCheckpointTopology(checkpoints)
  const vmLineage = {
    source: deriveLineageSource(lineageTopology),
    checkpoints: checkpoints.map(checkpoint => ({
      epoch: checkpoint.epoch ?? null,
      status: checkpoint.status ?? null,
      sourceProof: checkpoint.sourceProof ?? null,
      receipts: checkpoint.receipts ?? null,
      mapping: checkpoint.mapping ?? null,
      topology: checkpoint.topology ?? null,
      publicationTime: checkpoint.publicationTime ?? null,
    })),
    branches: branches.map(branch => ({
      branchId: branch.branchId ?? null,
      state: branch.state ?? null,
      checkpointId: branch.checkpointId ?? null,
      mapping: branch.mapping ?? null,
      matchedProof: branch.matchedProof ?? null,
      decisionIntent: branch.decisionIntent ?? null,
      ...(run.workload === 'contention' ? { steps: branch.steps } : {}),
      decisionReceipt: branch.decisionReceipt ?? null,
      finalObserver: branch.finalObserver ?? null,
    })),
  }

  // -- receipts and proofs --------------------------------------------------
  const receipts = checkpoints.map(checkpoint => ({
    epoch: checkpoint.epoch ?? null,
    status: checkpoint.status ?? null,
    receipts: checkpoint.receipts ?? null,
  }))
  const proofs = {
    checkpoints: checkpoints.map(checkpoint => ({
      epoch: checkpoint.epoch ?? null,
      status: checkpoint.status ?? null,
      sourceProof: checkpoint.sourceProof ?? null,
    })),
    branches: branches.map(branch => ({
      branchId: branch.branchId ?? null,
      state: branch.state ?? null,
      matchedProof: branch.matchedProof ?? null,
    })),
  }

  // -- observed outcomes ----------------------------------------------------
  const openingAmount = run.openingAmount
  let latestSourceObserverEvent = null
  for (const event of events) {
    if (event.type !== 'source.observer') continue
    if (latestSourceObserverEvent === null || Number(event.seq ?? 0) >= Number(latestSourceObserverEvent.seq ?? 0)) {
      latestSourceObserverEvent = event
    }
  }
  const measuredSourceObserver =
    latestSourceObserverEvent !== null &&
    isPlainObject(latestSourceObserverEvent.data) &&
    typeof latestSourceObserverEvent.data.observer === 'number' &&
    Number.isFinite(latestSourceObserverEvent.data.observer)
      ? latestSourceObserverEvent.data.observer
      : null
  const outcomes = {
    source: {
      observer: measuredSourceObserver,
      expected: openingAmount,
      match: measuredSourceObserver === null ? null : measuredSourceObserver === openingAmount,
    },
    branches: branches.map(branch => {
      const decision = branchDecision(branch)
      const expectedObserver = decision === null ? null : (outcomesByDecision[decision] ?? null)
      const finalObserver = branch.finalObserver ?? null
      const match =
        expectedObserver !== null && finalObserver !== null
          ? finalObserver === expectedObserver
          : null
      return {
        branchId: branch.branchId ?? null,
        state: branch.state ?? null,
        decision,
        expectedObserver,
        finalObserver,
        match,
      }
    }),
  }

  // -- attempts -------------------------------------------------------------
  const attempts = {
    operations: operations.map(operation => ({
      requestId: operation.requestId ?? null,
      type: operationType(operation),
      state: operation.state ?? null,
      revision: operation.revision ?? null,
      expectedRevision: operation.expectedRevision ?? null,
      payload: operation.payload ?? null,
      error: operation.error ?? null,
      createdAt: operation.createdAt ?? null,
      updatedAt: operation.updatedAt ?? null,
    })),
    checkpoints: checkpoints.map(checkpoint => ({
      epoch: checkpoint.epoch ?? null,
      status: checkpoint.status ?? null,
      publicationTime: checkpoint.publicationTime ?? null,
      updatedAt: checkpoint.updatedAt ?? null,
    })),
    branches: branches.map(branch => ({
      branchId: branch.branchId ?? null,
      state: branch.state ?? null,
      decision: branchDecision(branch),
      finalObserver: branch.finalObserver ?? null,
    })),
  }

  // -- failures -------------------------------------------------------------
  const failures = []
  for (const operation of operations) {
    if (!FAILED_OPERATION_STATES.includes(operation.state)) continue
    failures.push({
      kind: 'operation',
      id: operation.requestId ?? null,
      type: operationType(operation),
      state: operation.state,
      reason: operation.error ?? null,
    })
  }
  for (const checkpoint of checkpoints) {
    if (!FAILED_CHECKPOINT_STATUSES.includes(checkpoint.status)) continue
    const event = latestCheckpointEvent(events, checkpoint.epoch, ['capture.aborted', 'capture.blocked'])
    const reason =
      event && isPlainObject(event.data) && typeof event.data.reason === 'string'
        ? event.data.reason
        : null
    failures.push({
      kind: 'checkpoint',
      id: checkpoint.epoch ?? null,
      type: 'checkpoint',
      state: checkpoint.status,
      reason,
    })
  }
  for (const branch of branches) {
    if (!FAILED_BRANCH_STATES.includes(branch.state)) continue
    const event = latestBranchEvent(events, branch.branchId, [
      'branch.quarantined',
      'branch.decision.unknown',
    ])
    const rawReason =
      event && isPlainObject(event.data) && typeof event.data.reason === 'string'
        ? event.data.reason
        : null
    failures.push({
      kind: 'branch',
      id: branch.branchId ?? null,
      type: 'branch',
      state: branch.state,
      reason: rawReason !== null && rawReason.length > 0 ? rawReason : 'unknown',
    })
  }

  // -- unknowns ------------------------------------------------------------
  const unknowns = []
  if (vmLineage.source === null) unknowns.push('vmLineage.source')
  for (const checkpoint of checkpoints) {
    const epoch = checkpoint.epoch
    if (checkpoint.sourceProof === null || checkpoint.sourceProof === undefined) {
      unknowns.push(`checkpoint.${epoch}.sourceProof`)
    }
    if (checkpoint.receipts === null || checkpoint.receipts === undefined) {
      unknowns.push(`checkpoint.${epoch}.receipts`)
    }
    if (checkpoint.mapping === null || checkpoint.mapping === undefined) {
      unknowns.push(`checkpoint.${epoch}.mapping`)
    }
  }
  if (measuredSourceObserver === null) {
    unknowns.push('outcomes.source.observer')
  }
  for (const branch of branches) {
    const id = branch.branchId
    if (branch.matchedProof === null || branch.matchedProof === undefined) {
      unknowns.push(`branch.${id}.matchedProof`)
    }
    if (branchDecision(branch) !== null && (branch.finalObserver === null || branch.finalObserver === undefined)) {
      unknowns.push(`branch.${id}.finalObserver`)
    }
  }
  for (const kind of KINDS) {
    if (!(kind in timingReport.summary)) unknowns.push(`timings.${kind}`)
  }
  if (baseline === null) unknowns.push('inventory.baseline')
  if (after === null) unknowns.push('inventory.after')
  const diff = baseline !== null && after !== null ? compareSnapshots(baseline, after) : null
  if (diff === null) unknowns.push('inventory.diff')
  let inventoryStatus
  if (baseline === null && after === null) inventoryStatus = 'missing-both'
  else if (baseline === null) inventoryStatus = 'missing-baseline'
  else if (after === null) inventoryStatus = 'missing-after'
  else inventoryStatus = 'complete'

  const report = {
    version: 1,
    generatedAt,
    redacted: true,
    evidenceSource,
    run,
    revision: run.revision,
    vmLineage,
    receipts,
    proofs,
    outcomes,
    attempts,
    failures,
    unknowns,
    timings: timingReport,
    inventory: { baseline, after, diff, status: inventoryStatus },
    events,
    resources: snapshot.resources,
  }
  return redactReport(report, secret)
}

export function buildRunReport({
  store,
  runId,
  evidenceSource = 'unknown',
  timings,
  inventory,
  secret = null,
  now,
} = {}) {
  if (!store || typeof store.snapshot !== 'function') {
    throw new ValidationError('store must provide snapshot(runId)')
  }
  requireNonEmptyString(runId, 'runId')
  const snapshot = store.snapshot(runId)

  // When callers do not supply evidence directly, derive it from the durable
  // event log so the report reflects what the coordinator actually recorded.
  let resolvedTimings = timings
  if (resolvedTimings === undefined) {
    resolvedTimings = []
    for (const event of snapshot.events) {
      if (event.type !== 'timing.sample') continue
      const data = isPlainObject(event.data) ? event.data : {}
      const sample = { kind: data.kind, ms: data.ms }
      if (data.name !== undefined) sample.name = data.name
      if (data.branchId !== undefined) sample.branchId = data.branchId
      resolvedTimings.push(sample)
    }
  }
  let resolvedInventory = inventory
  if (resolvedInventory === undefined) {
    const latestSnapshot = type => {
      let found = null
      for (const event of snapshot.events) {
        if (event.type !== type) continue
        if (!isPlainObject(event.data)) continue
        found = event.data.snapshot ?? null
      }
      return found
    }
    resolvedInventory = {
      baseline: latestSnapshot('inventory.baseline'),
      after: latestSnapshot('inventory.after'),
    }
  }

  return buildReport({
    snapshot,
    evidenceSource,
    timings: resolvedTimings,
    inventory: resolvedInventory,
    secret,
    ...(now === undefined ? {} : { now }),
  })
}
