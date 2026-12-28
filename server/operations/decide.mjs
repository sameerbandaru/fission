import { expectedOutcomes } from '../domain/coordinator.mjs'

const DECISIONS = ['commit', 'rollback', 'extra']
const INJECTION_POINTS = ['before-dispatch', 'after-dispatch']

function messageOf(error) {
  return error instanceof Error ? error.message : String(error)
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function requireString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new Error(`${label} must be a non-empty string`)
  }
  return value
}

function requireObject(value, label) {
  if (!isPlainObject(value)) throw new Error(`${label} must be an object`)
  return value
}

export class DecisionError extends Error {
  constructor(message, {
    status,
    providerIds = [],
    receipt = null,
    finalObserver = null,
    recovered = false,
    mismatches = [],
    cause,
  } = {}) {
    if (status !== 'unknown' && status !== 'blocked') {
      throw new Error(`DecisionError status must be "unknown" or "blocked", got ${JSON.stringify(status)}`)
    }
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'DecisionError'
    this.status = status
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    const inherited = cause !== null && typeof cause === 'object' && Array.isArray(cause.providerIds)
      ? cause.providerIds
      : []
    this.providerIds = [...new Set([...ids, ...inherited].filter(id => typeof id === 'string' && id.length > 0))]
    this.receipt = receipt
    this.finalObserver = finalObserver
    this.recovered = recovered === true
    this.mismatches = Array.isArray(mismatches) ? [...mismatches] : []
    this.cause = cause
  }
}

function providerIdsFor(branchId, branch) {
  return [branchId, branch?.mapping?.vms?.app, branch?.mapping?.vms?.db]
}

export async function verifyOutcomes({ store, adapter, runId, inside, decidedBranchId }) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  void inside
  const run = store.getRun(runId)
  const mismatches = []
  const readings = { source: null, siblings: [] }

  try {
    readings.source = await adapter.rpc(run.source.db, 'balance')
    if (readings.source !== 1000) {
      mismatches.push(`source observer is ${String(readings.source)}, expected 1000`)
    }
    if (typeof store.appendEvent === 'function') {
      store.appendEvent(runId, 'source.observer', {
        observer: readings.source,
        expected: 1000,
        match: readings.source === 1000,
        phase: 'post-decision',
        branchId: decidedBranchId,
      })
    }
  } catch (error) {
    mismatches.push(`source observer read failed: ${messageOf(error)}`)
    if (typeof store.appendEvent === 'function') {
      store.appendEvent(runId, 'source.observer', {
        observer: null,
        expected: 1000,
        match: false,
        phase: 'post-decision',
        branchId: decidedBranchId,
        error: messageOf(error),
      })
    }
  }

  const outcomes = expectedOutcomes(run.debit).outcomes
  for (const branch of store.branches(runId)) {
    if (branch.branchId === decidedBranchId) continue
    let expected
    if (branch.state === 'verified') {
      expected = 1000
    } else if (branch.state === 'decided') {
      const decision = branch.decisionIntent?.decision
      if (!DECISIONS.includes(decision)) {
        mismatches.push(`sibling ${branch.branchId} has no valid decision intent`)
        readings.siblings.push({ branchId: branch.branchId, expected: null, observed: null })
        continue
      }
      expected = outcomes[decision]
    } else {
      continue
    }
    const dbVm = branch.mapping?.vms?.db
    if (typeof dbVm !== 'string' || dbVm.length === 0) {
      mismatches.push(`sibling ${branch.branchId} is missing its db VM mapping`)
      readings.siblings.push({ branchId: branch.branchId, expected, observed: null })
      continue
    }
    let observed = null
    let readOk = false
    try {
      observed = await adapter.rpc(dbVm, 'balance')
      readOk = true
    } catch (error) {
      mismatches.push(`sibling ${branch.branchId} observer read failed: ${messageOf(error)}`)
    }
    if (readOk && observed !== expected) {
      mismatches.push(`sibling ${branch.branchId} observer is ${String(observed)}, expected ${expected}`)
    }
    readings.siblings.push({ branchId: branch.branchId, expected, observed })
  }

  return { ok: mismatches.length === 0, readings, mismatches }
}

export async function decideBranch({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  branchId,
  decision,
  failAt = null,
}) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  requireString(branchId, 'branchId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  if (!DECISIONS.includes(decision)) {
    throw new Error(`decision must be one of ${DECISIONS.join(', ')}`)
  }
  if (failAt !== null && failAt !== undefined && !INJECTION_POINTS.includes(failAt)) {
    throw new Error(`unknown failAt injection point: ${JSON.stringify(failAt)}`)
  }
  const inject = point => {
    if (failAt === point) throw new Error(`injected failure: ${point}`)
  }

  // 1-2. Persist the command intent before any provider write; never repeat SQL.
  const accepted = store.submitCommand({
    requestId,
    runId,
    expectedRevision,
    type: 'decision',
    branchId,
    decision,
  })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')

  // 3. Load the run and the verified branch; every pre-dispatch failure is terminal.
  const run = store.getRun(runId)
  const inside = 1000 - run.debit
  const expected = expectedOutcomes(run.debit).outcomes[decision]

  const failBlocked = (message, { providerIds = [], cause } = {}) => {
    store.setOperationState(requestId, 'failed', { error: message })
    return new DecisionError(message, { status: 'blocked', providerIds, cause })
  }

  let branch
  try {
    branch = store.branch(branchId)
  } catch (error) {
    throw failBlocked(messageOf(error), { providerIds: [branchId], cause: error })
  }
  if (branch.runId !== runId) {
    throw failBlocked(`branch ${branchId} does not belong to run ${runId}`, {
      providerIds: [branchId],
    })
  }
  if (branch.state !== 'verified') {
    throw failBlocked(`branch ${branchId} is ${branch.state} and cannot decide`, {
      providerIds: providerIdsFor(branchId, branch),
    })
  }

  const branchGroup = {
    resources: {
      network: branch.mapping.network,
      vms: { ...branch.mapping.vms },
      disks: { ...branch.mapping.disks },
      points: { ...branch.mapping.points },
    },
    app: branch.mapping.vms.app,
    db: branch.mapping.vms.db,
    ip: branch.mapping.ip,
  }

  // 4. Persist the decision intent before the guest is contacted.
  try {
    store.beginDecision(branchId, {
      decision,
      intent: { requestId, expectedObserver: expected },
    })
  } catch (error) {
    throw failBlocked(messageOf(error), {
      providerIds: providerIdsFor(branchId, branch),
      cause: error,
    })
  }

  let receipt = null
  let recovered = false
  let observer = null

  const markUnknown = (reason, { storedReceipt = null, storedObserver = null, cause } = {}) => {
    store.completeDecision(branchId, {
      state: 'unknown',
      receipt: storedReceipt,
      finalObserver: storedObserver,
      reason,
    })
    const message = `decision ${decision} on ${branchId} is unknown: ${reason}`
    store.setOperationState(requestId, 'unknown', { error: message })
    return new DecisionError(message, {
      status: 'unknown',
      providerIds: providerIdsFor(branchId, branch),
      receipt: storedReceipt,
      finalObserver: storedObserver,
      recovered,
      cause,
    })
  }

  // 5. Dispatch exactly once. A lost reply is reconciled from the observer only.
  try {
    inject('before-dispatch')
    const ack = await adapter.decide(branchGroup, decision)
    if (ack !== true) throw new Error('decision was not acknowledged')
    receipt = { acknowledged: true }
    inject('after-dispatch')
  } catch (error) {
    // Never dispatch again. The observer is the only evidence of execution.
    try {
      observer = await adapter.rpc(branch.mapping?.vms?.db, 'balance')
    } catch {
      observer = undefined
    }
    if (observer === expected && expected !== 1000) {
      receipt = { recovered: true, observer }
      recovered = true
    } else {
      throw markUnknown(messageOf(error), {
        storedReceipt: null,
        storedObserver: Number.isInteger(observer) ? observer : null,
        cause: error,
      })
    }
  }

  // 6. Confirm the observer after a receipt; a mismatch is unknown, not success.
  let finalObserver
  try {
    finalObserver = await adapter.rpc(branch.mapping?.vms?.db, 'balance')
  } catch (error) {
    throw markUnknown(`observer read failed: ${messageOf(error)}`, {
      storedReceipt: { ...receipt, observer: null },
      storedObserver: null,
      cause: error,
    })
  }
  if (finalObserver !== expected) {
    throw markUnknown('observer mismatch', {
      storedReceipt: { ...receipt, observer: finalObserver },
      storedObserver: Number.isInteger(finalObserver) ? finalObserver : null,
    })
  }

  // 7. Persist the confirmed receipt.
  store.completeDecision(branchId, { state: 'decided', receipt, finalObserver })

  // 8. Recheck the source and every sibling; a mismatch blocks the operation
  // while the branch stays decided with its receipt.
  const result = await verifyOutcomes({ store, adapter, runId, inside, decidedBranchId: branchId })
  if (!result.ok) {
    const mismatches = result.mismatches
    const summary = mismatches.join('; ')
    store.setOperationState(requestId, 'blocked', {
      error: `outcome verification failed: ${summary}`,
    })
    throw new DecisionError(
      `decision ${decision} on ${branchId} confirmed but outcome verification failed: ${summary}`,
      {
        status: 'blocked',
        providerIds: providerIdsFor(branchId, branch),
        receipt,
        finalObserver,
        recovered,
        mismatches,
        cause: null,
      },
    )
  }

  // 9. Success.
  store.setOperationState(requestId, 'succeeded')
  return {
    duplicate: false,
    branchId,
    decision,
    expectedObserver: expected,
    finalObserver,
    receipt,
    recovered,
    readings: result.readings,
    branch: store.branch(branchId),
    operation: store.getOperation(requestId),
  }
}
