// F81: Ordered multi-session resolutions for contention branches.
import {
  CONTENTION_ENDINGS,
  endingSteps,
  expectedContentionOutcome,
  isContentionEnding,
} from '../domain/contention.mjs'
import { DecisionError } from './decide.mjs'

export const CONTENTION_DECISION_INJECTION_POINTS = (() => {
  const points = []
  for (let index = 1; index <= 4; index++) {
    points.push(`before-step-${index}`, `after-step-${index}`)
  }
  return points
})()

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

export async function verifyContentionOutcomes({
  store, adapter, runId, branchId, branch,
}) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const mismatches = []
  const readings = { source: null, sourceGraph: null, siblings: [] }
  const run = store.getRun(runId)
  const sourceVms = run.source
  if (!isPlainObject(sourceVms) || !sourceVms.db) {
    mismatches.push('source mapping is missing')
  } else {
    try {
      readings.source = await rpc(sourceVms.db, 'balance')
      if (readings.source !== 1000) {
        mismatches.push(`source observer is ${String(readings.source)}, expected 1000`)
      }
      store.appendEvent(runId, 'source.observer', {
        observer: readings.source, expected: 1000,
        match: readings.source === 1000, phase: 'post-decision', branchId,
      })
    } catch (error) {
      mismatches.push(`source observer read failed: ${messageOf(error)}`)
      store.appendEvent(runId, 'source.observer', {
        observer: null, expected: 1000, match: false,
        phase: 'post-decision', branchId, error: messageOf(error),
      })
    }
    const proof = branch.matchedProof
    try {
      readings.sourceGraph = await rpc(
        sourceVms.db, 'contention_state',
        proof.blocker.backendPid, proof.waiter.backendPid,
        proof.blocker.xid, proof.waiter.xid,
        proof.waiter.registeredQueryHash, 'account',
      )
      if (!readings.sourceGraph?.ok) {
        mismatches.push('source contention state changed')
      }
    } catch (error) {
      mismatches.push(`source contention state read failed: ${messageOf(error)}`)
    }
  }
  for (const sibling of store.branches(runId)) {
    if (sibling.branchId === branchId) continue
    const dbVm = sibling.mapping?.vms?.db
    if (typeof dbVm !== 'string' || dbVm.length === 0) continue
    if (sibling.state === 'verified') {
      let observed = null
      try {
        observed = await rpc(dbVm, 'balance')
        if (observed !== 1000) {
          mismatches.push(`sibling ${sibling.branchId} observer is ${String(observed)}, expected 1000`)
        }
        const proof = sibling.matchedProof
        const graph = await rpc(
          dbVm, 'contention_state',
          proof.blocker.backendPid, proof.waiter.backendPid,
          proof.blocker.xid, proof.waiter.xid,
          proof.waiter.registeredQueryHash, 'account',
        )
        if (!graph?.ok) {
          mismatches.push(`sibling ${sibling.branchId} contention state changed`)
        }
      } catch (error) {
        mismatches.push(`sibling ${sibling.branchId} check failed: ${messageOf(error)}`)
      }
      readings.siblings.push({ branchId: sibling.branchId, expected: 1000, observed })
    } else if (sibling.state === 'decided') {
      const ending = sibling.decisionIntent?.ending ?? sibling.decisionIntent?.decision
      let expected
      try {
        expected = expectedContentionOutcome(ending)
      } catch {
        mismatches.push(`sibling ${sibling.branchId} has no valid ending`)
        readings.siblings.push({ branchId: sibling.branchId, expected: null, observed: null })
        continue
      }
      let observed = null
      try {
        observed = await rpc(dbVm, 'balance')
        if (observed !== expected) {
          mismatches.push(
            `sibling ${sibling.branchId} observer is ${String(observed)}, expected ${expected}`,
          )
        }
      } catch (error) {
        mismatches.push(`sibling ${sibling.branchId} observer read failed: ${messageOf(error)}`)
      }
      readings.siblings.push({ branchId: sibling.branchId, expected, observed })
    }
  }
  return { ok: mismatches.length === 0, readings, mismatches }
}

export async function executeStep({ rpc, vms, step, branch }) {
  const { action, targetSession } = step
  if (action === 'commit' || action === 'rollback') {
    const vm = vms[targetSession]
    if (!vm) throw new Error(`step ${step.stepId} target session ${targetSession} is missing`)
    const ack = await rpc(vm, action)
    if (ack !== true) throw new Error(`${action} on ${targetSession} was not acknowledged`)
    return { action, targetSession, acknowledged: true }
  }
  if (action === 'wait-query') {
    const vm = vms[targetSession]
    if (!vm) throw new Error(`step ${step.stepId} target session ${targetSession} is missing`)
    const result = await rpc(vm, 'wait_query', '10')
    if (!isPlainObject(result)) throw new Error(`wait_query on ${targetSession} returned no state`)
    if (step.expectedState !== undefined) {
      if (result.state !== step.expectedState) {
        throw new Error(
          `waiter state is ${String(result.state)}, expected ${step.expectedState}`,
        )
      }
    } else {
      if (result.state !== 'done') {
        throw new Error(`waiter state is ${String(result.state)}, expected done`)
      }
      if (result.result !== step.expectedBalance) {
        throw new Error(
          `waiter result is ${String(result.result)}, expected ${step.expectedBalance}`,
        )
      }
    }
    return {
      action, targetSession, state: result.state,
      result: result.result ?? null, error: result.error ?? null,
    }
  }
  if (action === 'cancel-backend') {
    const target = step.targetsSession
    const proof = branch.matchedProof
    const pid = target === 'app-b' ? proof?.waiter?.backendPid : proof?.blocker?.backendPid
    if (!Number.isSafeInteger(pid) || pid <= 0) {
      throw new Error(`cancel-backend has no verified backend PID for ${String(target)}`)
    }
    const vm = vms[targetSession]
    if (!vm) throw new Error(`step ${step.stepId} target session ${targetSession} is missing`)
    const cancelled = await rpc(vm, 'cancel_backend', String(pid))
    if (cancelled !== true) throw new Error(`cancel_backend ${pid} was not acknowledged`)
    return { action, targetSession, targetsSession: target, backendPid: pid, cancelled: true }
  }
  throw new Error(`unknown contention step action ${JSON.stringify(action)}`)
}

export async function resolveContentionBranch({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  branchId,
  ending,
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
  if (!isContentionEnding(ending)) {
    throw new Error(`ending must be one of ${CONTENTION_ENDINGS.join(', ')}`)
  }
  if (failAt !== null && failAt !== undefined &&
    !CONTENTION_DECISION_INJECTION_POINTS.includes(failAt)) {
    throw new Error(`unknown failAt injection point: ${JSON.stringify(failAt)}`)
  }
  const inject = point => {
    if (failAt === point) throw new Error(`injected failure: ${point}`)
  }
  const rpc = (...args) => adapter.contentionRpc(...args)

  const accepted = store.submitCommand({
    requestId, runId, expectedRevision, type: 'decision', branchId, decision: ending,
  })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')

  const run = store.getRun(runId)
  if (run.workload !== 'contention') {
    store.setOperationState(requestId, 'failed', { error: `run ${runId} is not a contention workload` })
    throw new DecisionError(`run ${runId} is not a contention workload`, { status: 'blocked' })
  }
  let branch
  try {
    branch = store.branch(branchId)
  } catch (error) {
    store.setOperationState(requestId, 'failed', { error: messageOf(error) })
    throw new DecisionError(messageOf(error), { status: 'blocked', providerIds: [branchId], cause: error })
  }
  if (branch.runId !== runId) {
    const message = `branch ${branchId} does not belong to run ${runId}`
    store.setOperationState(requestId, 'failed', { error: message })
    throw new DecisionError(message, { status: 'blocked', providerIds: [branchId] })
  }
  if (branch.state !== 'verified') {
    const message = `branch ${branchId} is ${branch.state} and cannot reserve an ending`
    store.setOperationState(requestId, 'failed', { error: message })
    throw new DecisionError(message, { status: 'blocked', providerIds: [branchId] })
  }
  const vms = branch.mapping?.vms
  if (!isPlainObject(vms) || !vms['app-a'] || !vms['app-b'] || !vms.db) {
    const message = `branch ${branchId} is missing contention VM mappings`
    store.setOperationState(requestId, 'failed', { error: message })
    throw new DecisionError(message, { status: 'blocked', providerIds: [branchId] })
  }
  const proof = branch.matchedProof
  if (!isPlainObject(proof) || !isPlainObject(proof.blocker) || !isPlainObject(proof.waiter)) {
    const message = `branch ${branchId} has no matched contention proof`
    store.setOperationState(requestId, 'failed', { error: message })
    throw new DecisionError(message, { status: 'blocked', providerIds: [branchId] })
  }

  // Reserve the immutable ending and all ordered steps before dispatch.
  try {
    store.reserveEnding(branchId, { ending })
  } catch (error) {
    store.setOperationState(requestId, 'failed', { error: messageOf(error) })
    throw new DecisionError(messageOf(error), { status: 'blocked', providerIds: [branchId], cause: error })
  }
  const steps = store.branchSteps(branchId)
  const expected = expectedContentionOutcome(ending)
  let currentIndex = null

  const failUnknown = (reason, { receipt = null } = {}) => {
    if (currentIndex !== null) {
      try {
        store.markStepUnknown(branchId, currentIndex, { reason, receipt })
      } catch {}
    }
    const message = `ending ${ending} on ${branchId} is unknown: ${reason}`
    store.setOperationState(requestId, 'unknown', { error: message })
    return new DecisionError(message, {
      status: 'unknown', providerIds: [branchId], receipt, cause: null,
    })
  }

  try {
    for (let index = 0; index < steps.length; index++) {
      const step = steps[index]
      const number = index + 1
      inject(`before-step-${number}`)
      currentIndex = index
      const stepDef = isPlainObject(step.intent) ? step.intent : {}
      store.beginStep(branchId, index, {
        intent: {
          targetSession: stepDef.targetSession,
          action: stepDef.action,
          expectedBalance: stepDef.expectedBalance ?? null,
          expectedState: stepDef.expectedState ?? null,
          targetsSession: stepDef.targetsSession ?? null,
        },
      })
      let receipt
      try {
        receipt = await executeStep({ rpc, vms, step: stepDef, branch })
      } catch (error) {
        throw failUnknown(messageOf(error))
      }
      store.completeStep(branchId, index, { receipt })
      currentIndex = null
      inject(`after-step-${number}`)
    }
  } catch (error) {
    if (error instanceof DecisionError) throw error
    const message = messageOf(error)
    if (currentIndex !== null) throw failUnknown(message)
    store.setOperationState(requestId, 'failed', { error: message })
    throw new DecisionError(message, { status: 'blocked', providerIds: [branchId], cause: error })
  }

  // Verify both transactions ended, the wait edge is gone and the observer matches.
  let finalObserver
  try {
    finalObserver = await rpc(vms.db, 'balance')
  } catch (error) {
    store.completeDecision(branchId, {
      state: 'unknown', receipt: { ending, finalObserver: null }, finalObserver: null,
      reason: `observer read failed: ${messageOf(error)}`,
    })
    const message = `ending ${ending} on ${branchId} is unknown: observer read failed`
    store.setOperationState(requestId, 'unknown', { error: message })
    throw new DecisionError(message, { status: 'unknown', providerIds: [branchId], cause: error })
  }
  if (finalObserver !== expected) {
    store.completeDecision(branchId, {
      state: 'unknown', receipt: { ending, finalObserver }, finalObserver,
      reason: 'observer mismatch',
    })
    const message = `ending ${ending} on ${branchId} is unknown: observer is ${finalObserver}, expected ${expected}`
    store.setOperationState(requestId, 'unknown', { error: message })
    throw new DecisionError(message, { status: 'unknown', providerIds: [branchId], finalObserver })
  }
  let graph
  try {
    graph = await rpc(
      vms.db, 'lock_graph',
      [proof.blocker.backendPid, proof.waiter.backendPid],
    )
    if (!isPlainObject(graph) || graph.summary?.edgeCount !== 0 ||
      (Array.isArray(graph.summary?.blockedPids) && graph.summary.blockedPids.length > 0)) {
      throw new Error('wait edge still present in child')
    }
  } catch (error) {
    store.completeDecision(branchId, {
      state: 'unknown', receipt: { ending, finalObserver, graph: graph ?? null }, finalObserver,
      reason: messageOf(error),
    })
    const message = `ending ${ending} on ${branchId} is unknown: ${messageOf(error)}`
    store.setOperationState(requestId, 'unknown', { error: message })
    throw new DecisionError(message, { status: 'unknown', providerIds: [branchId], finalObserver, cause: error })
  }

  let backends
  try {
    backends = [
      await rpc(vms.db, 'backend_state', String(proof.blocker.backendPid)),
      await rpc(vms.db, 'backend_state', String(proof.waiter.backendPid)),
    ]
    for (const backend of backends) {
      if (!isPlainObject(backend) || backend.exists !== true || backend.state !== 'idle' ||
        (backend.backendXid !== null && backend.backendXid !== undefined)) {
        throw new Error(`backend is not idle without XID: ${JSON.stringify(backend)}`)
      }
    }
  } catch (error) {
    store.completeDecision(branchId, {
      state: 'unknown',
      receipt: { ending, finalObserver, backends: backends ?? null },
      finalObserver,
      reason: `backend verification failed: ${messageOf(error)}`,
    })
    const message = `ending ${ending} on ${branchId} is unknown: backend verification failed: ${messageOf(error)}`
    store.setOperationState(requestId, 'unknown', { error: message })
    throw new DecisionError(message, {
      status: 'unknown', providerIds: [branchId], finalObserver, cause: error,
    })
  }

  const receipt = {
    ending,
    finalObserver,
    backends,
    steps: store.branchSteps(branchId).map(step => ({
      stepIndex: step.stepIndex, stepId: step.stepId, state: step.state, receipt: step.receipt,
    })),
  }
  store.completeDecision(branchId, { state: 'decided', receipt, finalObserver })

  const result = await verifyContentionOutcomes({ store, adapter, runId, branchId, branch })
  if (!result.ok) {
    const summary = result.mismatches.join('; ')
    store.setOperationState(requestId, 'blocked', {
      error: `outcome verification failed: ${summary}`,
    })
    throw new DecisionError(
      `ending ${ending} on ${branchId} confirmed but outcome verification failed: ${summary}`,
      {
        status: 'blocked', providerIds: [branchId], receipt, finalObserver,
        mismatches: result.mismatches, cause: null,
      },
    )
  }

  store.setOperationState(requestId, 'succeeded')
  return {
    duplicate: false,
    branchId,
    ending,
    expectedObserver: expected,
    finalObserver,
    receipt,
    readings: result.readings,
    branch: store.branch(branchId),
    operation: store.getOperation(requestId),
  }
}

export { endingSteps }
