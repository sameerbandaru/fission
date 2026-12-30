// F82: Reconcile interrupted contention resolutions without resending ambiguous mutations.
import {
  compareContentionStates,
  expectedContentionOutcome,
  isContentionEnding,
  planContentionRecovery,
  sanitizeContentionProof,
} from '../domain/contention.mjs'
import { NotFoundError } from '../store/store.mjs'
import { ReconcileError, previewCleanup } from './reconcile.mjs'
import { executeStep, verifyContentionOutcomes } from './contention-decide.mjs'
import { waitForContentionProof } from './contention-capture.mjs'

const OUTSTANDING_STATES = ['queued', 'running', 'unknown', 'blocked']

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

function dedupe(ids) {
  return [...new Set(ids.filter(id => typeof id === 'string' && id.length > 0))]
}

function sourceLikeFor(run, topology) {
  return {
    resources: {
      network: topology?.network ?? null,
      vms: { ...(run.source ?? {}) },
      disks: { ...(topology?.disks ?? {}) },
      points: {},
    },
    ip: topology?.ip ?? null,
  }
}

async function proveRunningStep({ adapter, branch, step, ending }) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const vms = branch.mapping.vms
  const proof = branch.matchedProof
  const intent = isPlainObject(step.intent) ? step.intent : {}
  const { action, targetSession } = intent
  if (action === 'wait-query') {
    const result = await rpc(vms[targetSession], 'wait_query', '0.5')
    if (!isPlainObject(result)) return { proven: false, reason: 'wait_query returned no state' }
    if (intent.expectedState !== null && intent.expectedState !== undefined) {
      if (result.state === intent.expectedState) {
        return { proven: true, receipt: { recovered: true, action, targetSession, state: result.state, result: result.result ?? null } }
      }
      return { proven: false, reason: `waiter state is ${String(result.state)}, expected ${intent.expectedState}` }
    }
    if (result.state === 'done' && result.result === intent.expectedBalance) {
      return { proven: true, receipt: { recovered: true, action, targetSession, state: result.state, result: result.result } }
    }
    return { proven: false, reason: `waiter is ${String(result.state)}/${String(result.result)}` }
  }
  if (action === 'cancel-backend') {
    const result = await rpc(vms['app-b'], 'wait_query', '0.5')
    if (isPlainObject(result) && result.state === 'cancelled') {
      return { proven: true, receipt: { recovered: true, action, targetSession, state: 'cancelled' } }
    }
    return { proven: false, reason: 'cancellation is not proven by waiter state' }
  }
  if (action === 'commit' || action === 'rollback') {
    const pid = targetSession === 'app-a' ? proof.blocker.backendPid
      : proof.waiter.backendPid
    if (!Number.isSafeInteger(pid) || pid <= 0) {
      return { proven: false, reason: 'target backend PID is missing' }
    }
    const backend = await rpc(vms.db, 'backend_state', String(pid))
    const observer = await rpc(vms.db, 'balance')
    const resolved = isPlainObject(backend) && backend.exists === true &&
      backend.state === 'idle' && (backend.backendXid === null || backend.backendXid === undefined)
    let completed = false
    if (targetSession === 'app-a' && action === 'commit') completed = resolved && observer === 900
    else if (targetSession === 'app-a' && action === 'rollback') completed = resolved && observer === 1000
    else if (targetSession === 'app-b' && action === 'commit') {
      completed = resolved && observer === expectedContentionOutcome(ending)
    } else if (targetSession === 'app-b' && action === 'rollback') {
      completed = resolved && observer === 1000
    }
    if (completed) {
      return { proven: true, receipt: { recovered: true, action, targetSession, backend, observer } }
    }
    return {
      proven: false,
      reason: `cannot prove ${action} on ${targetSession} (backend=${JSON.stringify(backend)}, observer=${String(observer)})`,
    }
  }
  return { proven: false, reason: `unknown step action ${String(action)}` }
}

export async function reconcileBranch({ store, adapter, run, branchId }) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  let branch = store.branch(branchId)
  const ending = branch.decisionIntent?.ending ?? branch.decisionIntent?.decision
  if (!isContentionEnding(ending)) {
    const reason = 'reserved ending is invalid'
    if (branch.state === 'deciding') {
      store.completeDecision(branchId, { state: 'unknown', reason })
    }
    return { to: 'unknown', ending, reason }
  }
  const vms = branch.mapping?.vms
  const proof = branch.matchedProof
  if (!isPlainObject(vms) || !isPlainObject(proof)) {
    return { to: 'unknown', ending, reason: 'branch mapping or proof is missing' }
  }
  while (true) {
    const steps = store.branchSteps(branchId)
    const index = steps.findIndex(step => step.state !== 'done')
    if (index === -1) {
      // All steps confirmed; verify final observer and that the wait edge is gone.
      let observer
      try {
        observer = await rpc(vms.db, 'balance')
      } catch (error) {
        store.completeDecision(branchId, {
          state: 'unknown', receipt: { ending, recovered: true }, reason: messageOf(error),
        })
        return { to: 'unknown', ending, reason: messageOf(error) }
      }
      const expected = expectedContentionOutcome(ending)
      let edgeGone = false
      try {
        const graph = await rpc(vms.db, 'lock_graph', [proof.blocker.backendPid, proof.waiter.backendPid])
        edgeGone = isPlainObject(graph) && graph.summary?.edgeCount === 0 &&
          (!Array.isArray(graph.summary?.blockedPids) || graph.summary.blockedPids.length === 0)
      } catch {}
      let backendsIdle = edgeGone
      let backendReason = ''
      let backends = null
      if (edgeGone) {
        try {
          backends = [
            await rpc(vms.db, 'backend_state', String(proof.blocker.backendPid)),
            await rpc(vms.db, 'backend_state', String(proof.waiter.backendPid)),
          ]
          for (const backend of backends) {
            if (!isPlainObject(backend) || backend.exists !== true || backend.state !== 'idle' ||
              (backend.backendXid !== null && backend.backendXid !== undefined)) {
              backendsIdle = false
              backendReason = `backend not idle without XID: ${JSON.stringify(backend)}`
              break
            }
          }
        } catch (error) {
          backendsIdle = false
          backendReason = messageOf(error)
        }
      }
      if (observer !== expected || !edgeGone || !backendsIdle) {
        const reason = `observer is ${String(observer)}, expected ${expected}; edgeGone=${String(edgeGone)}` +
          (backendReason ? `; ${backendReason}` : '')
        store.completeDecision(branchId, {
          state: 'unknown',
          receipt: {
            ending, recovered: true, finalObserver: observer,
            backends: backends ?? null,
            ...(backendReason ? { backendReason } : {}),
          },
          finalObserver: Number.isInteger(observer) ? observer : null, reason,
        })
        return { to: 'unknown', ending, reason }
      }
      const receipt = {
        ending, recovered: true, reconciled: true, finalObserver: observer,
        steps: steps.map(step => ({
          stepIndex: step.stepIndex, stepId: step.stepId, state: step.state, receipt: step.receipt,
        })),
      }
      store.completeDecision(branchId, { state: 'decided', receipt, finalObserver: observer })
      branch = store.branch(branchId)
      const outcomes = await verifyContentionOutcomes({ store, adapter, runId: run.id, branchId, branch })
      return {
        to: 'decided', ending, finalObserver: observer, recovered: true,
        mismatches: outcomes.mismatches,
      }
    }
    const step = steps[index]
    if (step.state === 'unknown') {
      const reason = step.receipt?.reason ?? 'step outcome is unknown'
      if (branch.state === 'deciding') {
        store.completeDecision(branchId, { state: 'unknown', reason })
      }
      return { to: 'unknown', ending, reason }
    }
    if (step.state === 'running') {
      let result
      try {
        result = await proveRunningStep({ adapter, branch, step, ending })
      } catch (error) {
        result = { proven: false, reason: messageOf(error) }
      }
      if (!result.proven) {
        const reason = `interrupted step ${step.stepId} is ambiguous: ${result.reason}`
        store.markStepUnknown(branchId, index, { reason })
        return { to: 'unknown', ending, reason }
      }
      store.completeStep(branchId, index, { receipt: result.receipt })
      continue
    }
    if (step.state === 'pending') {
      const intent = isPlainObject(step.intent) ? step.intent : {}
      try {
        store.beginStep(branchId, index, {
          intent: {
            targetSession: intent.targetSession,
            action: intent.action,
            expectedBalance: intent.expectedBalance ?? null,
            expectedState: intent.expectedState ?? null,
            targetsSession: intent.targetsSession ?? null,
          },
        })
        const receipt = await executeStep({ rpc, vms, step: intent, branch })
        store.completeStep(branchId, index, { receipt })
      } catch (error) {
        try {
          const current = store.branchSteps(branchId)[index]
          if (current.state === 'running') {
            store.markStepUnknown(branchId, index, { reason: messageOf(error) })
          }
        } catch {}
        return { to: 'unknown', ending, reason: `pending step ${step.stepId} failed: ${messageOf(error)}` }
      }
      continue
    }
    return { to: 'unknown', ending, reason: `step ${step.stepId} has unexpected state ${step.state}` }
  }
}

async function reconcileCapture({ store, adapter, run, operation, topology }) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const started = store.events(run.id).find(event =>
    event.type === 'capture.started' && event.op === operation.requestId)
  const epoch = started?.data?.epoch
  if (!Number.isSafeInteger(epoch) || epoch < 1) {
    const reason = 'interrupted before capture scope'
    store.setOperationState(operation.requestId, 'failed', { error: reason })
    return { requestId: operation.requestId, type: 'capture', from: operation.state, to: 'failed', reason }
  }
  let checkpoint
  try {
    checkpoint = store.checkpoint(run.id, epoch)
  } catch (error) {
    const reason = `checkpoint ${run.id}:${epoch} is unavailable: ${messageOf(error)}`
    store.setOperationState(operation.requestId, 'blocked', { error: reason })
    return {
      requestId: operation.requestId, type: 'capture', from: operation.state,
      to: 'blocked', epoch, reason, unresolved: true,
    }
  }
  if (checkpoint.status === 'ready') {
    if (operation.state !== 'succeeded') store.setOperationState(operation.requestId, 'succeeded')
    return {
      requestId: operation.requestId, type: 'capture', from: operation.state,
      to: 'succeeded', epoch, reason: 'checkpoint already published',
    }
  }
  const source = sourceLikeFor(run, topology)
  let blockedReason = null
  try {
    const appStatuses = {}
    for (const sid of ['app-a', 'app-b']) {
      appStatuses[sid] = await rpc(source.resources.vms[sid], 'status')
    }
    const dbStatuses = {}
    for (const sid of ['app-a', 'app-b']) {
      dbStatuses[sid] = await rpc(source.resources.vms.db, 'status', sid)
    }
    const states = []
    for (const sid of ['app-a', 'app-b']) {
      const app = appStatuses[sid]?.relay
      if (!isPlainObject(app)) throw new Error(`missing app ${sid} relay status`)
      states.push({ role: 'app', sessionId: sid, phase: app.phase, epoch: app.epoch })
      const db = dbStatuses[sid]
      if (!isPlainObject(db)) throw new Error(`missing db ${sid} relay status`)
      states.push({ role: 'db', sessionId: sid, phase: db.phase, epoch: db.epoch })
    }
    const plan = planContentionRecovery(states, epoch)
    if (plan.action !== 'recover') {
      throw new Error(`barrier recovery blocked: ${(plan.errors ?? []).join('; ') || 'unsafe phases'}`)
    }
    for (const item of plan.disarm) {
      if (item.role === 'app') await rpc(source.resources.vms[item.sessionId], 'disarm', String(epoch))
      else await rpc(source.resources.vms.db, 'disarm_session', item.sessionId, String(epoch))
    }
    for (const item of plan.seal) {
      if (item.role === 'app') await rpc(source.resources.vms[item.sessionId], 'seal', String(epoch))
      else await rpc(source.resources.vms.db, 'seal_session', item.sessionId, String(epoch))
    }
    const sealed = [...new Set(states.filter(s => s.phase === 'sealed').map(s => s.sessionId))]
    if (sealed.length) await adapter.linkContention(source, sealed)
    const resumed = await waitForContentionProof({
      adapter, source, baseline: null, requireDelivery: false,
    })
    const drift = compareContentionStates(checkpoint.sourceProof, resumed.proof)
    if (!drift.match) throw new Error(`resumed contention state drifted: ${drift.mismatches.join('; ')}`)
    store.appendEvent(
      run.id, 'source.resumed',
      { epoch, proof: sanitizeContentionProof(resumed.proof) },
      { operationId: operation.requestId },
    )
  } catch (error) {
    blockedReason = messageOf(error)
  }
  const orphanPoints = store.resources().filter(resource =>
    resource.kind === 'point' && resource.operationId === operation.requestId &&
    resource.lifecycle !== 'removed')
  if (blockedReason !== null) {
    const reason = `capture blocked during reconcile: ${blockedReason}`
    store.abortCapture({ runId: run.id, epoch, status: 'blocked', reason, resumed: false })
    store.setOperationState(operation.requestId, 'blocked', { error: reason })
    return {
      requestId: operation.requestId, type: 'capture', from: operation.state,
      to: 'blocked', epoch, reason, unresolved: true,
    }
  }
  const removed = []
  const failures = []
  for (const point of [...orphanPoints].reverse()) {
    try {
      await adapter.removePoint(point.providerId)
      store.setResourceLifecycle('point', point.providerId, 'removed')
      removed.push(point.providerId)
    } catch (error) {
      failures.push(`${point.providerId}: ${messageOf(error)}`)
    }
  }
  const reason = failures.length === 0
    ? 'reconciled after restart'
    : `reconciled after restart (point removal failed: ${failures.join('; ')})`
  store.abortCapture({
    runId: run.id, epoch, status: 'aborted', reason,
    receipts: checkpoint.receipts, resumed: true,
  })
  store.setOperationState(operation.requestId, 'failed', {
    error: failures.length === 0 ? 'interrupted capture reconciled' : 'interrupted capture reconciled with unresolved points',
  })
  return {
    requestId: operation.requestId, type: 'capture', from: operation.state,
    to: 'failed', epoch, resumed: true, removedPoints: removed,
    unresolved: failures.length > 0,
  }
}

export async function reconcileContentionRun({ store, adapter, runId, requestId, expectedRevision }) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  const accepted = store.submitCommand({ requestId, runId, expectedRevision, type: 'reconcile' })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')
  const snapshot = store.snapshot(runId)
  const run = snapshot.run
  if (run.workload !== 'contention') {
    const message = `run ${runId} is not a contention workload`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new ReconcileError(message, { status: 'blocked' })
  }
  try {
    await adapter.inventory()
  } catch (error) {
    const message = `reconcile blocked: inventory read failed: ${messageOf(error)}`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new ReconcileError(message, {
      status: 'blocked', providerIds: error?.providerIds ?? [], cause: error,
    })
  }
  const classifications = []
  const unresolved = []
  const providerIds = []
  const addIds = ids => { for (const id of Array.isArray(ids) ? ids : [ids]) if (typeof id === 'string' && id.length > 0) providerIds.push(id) }
  const topology = [...snapshot.checkpoints].filter(c => isPlainObject(c.topology))
    .sort((a, b) => b.epoch - a.epoch)[0]?.topology ?? null
  const outstanding = snapshot.operations.filter(operation =>
    operation.requestId !== requestId && OUTSTANDING_STATES.includes(operation.state))

  // Reconcile every deciding branch first (resuming provably undispatched steps only).
  const branchOutcomes = new Map()
  for (const branch of store.branches(runId)) {
    if (branch.state !== 'deciding') continue
    const outcome = await reconcileBranch({ store, adapter, run, branchId: branch.branchId })
    branchOutcomes.set(branch.branchId, outcome)
    addIds([branch.branchId, branch.mapping?.vms?.db])
    classifications.push({
      requestId: branch.decisionIntent?.requestId ?? null,
      type: 'decision',
      from: 'deciding',
      to: outcome.to,
      branchId: branch.branchId,
      ending: outcome.ending ?? null,
      recovered: outcome.to === 'decided',
      finalObserver: outcome.finalObserver ?? null,
      reason: outcome.reason ?? null,
      mismatches: outcome.mismatches ?? [],
    })
    if (outcome.to !== 'decided' || (outcome.mismatches && outcome.mismatches.length > 0)) {
      unresolved.push({
        requestId: branch.decisionIntent?.requestId ?? null,
        kind: 'decision', id: branch.branchId,
        reason: outcome.reason ?? (outcome.mismatches ?? []).join('; '),
      })
    }
  }

  for (const operation of outstanding) {
    const type = operation.payload?.type ?? null
    if (operation.state === 'queued') {
      const reason = 'interrupted before dispatch'
      store.setOperationState(operation.requestId, 'failed', { error: reason })
      for (const row of snapshot.outbox) {
        if (row.operationId === operation.requestId && row.state === 'pending') {
          store.markOutboxFailed(row.id, reason)
        }
      }
      classifications.push({ requestId: operation.requestId, type, from: 'queued', to: 'failed', reason })
      continue
    }
    if (type === 'decision') {
      const branchId = operation.payload?.branchId
      let branch
      try {
        branch = store.branch(branchId)
      } catch (error) {
        const reason = `branch ${String(branchId)} is unavailable: ${messageOf(error)}`
        store.setOperationState(operation.requestId, 'blocked', { error: reason })
        classifications.push({ requestId: operation.requestId, type: 'decision', from: operation.state, to: 'blocked', branchId, reason })
        unresolved.push({ requestId: operation.requestId, kind: 'decision', id: String(branchId), reason })
        continue
      }
      if (branch.state === 'decided') {
        store.setOperationState(operation.requestId, 'succeeded')
        classifications.push({ requestId: operation.requestId, type: 'decision', from: operation.state, to: 'succeeded', branchId, branchState: 'decided' })
      } else if (branch.state === 'unknown') {
        const reason = `ending on ${branchId} is unknown after reconciliation`
        store.setOperationState(operation.requestId, 'unknown', { error: reason })
        classifications.push({ requestId: operation.requestId, type: 'decision', from: operation.state, to: 'unknown', branchId, reason })
        unresolved.push({ requestId: operation.requestId, kind: 'decision', id: branchId, reason })
      } else {
        const reason = `branch ${branchId} is ${branch.state} after reconciliation`
        store.setOperationState(operation.requestId, 'blocked', { error: reason })
        classifications.push({ requestId: operation.requestId, type: 'decision', from: operation.state, to: 'blocked', branchId, reason })
        unresolved.push({ requestId: operation.requestId, kind: 'decision', id: branchId, reason })
      }
      continue
    }
    if (type === 'capture') {
      const result = await reconcileCapture({ store, adapter, run, operation, topology })
      const { unresolved: isUnresolved, ...rest } = result
      classifications.push(rest)
      if (isUnresolved) {
        unresolved.push({
          requestId: operation.requestId, kind: 'capture',
          id: `${runId}:${rest.epoch ?? 'unknown'}`, reason: rest.reason ?? 'capture unresolved',
        })
      }
      continue
    }
    if (type === 'fork') {
      const prefix = `br-${operation.requestId}-`
      const quarantined = []
      for (const branch of store.branches(runId)) {
        if (!branch.branchId.startsWith(prefix) || branch.state !== 'created') continue
        store.saveBranch({
          branchId: branch.branchId, runId, checkpointId: branch.checkpointId,
          networkId: branch.networkId, mapping: branch.mapping,
          matchedProof: branch.matchedProof, state: 'quarantined',
        })
        store.appendEvent(
          runId, 'branch.quarantined',
          { branchId: branch.branchId, reason: 'interrupted during restore', providerIds: [] },
          { operationId: operation.requestId },
        )
        quarantined.push(branch.branchId)
      }
      store.setOperationState(operation.requestId, 'failed', { error: 'interrupted during restore' })
      classifications.push({ requestId: operation.requestId, type: 'fork', from: operation.state, to: 'failed', quarantined })
      continue
    }
    const reason = 'interrupted before completion'
    store.setOperationState(operation.requestId, 'failed', { error: reason })
    classifications.push({ requestId: operation.requestId, type, from: operation.state, to: 'failed', reason })
  }

  // Branches left unknown stay blocked and are reported.
  for (const branch of store.branches(runId)) {
    if (branch.state !== 'unknown') continue
    if (unresolved.some(item => item.kind === 'decision' && item.id === branch.branchId)) continue
    unresolved.push({
      requestId: branch.decisionIntent?.requestId ?? null,
      kind: 'decision', id: branch.branchId, reason: 'branch outcome is unknown',
    })
  }

  const preview = await previewCleanup({ store, adapter, runId })
  if (!preview.ok) {
    unresolved.push({ requestId, kind: 'inventory', id: runId, reason: preview.error })
    addIds(preview.providerIds ?? [])
  }
  const blocked = unresolved.length > 0 ||
    classifications.some(item => item.to === 'blocked' || item.to === 'unknown')
  if (blocked) {
    const parts = unresolved.map(item => `${item.kind}/${item.id}: ${item.reason}`)
    store.setOperationState(requestId, 'blocked', {
      error: parts.length > 0 ? `reconcile blocked: ${parts.join('; ')}` : 'reconcile blocked: unresolved classifications',
    })
  } else {
    store.setOperationState(requestId, 'succeeded')
  }
  return {
    duplicate: false,
    classifications,
    removedPoints: [],
    preview,
    operation: store.getOperation(requestId),
    unresolved,
    providerIds: dedupe(providerIds),
  }
}
