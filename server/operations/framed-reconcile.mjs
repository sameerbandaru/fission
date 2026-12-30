// F89: Reconcile interrupted framed captures, restores and ordered resolutions.
import {
  compareFramedCutStates,
  compareFramedReleased,
  sanitizeFramedProof,
  verifyFramedCutProof,
  verifyFramedReleasedState,
} from '../domain/framed.mjs'
import { planContentionRecovery } from '../domain/contention.mjs'
import { ReconcileError, previewCleanup } from './reconcile.mjs'
import { reconcileBranch } from './contention-reconcile.mjs'
import {
  FRAMED_APPS,
  collectFramedProof,
  collectFramedReleasedState,
} from './framed-capture.mjs'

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

async function framedEndpointStates(adapter, source) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const states = []
  for (const sid of FRAMED_APPS) {
    const app = await rpc(source.resources.vms[sid], 'status')
    states.push({ role: 'app', sessionId: sid, phase: app?.relay?.phase, epoch: app?.relay?.epoch ?? 0 })
    const db = await rpc(source.resources.vms.db, 'status', sid)
    states.push({ role: 'db', sessionId: sid, phase: db?.phase, epoch: db?.epoch ?? 0 })
  }
  return states
}

async function reconcileFramedCapture({ store, adapter, run, operation, topology }) {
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
    return { requestId: operation.requestId, type: 'capture', from: operation.state, to: 'blocked', epoch, reason, unresolved: true }
  }
  if (checkpoint.status === 'ready') {
    if (operation.state !== 'succeeded') store.setOperationState(operation.requestId, 'succeeded')
    return { requestId: operation.requestId, type: 'capture', from: operation.state, to: 'succeeded', epoch, reason: 'checkpoint already published' }
  }
  const source = {
    transport: 'framed',
    proofVersion: 2,
    resources: {
      network: topology?.network ?? null,
      vms: { ...(run.source ?? {}) },
      disks: { ...(topology?.disks ?? {}) },
      points: {},
    },
    ip: topology?.ip ?? null,
  }
  let blockedReason = null
  try {
    const states = await framedEndpointStates(adapter, source)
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
    const sealedNow = states.some(s => s.phase === 'sealed') || plan.seal.length > 0
    if (sealedNow) await adapter.linkContention(source)
    const aStatus = await rpc(source.resources.vms['app-a'], 'status')
    if (aStatus.queryState === 'done' && aStatus.queryResult === 900) {
      const released = await collectFramedReleasedState({ adapter, source })
      if (!released.verification.ok) {
        throw new Error(`released recovery rejected: ${released.verification.errors.join('; ')}`)
      }
      const compare = compareFramedReleased(checkpoint.sourceProof, released.state)
      if (!compare.match) throw new Error(`released recovery drifted: ${compare.mismatches.join('; ')}`)
      store.appendEvent(run.id, 'source.resumed', {
        epoch, recovered: true, released: true, readResult: 900,
        proof: sanitizeFramedProof(released.state.proof),
      }, { operationId: operation.requestId })
    } else {
      const closed = await collectFramedProof({ adapter, source, epoch: 0, phases: ['open'] })
      if (!closed.verification.ok) {
        throw new Error(`gate-closed recovery rejected: ${closed.verification.errors.join('; ')}`)
      }
      const compare = compareFramedCutStates(checkpoint.sourceProof, closed.proof)
      if (!compare.match) throw new Error(`gate-closed recovery drifted: ${compare.mismatches.join('; ')}`)
      store.appendEvent(run.id, 'source.resumed', {
        epoch, recovered: true, released: false,
        proof: sanitizeFramedProof(closed.proof),
      }, { operationId: operation.requestId })
    }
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
    return { requestId: operation.requestId, type: 'capture', from: operation.state, to: 'blocked', epoch, reason, unresolved: true }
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
    requestId: operation.requestId, type: 'capture', from: operation.state, to: 'failed',
    epoch, resumed: true, removedPoints: removed, unresolved: failures.length > 0,
  }
}

export async function reconcileFramedRun({ store, adapter, runId, requestId, expectedRevision }) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  const accepted = store.submitCommand({ requestId, runId, expectedRevision, type: 'reconcile' })
  if (accepted.duplicate) return { duplicate: true, operation: accepted.operation, run: accepted.run }
  store.setOperationState(requestId, 'running')
  const snapshot = store.snapshot(runId)
  const run = snapshot.run
  if (run.workload !== 'contention' || run.transport !== 'framed') {
    const message = `run ${runId} is not a framed contention workload`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new ReconcileError(message, { status: 'blocked' })
  }
  try {
    await adapter.inventory()
  } catch (error) {
    const message = `reconcile blocked: inventory read failed: ${messageOf(error)}`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new ReconcileError(message, { status: 'blocked', providerIds: error?.providerIds ?? [], cause: error })
  }
  const classifications = []
  const unresolved = []
  const providerIds = []
  const addIds = ids => { for (const id of Array.isArray(ids) ? ids : [ids]) if (typeof id === 'string' && id.length > 0) providerIds.push(id) }
  const topology = [...snapshot.checkpoints].filter(c => isPlainObject(c.topology))
    .sort((a, b) => b.epoch - a.epoch)[0]?.topology ?? null
  const outstanding = snapshot.operations.filter(operation =>
    operation.requestId !== requestId && OUTSTANDING_STATES.includes(operation.state))

  for (const branch of store.branches(runId)) {
    if (branch.state !== 'deciding') continue
    const outcome = await reconcileBranch({ store, adapter, run, branchId: branch.branchId })
    addIds([branch.branchId, branch.mapping?.vms?.db])
    classifications.push({
      requestId: branch.decisionIntent?.requestId ?? null, type: 'decision',
      from: 'deciding', to: outcome.to, branchId: branch.branchId,
      ending: outcome.ending ?? null, recovered: outcome.to === 'decided',
      finalObserver: outcome.finalObserver ?? null, reason: outcome.reason ?? null,
      mismatches: outcome.mismatches ?? [],
    })
    if (outcome.to !== 'decided' || (outcome.mismatches && outcome.mismatches.length > 0)) {
      unresolved.push({
        requestId: branch.decisionIntent?.requestId ?? null, kind: 'decision', id: branch.branchId,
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
      const result = await reconcileFramedCapture({ store, adapter, run, operation, topology })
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
        store.appendEvent(runId, 'branch.quarantined', {
          branchId: branch.branchId, reason: 'interrupted during restore', providerIds: [],
        }, { operationId: operation.requestId })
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
    duplicate: false, classifications, removedPoints: [], preview,
    operation: store.getOperation(requestId), unresolved, providerIds: dedupe(providerIds),
  }
}
