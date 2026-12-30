import { expectedOutcomes, planBarrierRecovery, requireSameProof } from '../domain/coordinator.mjs'
import { NotFoundError } from '../store/store.mjs'

const ROLES = ['app', 'db']
const KINDS = ['vm', 'disk', 'network', 'point']
const INVENTORY_KEY = { vm: 'machines', disk: 'disks', network: 'networks', point: 'points' }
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

function dedupeIds(...lists) {
  const out = []
  const seen = new Set()
  for (const list of lists) {
    for (const id of Array.isArray(list) ? list : [list]) {
      if (typeof id !== 'string' || id.length === 0) continue
      if (seen.has(id)) continue
      seen.add(id)
      out.push(id)
    }
  }
  return out
}

function idOf(value) {
  if (typeof value === 'string') return value.length > 0 ? value : undefined
  if (isPlainObject(value) && typeof value.id === 'string' && value.id.length > 0) return value.id
  return undefined
}

// Latest checkpoint that carries a topology, preferring ready checkpoints.
function latestTopology(checkpoints) {
  const withTopology = (Array.isArray(checkpoints) ? checkpoints : [])
    .filter(checkpoint => isPlainObject(checkpoint?.topology))
  if (withTopology.length === 0) return null
  const ready = withTopology.filter(checkpoint => checkpoint.status === 'ready')
  const pool = ready.length > 0 ? ready : withTopology
  let best = null
  for (const checkpoint of pool) {
    if (best === null || checkpoint.epoch > best.epoch) best = checkpoint
  }
  return best === null ? null : best.topology
}

function buildOwned(run, resources, topology) {
  const owned = []
  const seen = new Set()
  const keyOf = (kind, id) => `${kind}\u0000${id}`
  for (const resource of resources) {
    if (!isPlainObject(resource)) continue
    if (resource.lifecycle === 'removed') continue
    if (typeof resource.providerId !== 'string' || resource.providerId.length === 0) continue
    const key = keyOf(resource.kind, resource.providerId)
    if (seen.has(key)) continue
    seen.add(key)
    owned.push({
      kind: resource.kind,
      id: resource.providerId,
      logicalName: resource.logicalName,
      lifecycle: resource.lifecycle,
      operationId: resource.operationId ?? null,
      dependencies: Array.isArray(resource.dependencies) ? [...resource.dependencies] : [],
      synthetic: false,
    })
  }
  if (isPlainObject(topology)) {
    const add = entry => {
      if (typeof entry.id !== 'string' || entry.id.length === 0) return
      const key = keyOf(entry.kind, entry.id)
      if (seen.has(key)) return
      seen.add(key)
      owned.push({
        kind: entry.kind,
        id: entry.id,
        logicalName: entry.logicalName,
        lifecycle: 'created',
        operationId: null,
        dependencies: entry.dependencies,
        synthetic: true,
      })
    }
    const network = topology.network
    const networkDeps = typeof network === 'string' && network.length > 0 ? [network] : []
    add({
      kind: 'network',
      id: network,
      logicalName: 'source-network',
      dependencies: [],
    })
    const topologyRoles = isPlainObject(topology.vms) && Object.keys(topology.vms).length > 0
      ? Object.keys(topology.vms)
      : ROLES
    for (const role of topologyRoles) {
      add({
        kind: 'disk',
        id: topology.disks?.[role],
        logicalName: `source-${role}-disk`,
        dependencies: [...networkDeps],
      })
    }
    for (const role of topologyRoles) {
      const vm = typeof run.source?.[role] === 'string' && run.source[role].length > 0
        ? run.source[role]
        : topology.vms?.[role]
      const dependencies = []
      if (typeof topology.disks?.[role] === 'string' && topology.disks[role].length > 0) {
        dependencies.push(topology.disks[role])
      }
      dependencies.push(...networkDeps)
      add({
        kind: 'vm',
        id: vm,
        logicalName: `source-${role}-vm`,
        dependencies,
      })
    }
  }
  return owned
}

function inventorySets(live) {
  const sets = { vm: new Set(), disk: new Set(), network: new Set(), point: new Set() }
  for (const kind of KINDS) {
    const list = live?.[INVENTORY_KEY[kind]]
    if (!Array.isArray(list)) continue
    for (const item of list) {
      const id = idOf(item)
      if (id !== undefined) sets[kind].add(id)
    }
  }
  return sets
}

function classifyOwned(owned, live) {
  const sets = inventorySets(live)
  const ownedIds = { vm: new Set(), disk: new Set(), network: new Set(), point: new Set() }
  for (const entry of owned) {
    if (ownedIds[entry.kind] !== undefined) ownedIds[entry.kind].add(entry.id)
  }
  const classified = owned.map(entry => ({
    ...entry,
    present: sets[entry.kind]?.has(entry.id) ?? false,
  }))
  const present = classified.filter(entry => entry.present).map(entry => entry.id)
  const missing = classified.filter(entry => !entry.present).map(entry => entry.id)
  const foreign = { machines: [], disks: [], networks: [], points: [] }
  for (const kind of KINDS) {
    for (const id of sets[kind]) {
      if (!ownedIds[kind].has(id)) foreign[INVENTORY_KEY[kind]].push(id)
    }
  }
  return { classified, present, missing, foreign }
}

// Read-only preview: which recorded (owned) resources are still present in the
// provider inventory, which are already gone and which live entries are foreign.
export async function previewCleanup({ store, adapter, runId }) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  const run = store.getRun(runId)
  const topology = latestTopology(store.checkpoints(runId))
  const owned = buildOwned(run, store.resources(), topology)
  let live
  try {
    live = await adapter.inventory()
  } catch (error) {
    return {
      ok: false,
      error: messageOf(error),
      providerIds: dedupeIds(error?.providerIds ?? []),
      partial: error?.partial ?? null,
      owned,
    }
  }
  const { classified, present, missing, foreign } = classifyOwned(owned, live)
  return { ok: true, owned: classified, present, missing, foreign }
}

function sourceGroupFor(run, topology) {
  return {
    resources: {
      network: topology?.network,
      vms: { app: run.source.app, db: run.source.db },
      disks: isPlainObject(topology?.disks) ? { ...topology.disks } : {},
      points: {},
    },
    app: run.source.app,
    db: run.source.db,
    ip: topology?.ip,
  }
}

export class ReconcileError extends Error {
  constructor(message, { status, providerIds = [], unresolved = [], cause } = {}) {
    if (status !== 'blocked' && status !== 'unknown') {
      throw new Error(`ReconcileError status must be "blocked" or "unknown", got ${JSON.stringify(status)}`)
    }
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'ReconcileError'
    this.status = status
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    const inherited = cause !== null && typeof cause === 'object' && Array.isArray(cause.providerIds)
      ? cause.providerIds
      : []
    this.providerIds = dedupeIds(ids, inherited)
    this.unresolved = Array.isArray(unresolved) ? [...unresolved] : []
    this.cause = cause
  }
}

// Restart reconciliation. Never dispatches SQL or external writes; the only
// provider mutations are proven relay recovery and removal of owned orphan
// points after the source resume has been verified.
export async function reconcileRun({ store, adapter, runId, requestId, expectedRevision }) {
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
  const inside = 1000 - run.debit
  let live
  try {
    live = await adapter.inventory()
  } catch (error) {
    const message = `reconcile blocked: inventory read failed: ${messageOf(error)}`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new ReconcileError(message, {
      status: 'blocked',
      providerIds: error?.providerIds ?? [],
      unresolved: [],
      cause: error,
    })
  }

  const classifications = []
  const removedPoints = []
  const unresolved = []
  const providerIds = []
  const addProviderIds = ids => {
    for (const id of Array.isArray(ids) ? ids : [ids]) {
      if (typeof id === 'string' && id.length > 0) providerIds.push(id)
    }
  }
  const livePointIds = inventorySets(live).point
  const outcomes = expectedOutcomes(run.debit).outcomes
  const topology = latestTopology(snapshot.checkpoints)
  const sourceGroup = sourceGroupFor(run, topology)
  const outstanding = snapshot.operations.filter(operation =>
    operation.requestId !== requestId && OUTSTANDING_STATES.includes(operation.state))

  const markResourceRemoved = (kind, id) => {
    try {
      store.setResourceLifecycle(kind, id, 'removed')
    } catch (error) {
      if (!(error instanceof NotFoundError)) throw error
    }
  }

  const reconcileDecision = async ({ branchId, branch }) => {
    const decision = branch.decisionIntent?.decision
    const expected = typeof decision === 'string' && Object.hasOwn(outcomes, decision)
      ? outcomes[decision]
      : undefined
    let observer = null
    let readOk = false
    if (expected !== undefined) {
      try {
        const answer = await adapter.rpc(branch.mapping?.vms?.db, 'balance')
        if (Number.isInteger(answer)) {
          observer = answer
          readOk = true
        }
      } catch (error) {
        addProviderIds(error?.providerIds ?? [])
      }
    }
    if (expected !== undefined && expected !== 1000 && readOk && observer === expected) {
      store.completeDecision(branchId, {
        state: 'decided',
        receipt: { recovered: true, observer, reconciled: true },
        finalObserver: observer,
      })
      return { to: 'decided', recovered: true, observer, decision }
    }
    const reason = expected === undefined
      ? 'decision intent is invalid'
      : 'reconciled without conclusive observer'
    store.completeDecision(branchId, {
      state: 'unknown',
      reason,
      finalObserver: readOk ? observer : null,
    })
    return { to: 'unknown', recovered: false, observer: readOk ? observer : null, decision, reason }
  }

  const reconcileCaptureOp = async operation => {
    const started = snapshot.events.find(event =>
      event.type === 'capture.started' && event.op === operation.requestId)
    const epoch = started?.data?.epoch
    if (!Number.isSafeInteger(epoch) || epoch < 1) {
      const reason = 'interrupted before capture scope'
      store.setOperationState(operation.requestId, 'failed', { error: reason })
      classifications.push({
        requestId: operation.requestId,
        type: 'capture',
        from: operation.state,
        to: 'failed',
        reason,
      })
      return
    }
    let checkpoint
    try {
      checkpoint = store.checkpoint(runId, epoch)
    } catch (error) {
      const reason = `checkpoint ${runId}:${epoch} is unavailable: ${messageOf(error)}`
      store.setOperationState(operation.requestId, 'blocked', { error: reason })
      classifications.push({
        requestId: operation.requestId,
        type: 'capture',
        from: operation.state,
        to: 'blocked',
        epoch,
        reason,
      })
      unresolved.push({
        requestId: operation.requestId,
        kind: 'checkpoint',
        id: `${runId}:${epoch}`,
        reason,
      })
      return
    }
    if (checkpoint.status === 'ready') {
      if (operation.state !== 'succeeded') store.setOperationState(operation.requestId, 'succeeded')
      classifications.push({
        requestId: operation.requestId,
        type: 'capture',
        from: operation.state,
        to: 'succeeded',
        epoch,
        reason: 'checkpoint already published',
      })
      return
    }

    let blockedReason = null
    let resumed = null
    try {
      if (!isPlainObject(checkpoint.sourceProof)) {
        throw new Error('checkpoint source proof is missing')
      }
      const states = []
      for (const role of ROLES) {
        const status = await adapter.rpc(run.source[role], 'status')
        if (!isPlainObject(status) || status.role !== role) {
          throw new Error(`guest ${role} status role mismatch during reconciliation`)
        }
        states.push({ role, phase: status.phase, epoch: status.epoch })
      }
      const plan = planBarrierRecovery(states, epoch)
      if (plan.action === 'relink') {
        await adapter.link(sourceGroup)
      } else if (plan.action === 'disarm') {
        for (const role of plan.roles) await adapter.rpc(run.source[role], 'disarm', String(epoch))
      } else if (plan.action === 'seal') {
        await adapter.rpc(run.source[plan.role], 'seal', String(epoch))
        await adapter.link(sourceGroup)
      } else {
        throw new Error('barrier states do not permit a proven recovery')
      }
      const proof = await adapter.inspect(sourceGroup, inside)
      requireSameProof(proof, checkpoint.sourceProof)
      resumed = proof
    } catch (error) {
      blockedReason = messageOf(error)
      addProviderIds(error?.providerIds ?? [])
      addProviderIds([run.source.app, run.source.db])
    }

    if (blockedReason !== null) {
      const reason = `capture blocked during reconcile: ${blockedReason}`
      store.abortCapture({ runId, epoch, status: 'blocked', reason, resumed: false })
      store.setOperationState(operation.requestId, 'blocked', { error: reason })
      const orphanPoints = store.resources().filter(resource =>
        resource.kind === 'point' &&
        resource.operationId === operation.requestId &&
        resource.lifecycle !== 'removed')
      for (const point of orphanPoints) {
        unresolved.push({
          requestId: operation.requestId,
          kind: 'point',
          id: point.providerId,
          reason,
        })
        addProviderIds([point.providerId])
      }
      if (orphanPoints.length === 0) {
        unresolved.push({
          requestId: operation.requestId,
          kind: 'capture',
          id: `${runId}:${epoch}`,
          reason,
        })
      }
      classifications.push({
        requestId: operation.requestId,
        type: 'capture',
        from: operation.state,
        to: 'blocked',
        epoch,
        reason,
        pointIds: orphanPoints.map(point => point.providerId),
      })
      return
    }

    // Source resume is verified: remove owned orphan points, then abort the capture.
    store.appendEvent(
      runId,
      'source.resumed',
      { epoch, proof: resumed },
      { operationId: operation.requestId },
    )
    const orphanPoints = store.resources().filter(resource =>
      resource.kind === 'point' &&
      resource.operationId === operation.requestId &&
      resource.lifecycle !== 'removed')
    const removedForOp = []
    const removalFailures = []
    for (const point of [...orphanPoints].reverse()) {
      const id = point.providerId
      if (!livePointIds.has(id)) {
        markResourceRemoved('point', id)
        continue
      }
      try {
        await adapter.removePoint(id)
        livePointIds.delete(id)
        markResourceRemoved('point', id)
        removedForOp.push(id)
        removedPoints.push(id)
      } catch (error) {
        addProviderIds(error?.providerIds ?? [])
        const reason = messageOf(error)
        removalFailures.push({ id, reason })
        unresolved.push({ requestId: operation.requestId, kind: 'point', id, reason })
        addProviderIds([id])
      }
    }
    const abortReason = removalFailures.length === 0
      ? 'reconciled after restart'
      : `reconciled after restart (point removal failed: ${removalFailures.map(item => `${item.id}: ${item.reason}`).join('; ')})`
    store.abortCapture({
      runId,
      epoch,
      status: 'aborted',
      reason: abortReason,
      receipts: checkpoint.receipts,
      resumed: true,
    })
    store.setOperationState(operation.requestId, 'failed', {
      error: removalFailures.length === 0
        ? 'interrupted capture reconciled'
        : 'interrupted capture reconciled with unresolved points',
    })
    classifications.push({
      requestId: operation.requestId,
      type: 'capture',
      from: operation.state,
      to: 'failed',
      epoch,
      resumed: true,
      removedPoints: removedForOp,
    })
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
      classifications.push({
        requestId: operation.requestId,
        type,
        from: 'queued',
        to: 'failed',
        reason,
      })
      continue
    }
    if (type === 'capture') {
      await reconcileCaptureOp(operation)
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
        classifications.push({
          requestId: operation.requestId,
          type: 'decision',
          from: operation.state,
          to: 'blocked',
          branchId: branchId ?? null,
          reason,
        })
        unresolved.push({ requestId: operation.requestId, kind: 'decision', id: String(branchId), reason })
        addProviderIds([branchId])
        continue
      }
      if (branch.state === 'decided') {
        store.setOperationState(operation.requestId, 'succeeded')
        classifications.push({
          requestId: operation.requestId,
          type: 'decision',
          from: operation.state,
          to: 'succeeded',
          branchId,
          branchState: 'decided',
        })
        continue
      }
      if (branch.state !== 'deciding' && branch.state !== 'unknown') {
        const reason = 'interrupted before decision intent'
        store.setOperationState(operation.requestId, 'failed', { error: reason })
        classifications.push({
          requestId: operation.requestId,
          type: 'decision',
          from: operation.state,
          to: 'failed',
          branchId,
          branchState: branch.state,
          reason,
        })
        continue
      }
      const outcome = await reconcileDecision({ branchId, branch })
      addProviderIds([branchId, branch.mapping?.vms?.db])
      if (outcome.to === 'decided') {
        store.setOperationState(operation.requestId, 'succeeded')
        classifications.push({
          requestId: operation.requestId,
          type: 'decision',
          from: operation.state,
          to: 'decided',
          branchId,
          decision: outcome.decision,
          recovered: true,
          observer: outcome.observer,
        })
      } else {
        const reason = `decision on ${branchId} is unknown: ${outcome.reason}`
        store.setOperationState(operation.requestId, 'unknown', { error: reason })
        classifications.push({
          requestId: operation.requestId,
          type: 'decision',
          from: operation.state,
          to: 'unknown',
          branchId,
          decision: outcome.decision,
          observer: outcome.observer,
          reason: outcome.reason,
        })
        unresolved.push({
          requestId: operation.requestId,
          kind: 'decision',
          id: branchId,
          reason: outcome.reason,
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
          branchId: branch.branchId,
          runId,
          checkpointId: branch.checkpointId,
          networkId: branch.networkId,
          mapping: branch.mapping,
          matchedProof: branch.matchedProof,
          state: 'quarantined',
        })
        store.appendEvent(
          runId,
          'branch.quarantined',
          { branchId: branch.branchId, reason: 'interrupted during restore', providerIds: [] },
          { operationId: operation.requestId },
        )
        quarantined.push(branch.branchId)
      }
      store.setOperationState(operation.requestId, 'failed', { error: 'interrupted during restore' })
      classifications.push({
        requestId: operation.requestId,
        type: 'fork',
        from: operation.state,
        to: 'failed',
        quarantined,
      })
      continue
    }
    const reason = 'interrupted before completion'
    store.setOperationState(operation.requestId, 'failed', { error: reason })
    classifications.push({
      requestId: operation.requestId,
      type,
      from: operation.state,
      to: 'failed',
      reason,
    })
  }

  // Decision intents left in 'deciding' without an outstanding operation.
  for (const branch of store.branches(runId)) {
    if (branch.state !== 'deciding') continue
    const intentRequestId = branch.decisionIntent?.requestId ?? null
    const outcome = await reconcileDecision({ branchId: branch.branchId, branch })
    addProviderIds([branch.branchId, branch.mapping?.vms?.db])
    if (outcome.to === 'decided') {
      classifications.push({
        requestId: intentRequestId,
        type: 'decision',
        from: 'deciding',
        to: 'decided',
        branchId: branch.branchId,
        orphaned: true,
        decision: outcome.decision,
        recovered: true,
        observer: outcome.observer,
      })
    } else {
      classifications.push({
        requestId: intentRequestId,
        type: 'decision',
        from: 'deciding',
        to: 'unknown',
        branchId: branch.branchId,
        orphaned: true,
        decision: outcome.decision,
        observer: outcome.observer,
        reason: outcome.reason,
      })
      unresolved.push({
        requestId: intentRequestId,
        kind: 'decision',
        id: branch.branchId,
        reason: outcome.reason,
      })
    }
  }

  const preview = await previewCleanup({ store, adapter, runId })
  if (!preview.ok) {
    unresolved.push({ requestId, kind: 'inventory', id: runId, reason: preview.error })
    addProviderIds(preview.providerIds)
  }

  const blocked = unresolved.length > 0 ||
    classifications.some(item => item.to === 'blocked' || item.to === 'unknown')
  if (blocked) {
    const parts = unresolved.map(item => `${item.kind}/${item.id}: ${item.reason}`)
    const message = parts.length > 0
      ? `reconcile blocked: ${parts.join('; ')}`
      : 'reconcile blocked: unresolved classifications'
    store.setOperationState(requestId, 'blocked', { error: message })
  } else {
    store.setOperationState(requestId, 'succeeded')
  }

  return {
    duplicate: false,
    classifications,
    removedPoints,
    preview,
    operation: store.getOperation(requestId),
    unresolved,
    providerIds: dedupeIds(providerIds),
  }
}
