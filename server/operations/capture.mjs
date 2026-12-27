import { planBarrierRecovery, requireSameProof, verifyReceipts } from '../domain/coordinator.mjs'
import { ProviderError } from '../virtax/adapter.mjs'

const ROLES = ['app', 'db']

export const INJECTION_POINTS = [
  'before-arm',
  'after-arm-app',
  'after-arm-db',
  'before-seal',
  'after-seal-app',
  'after-seal-db',
  'after-receipts',
  'before-point-db',
  'after-point-db',
  'before-ready-db',
  'after-ready-db',
  'before-point-app',
  'after-point-app',
  'before-ready-app',
  'after-ready-app',
  'before-resume',
  'after-resume',
  'before-publish',
]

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

function requireSource(source) {
  requireObject(source, 'source')
  requireObject(source.resources, 'source.resources')
  requireString(source.resources.network, 'source.resources.network')
  requireObject(source.resources.vms, 'source.resources.vms')
  requireObject(source.resources.disks, 'source.resources.disks')
  for (const role of ROLES) {
    requireString(source.resources.vms[role], `source.resources.vms.${role}`)
    requireString(source.resources.disks[role], `source.resources.disks.${role}`)
    requireObject(source[role], `source.${role}`)
    requireString(source[role].id, `source.${role}.id`)
  }
  requireString(source.ip, 'source.ip')
  return source
}

export class CaptureError extends Error {
  constructor(message, {
    status,
    epoch = null,
    providerIds = [],
    removedPoints = [],
    resumed = false,
    cause,
  } = {}) {
    if (status !== 'aborted' && status !== 'blocked') {
      throw new Error(`CaptureError status must be "aborted" or "blocked", got ${JSON.stringify(status)}`)
    }
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'CaptureError'
    this.status = status
    this.epoch = epoch
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    const inherited = cause instanceof ProviderError || cause instanceof CaptureError ? cause.providerIds : []
    this.providerIds = [...new Set([...ids, ...inherited].filter(id => typeof id === 'string' && id.length > 0))]
    this.removedPoints = Array.isArray(removedPoints) ? [...removedPoints] : []
    this.resumed = resumed === true
    this.cause = cause
  }
}

export function sourceTopology(source) {
  return {
    network: source.resources.network,
    vms: { app: source.resources.vms.app, db: source.resources.vms.db },
    disks: { app: source.resources.disks.app, db: source.resources.disks.db },
    ip: source.ip,
  }
}

function sameArmAck(ack, { role, epoch, generation }) {
  if (!isPlainObject(ack)) return false
  const keys = Object.keys(ack)
  if (keys.length !== 4) return false
  return ack.role === role && ack.phase === 'armed' && ack.epoch === epoch && ack.generation === generation
}

function sameStatusPhase(status, role, phase) {
  return isPlainObject(status) &&
    status.role === role &&
    status.phase === phase &&
    Number.isInteger(status.epoch) &&
    Number.isInteger(status.generation)
}

export async function captureCheckpoint({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  source,
  name,
  failAt = null,
  onTiming = null,
  nowMs = () => performance.now(),
}) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  requireSource(source)
  requireString(name, 'name')
  if (failAt !== null && failAt !== undefined && !INJECTION_POINTS.includes(failAt)) {
    throw new Error(`unknown failAt injection point: ${JSON.stringify(failAt)}`)
  }
  if (onTiming !== null && onTiming !== undefined && typeof onTiming !== 'function') {
    throw new Error('onTiming must be a function')
  }
  if (typeof nowMs !== 'function') {
    throw new Error('nowMs must be a function')
  }
  const inject = point => {
    if (failAt === point) throw new Error(`injected failure: ${point}`)
  }

  // 1-2. Persist the command intent before any external write; never repeat a capture.
  const accepted = store.submitCommand({ requestId, runId, expectedRevision, type: 'capture', name })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')

  // 3-5. Pre-cut proof and durable epoch allocation happen before the first arm.
  const run = store.getRun(runId)
  const inside = 1000 - run.debit
  let proof
  let epoch
  try {
    proof = await adapter.inspect(source, inside)
    const begun = store.beginCapture({
      runId,
      requestId,
      proof,
      topology: sourceTopology(source),
    })
    epoch = begun.epoch
  } catch (error) {
    try {
      store.setOperationState(requestId, 'failed', { error: messageOf(error) })
    } catch {}
    throw error
  }

  let generation = null
  let receiptsSoFar = null
  const createdPoints = []
  // Pause is measured from just before arming to a verified source resume.
  const t0 = nowMs()

  try {
    // 6. Both guests must be open on the same link generation before arming.
    const statuses = {}
    for (const role of ROLES) {
      const status = await adapter.rpc(source[role], 'status')
      if (!isPlainObject(status) || status.role !== role) {
        throw new Error(`guest ${role} status role mismatch`)
      }
      if (status.phase !== 'open') {
        throw new Error(`guest ${role} is not open: phase ${JSON.stringify(status.phase)}`)
      }
      if (!Number.isSafeInteger(status.generation) || status.generation < 1) {
        throw new Error(`guest ${role} status generation is invalid`)
      }
      statuses[role] = status
    }
    if (statuses.app.generation !== statuses.db.generation) {
      throw new Error(
        `guest generations differ: app ${statuses.app.generation}, db ${statuses.db.generation}`,
      )
    }
    generation = statuses.app.generation

    // 7. Arm both guests (app then db).
    inject('before-arm')
    for (const [role, peer] of [['app', 'db'], ['db', 'app']]) {
      const ack = await adapter.rpc(source[role], 'arm', String(epoch), String(generation), peer)
      if (!sameArmAck(ack, { role, epoch, generation })) {
        throw new Error(`guest ${role} arm acknowledgement was invalid: ${JSON.stringify(ack)}`)
      }
      store.appendEvent(
        runId,
        'participant.armed',
        { role, epoch, generation },
        { operationId: requestId },
      )
      inject(role === 'app' ? 'after-arm-app' : 'after-arm-db')
    }

    // 8. Drain app then DB, verify reciprocal receipts and persist them before any capture.
    inject('before-seal')
    const appReceipt = await adapter.rpc(source.app, 'seal', String(epoch))
    inject('after-seal-app')
    const dbReceipt = await adapter.rpc(source.db, 'seal', String(epoch))
    inject('after-seal-db')
    verifyReceipts(appReceipt, dbReceipt, epoch, generation)
    receiptsSoFar = { app: appReceipt, db: dbReceipt }
    store.appendEvent(
      runId,
      'participant.sealed',
      { role: 'app', epoch, generation, tx: appReceipt.sent, rx: appReceipt.received },
      { operationId: requestId },
    )
    store.appendEvent(
      runId,
      'participant.sealed',
      { role: 'db', epoch, generation, tx: dbReceipt.sent, rx: dbReceipt.received },
      { operationId: requestId },
    )
    store.saveCheckpoint({
      runId,
      epoch,
      status: 'pending',
      sourceProof: proof,
      receipts: { app: appReceipt, db: dbReceipt },
      topology: sourceTopology(source),
    })
    inject('after-receipts')

    // 9. Capture DB then app points, persisting each ID before waiting for readiness.
    const points = {}
    for (const role of ['db', 'app']) {
      inject(`before-point-${role}`)
      const point = await adapter.capture(source[role], `${name}-${role}`)
      createdPoints.push({ role, id: point.id })
      store.addResource({
        operationId: requestId,
        logicalName: `${role}-point`,
        kind: 'point',
        providerId: point.id,
        dependencies: [source.resources.vms[role]],
        ownerEvidence: { epoch, of: source[role].id },
      })
      store.appendEvent(
        runId,
        'point.requested',
        { role, point: point.id, of: source[role].id, epoch },
        { operationId: requestId },
      )
      inject(`after-point-${role}`)
      inject(`before-ready-${role}`)
      const ready = await adapter.waitReady(point, { of: source[role].id })
      points[role] = ready
      store.appendEvent(
        runId,
        'point.ready',
        { role, point: ready.id, of: ready.of, boot: ready.disks.boot, epoch },
        { operationId: requestId },
      )
      inject(`after-ready-${role}`)
    }

    // 10. Relink the source with a fresh ticket and verify the full pre-cut proof.
    inject('before-resume')
    await adapter.link(source)
    const resumed = await adapter.inspect(source, inside)
    requireSameProof(resumed, proof)
    onTiming?.('pause', nowMs() - t0, { epoch })
    store.appendEvent(runId, 'source.resumed', { epoch, proof: resumed }, { operationId: requestId })
    inject('after-resume')

    // 11. Publish the ready checkpoint in one database transaction.
    inject('before-publish')
    const mapping = {
      app: {
        point: points.app.id,
        sourceVm: source.resources.vms.app,
        disk: points.app.disks.boot,
        of: points.app.of,
      },
      db: {
        point: points.db.id,
        sourceVm: source.resources.vms.db,
        disk: points.db.disks.boot,
        of: points.db.of,
      },
    }
    const checkpoint = store.publishCheckpoint({
      runId,
      epoch,
      sourceProof: proof,
      receipts: { app: appReceipt, db: dbReceipt },
      mapping,
      topology: sourceTopology(source),
      requestId,
    })
    store.setOperationState(requestId, 'succeeded')
    return {
      duplicate: false,
      epoch,
      checkpoint,
      points: { app: points.app, db: points.db },
      receipts: { app: appReceipt, db: dbReceipt },
      proof: resumed,
      operation: store.getOperation(requestId),
    }
  } catch (error) {
    // 12. Failure handling: never publish, prove source resume, then remove own orphans.
    const baseReason = messageOf(error)
    try {
      store.appendEvent(runId, 'capture.failed', { epoch, reason: baseReason }, { operationId: requestId })
    } catch {}
    const errorProviderIds = error instanceof ProviderError || error instanceof CaptureError
      ? error.providerIds
      : []
    const pointProviderIds = createdPoints.map(created => created.id)
    const providerIds = [...errorProviderIds, ...pointProviderIds]

    let recoveryFailure = null
    try {
      const states = []
      for (const role of ROLES) {
        const status = await adapter.rpc(source[role], 'status')
        if (!isPlainObject(status) || status.role !== role) {
          throw new Error(`guest ${role} status role mismatch during recovery`)
        }
        states.push({ role, phase: status.phase, epoch: status.epoch })
      }
      const plan = planBarrierRecovery(states, epoch)
      if (plan.action === 'relink') {
        await adapter.link(source)
      } else if (plan.action === 'disarm') {
        for (const role of plan.roles) await adapter.rpc(source[role], 'disarm', String(epoch))
      } else if (plan.action === 'seal') {
        await adapter.rpc(source[plan.role], 'seal', String(epoch))
        await adapter.link(source)
      } else {
        throw new Error('barrier states do not permit a proven recovery')
      }
      const resumedProof = await adapter.inspect(source, inside)
      requireSameProof(resumedProof, proof)
      store.appendEvent(runId, 'source.resumed', { epoch, proof: resumedProof }, { operationId: requestId })
    } catch (recoveryError) {
      recoveryFailure = recoveryError
    }

    if (recoveryFailure === null) {
      onTiming?.('pause', nowMs() - t0, { epoch })
    }

    if (recoveryFailure !== null) {
      const reason = `${baseReason} (recovery blocked: ${messageOf(recoveryFailure)})`
      store.abortCapture({
        runId,
        epoch,
        status: 'blocked',
        reason,
        receipts: receiptsSoFar,
        resumed: false,
      })
      store.setOperationState(requestId, 'blocked', { error: reason })
      throw new CaptureError(`capture blocked: ${reason}`, {
        status: 'blocked',
        epoch,
        providerIds,
        removedPoints: [],
        resumed: false,
        cause: error,
      })
    }

    // Source resume is verified: remove owned orphan points in reverse capture order.
    const removedPoints = []
    const removalFailures = []
    for (const created of [...createdPoints].reverse()) {
      try {
        await adapter.removePoint(created.id)
        store.setResourceLifecycle('point', created.id, 'removed')
        removedPoints.push(created.id)
      } catch (removeError) {
        removalFailures.push(`${created.id}: ${messageOf(removeError)}`)
      }
    }
    const reason = removalFailures.length === 0
      ? baseReason
      : `${baseReason} (point removal failed: ${removalFailures.join('; ')})`
    store.abortCapture({
      runId,
      epoch,
      status: 'aborted',
      reason,
      receipts: receiptsSoFar,
      resumed: true,
    })
    store.setOperationState(requestId, 'failed', { error: reason })
    throw new CaptureError(`capture aborted: ${reason}`, {
      status: 'aborted',
      epoch,
      providerIds,
      removedPoints,
      resumed: true,
      cause: error,
    })
  }
}
