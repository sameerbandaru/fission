// F79: Coordinated capture and recovery for the three-VM contention workload.
// Four endpoint receipts (app-a, app-b x app/db), three ready points and a
// verified blocked source resume gate publication. The v1 pair path is untouched.
import { setTimeout as realSleep } from 'node:timers/promises'
import { verifyMultiSessionReceipts } from '../domain/topology.mjs'
import {
  compareContentionStates,
  planContentionRecovery,
  sanitizeContentionProof,
  verifyContentionProof,
  verifyDeliveryBaseline,
} from '../domain/contention.mjs'
import { CaptureError } from './capture.mjs'

export const CONTENTION_PARTICIPANTS = ['db', 'app-a', 'app-b']
export const CONTENTION_APPS = ['app-a', 'app-b']
export const CONTENTION_OPENING = 1000
export const CONTENTION_BLOCKER_DEBIT = 100
export const CONTENTION_WAITER_DEBIT = 300
export const CONTENTION_RELATION = 'account'

export const CONTENTION_INJECTION_POINTS = [
  'before-arm',
  'after-arm-app-a',
  'after-arm-db-app-a',
  'after-arm-app-b',
  'after-arm-db-app-b',
  'before-seal',
  'after-seal-app-a',
  'after-seal-db-app-a',
  'after-seal-app-b',
  'after-seal-db-app-b',
  'after-receipts',
  'before-point-db',
  'after-point-db',
  'before-ready-db',
  'after-ready-db',
  'before-point-app-a',
  'after-point-app-a',
  'before-ready-app-a',
  'after-ready-app-a',
  'before-point-app-b',
  'after-point-app-b',
  'before-ready-app-b',
  'after-ready-app-b',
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

function requireContentionSource(source) {
  requireObject(source, 'source')
  requireObject(source.resources, 'source.resources')
  requireString(source.resources.network, 'source.resources.network')
  requireObject(source.resources.vms, 'source.resources.vms')
  requireObject(source.resources.disks, 'source.resources.disks')
  for (const id of CONTENTION_PARTICIPANTS) {
    requireString(source.resources.vms[id], `source.resources.vms.${id}`)
    requireString(source.resources.disks[id], `source.resources.disks.${id}`)
  }
  requireString(source.ip, 'source.ip')
  return source
}

export function contentionTopology(source) {
  const vms = {}
  const disks = {}
  for (const id of CONTENTION_PARTICIPANTS) {
    vms[id] = source.resources.vms[id]
    disks[id] = source.resources.disks[id]
  }
  return {
    network: source.resources.network,
    vms,
    disks,
    ip: source.ip,
    sessions: CONTENTION_APPS.map(id => ({ id, appId: id, dbId: 'db' })),
  }
}

function vmOf(source, id) {
  return source.resources.vms[id]
}

function expectedProofFields(blockerStatus, waiterStatus) {
  return {
    blockerSession: 'app-a',
    waiterSession: 'app-b',
    blockerBackendPid: blockerStatus.backendPid,
    waiterBackendPid: waiterStatus.backendPid,
    blockerXid: blockerStatus.xid,
    waiterXid: waiterStatus.xid,
    blockerAppPid: blockerStatus.appPid,
    waiterAppPid: waiterStatus.appPid,
    blockerNonce: blockerStatus.nonce,
    waiterNonce: waiterStatus.nonce,
    blockerTempUuid: blockerStatus.tempUuid,
    waiterTempUuid: waiterStatus.tempUuid,
    registeredQueryHash: waiterStatus.registeredQueryHash,
    waiterDebit: CONTENTION_WAITER_DEBIT,
    openingBalance: CONTENTION_OPENING,
    blockerInsideBalance: CONTENTION_OPENING - CONTENTION_BLOCKER_DEBIT,
  }
}

async function snapshotsFor(adapter, source) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const sessions = {}
  for (const sid of CONTENTION_APPS) {
    sessions[sid] = {
      app: await rpc(vmOf(source, sid), 'snapshot'),
      db: await rpc(vmOf(source, 'db'), 'snapshot', sid),
    }
  }
  return { sessions }
}

export async function captureDeliveryBaseline({
  adapter, source, timeoutMs = 15000, sleep = ms => realSleep(ms), now = () => Date.now(),
}) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const deadline = now() + timeoutMs
  let delivery = null
  while (now() < deadline) {
    delivery = await rpc(vmOf(source, 'app-b'), 'delivery')
    if (isPlainObject(delivery) && isPlainObject(delivery.marker)) break
    if (delivery?.queryState && delivery.queryState !== 'running') {
      throw new Error(`waiter query ended before delivery marker: ${delivery.queryState}`)
    }
    delivery = null
    await sleep(50)
  }
  if (delivery === null) throw new Error('delivery marker not observed')
  const marker = { ...delivery.marker, sessionId: 'app-b' }
  while (now() < deadline) {
    const dbSnap = await rpc(vmOf(source, 'db'), 'snapshot', 'app-b')
    if (dbSnap.received === marker.appTxOffset) break
    if (dbSnap.received > marker.appTxOffset) {
      throw new Error('database received traffic beyond the delivery marker')
    }
    await sleep(50)
  }
  const current = await snapshotsFor(adapter, source)
  const baseline = { marker, sessions: current.sessions }
  const check = verifyDeliveryBaseline(baseline, null, 'app-b')
  if (!check.ok) throw new Error(`delivery baseline rejected: ${check.errors.join('; ')}`)
  return baseline
}

export async function readContentionProof({
  adapter, source, baseline = null, requireDelivery = true,
}) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const blockerStatus = await rpc(vmOf(source, 'app-a'), 'status')
  const waiterStatus = await rpc(vmOf(source, 'app-b'), 'status')
  const observerBalance = await rpc(vmOf(source, 'db'), 'balance')
  const dbState = await rpc(
    vmOf(source, 'db'), 'contention_state',
    blockerStatus.backendPid, waiterStatus.backendPid,
    blockerStatus.xid, waiterStatus.xid,
    waiterStatus.registeredQueryHash, CONTENTION_RELATION,
  )
  const current = await snapshotsFor(adapter, source)
  let delivery = null
  if (baseline !== null) {
    const check = verifyDeliveryBaseline(baseline, current, 'app-b')
    delivery = {
      marker: baseline.marker,
      baseline: baseline.sessions,
      current: current.sessions,
      unchanged: check.ok,
    }
  }
  const proof = {
    version: 1,
    blocker: {
      sessionId: 'app-a',
      appPid: blockerStatus.appPid,
      nonce: blockerStatus.nonce,
      backendPid: blockerStatus.backendPid,
      xid: blockerStatus.xid,
      tempUuid: blockerStatus.tempUuid,
      queryState: blockerStatus.queryState,
      insideBalance: blockerStatus.queryResult,
      registeredQueryHash: blockerStatus.registeredQueryHash ?? null,
    },
    waiter: {
      sessionId: 'app-b',
      appPid: waiterStatus.appPid,
      nonce: waiterStatus.nonce,
      backendPid: waiterStatus.backendPid,
      xid: waiterStatus.xid,
      tempUuid: waiterStatus.tempUuid,
      queryState: waiterStatus.queryState,
      registeredQueryHash: waiterStatus.registeredQueryHash,
      registeredQueryAmount: waiterStatus.registeredQueryAmount,
      admissionClosed: waiterStatus.admissionClosed,
    },
    observerBalance,
    delivery,
    graph: dbState.graph,
    identities: dbState.identities,
    extraWriters: dbState.extraWriters,
    expectedEdge: dbState.expectedEdge,
    errors: Array.isArray(dbState.errors) ? dbState.errors : [],
  }
  const expected = expectedProofFields(blockerStatus, waiterStatus)
  const verification = verifyContentionProof(proof, expected, { requireDelivery })
  if (isPlainObject(delivery)) delivery.unchanged = delivery.unchanged && verification.ok
  return { proof, verification, expected, blockerStatus, waiterStatus, current }
}

export async function waitForContentionProof({
  adapter, source, baseline = null, requireDelivery = true,
  timeoutMs = 15000, sleep = ms => realSleep(ms), now = () => Date.now(),
}) {
  const deadline = now() + timeoutMs
  let last = null
  while (now() < deadline) {
    const result = await readContentionProof({ adapter, source, baseline, requireDelivery })
    last = result
    if (result.verification.ok) return result
    await sleep(100)
  }
  const errors = last === null ? ['no proof collected'] : last.verification.errors
  throw new Error(`contention proof rejected: ${errors.join('; ')}`)
}

export async function setupContentionSource({
  adapter, source, timeoutMs = 15000, sleep = ms => realSleep(ms), now = () => Date.now(),
}) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const aDebit = await rpc(vmOf(source, 'app-a'), 'debit_sync', String(CONTENTION_BLOCKER_DEBIT))
  if (!isPlainObject(aDebit) || aDebit.balance !== CONTENTION_OPENING - CONTENTION_BLOCKER_DEBIT) {
    throw new Error(`blocker debit returned ${JSON.stringify(aDebit)}`)
  }
  await rpc(vmOf(source, 'app-b'), 'debit_async', String(CONTENTION_WAITER_DEBIT))
  const baseline = await captureDeliveryBaseline({ adapter, source, timeoutMs, sleep, now })
  const { proof } = await waitForContentionProof({
    adapter, source, baseline, requireDelivery: true, timeoutMs, sleep, now,
  })
  return { baseline, proof: sanitizeContentionProof(proof) }
}

function sameAck(ack, { role, epoch, generation }) {
  return isPlainObject(ack) && ack.role === role && ack.phase === 'armed' &&
    ack.epoch === epoch && ack.generation === generation
}

function endpointStatesFrom(appStatuses, dbStatuses) {
  const states = []
  for (const sid of CONTENTION_APPS) {
    const app = appStatuses[sid]?.relay
    if (!isPlainObject(app)) throw new Error(`missing app ${sid} relay status`)
    states.push({ role: 'app', sessionId: sid, phase: app.phase, epoch: app.epoch })
    const db = dbStatuses[sid]
    if (!isPlainObject(db)) throw new Error(`missing db ${sid} relay status`)
    states.push({ role: 'db', sessionId: sid, phase: db.phase, epoch: db.epoch })
  }
  return states
}

async function readEndpointStates(adapter, source) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const appStatuses = {}
  for (const sid of CONTENTION_APPS) {
    appStatuses[sid] = await rpc(vmOf(source, sid), 'status')
  }
  const dbStatuses = {}
  for (const sid of CONTENTION_APPS) {
    dbStatuses[sid] = await rpc(vmOf(source, 'db'), 'status', sid)
  }
  return endpointStatesFrom(appStatuses, dbStatuses)
}

export async function captureContentionCheckpoint({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  source,
  baseline,
  name,
  failAt = null,
  onTiming = null,
  nowMs = () => performance.now(),
  sleep = ms => realSleep(ms),
  now = () => Date.now(),
  timeoutMs = 15000,
}) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  requireContentionSource(source)
  if (!isPlainObject(baseline) || !isPlainObject(baseline.marker) ||
    !isPlainObject(baseline.sessions)) {
    throw new Error('contention baseline is required')
  }
  requireString(name, 'name')
  if (failAt !== null && failAt !== undefined && !CONTENTION_INJECTION_POINTS.includes(failAt)) {
    throw new Error(`unknown failAt injection point: ${JSON.stringify(failAt)}`)
  }
  if (onTiming !== null && onTiming !== undefined && typeof onTiming !== 'function') {
    throw new Error('onTiming must be a function')
  }
  if (typeof nowMs !== 'function') throw new Error('nowMs must be a function')
  const inject = point => {
    if (failAt === point) throw new Error(`injected failure: ${point}`)
  }
  const rpc = (...args) => adapter.contentionRpc(...args)

  const accepted = store.submitCommand({ requestId, runId, expectedRevision, type: 'capture', name })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')

  const run = store.getRun(runId)
  const topology = contentionTopology(source)
  let preProof
  let epoch
  try {
    const pre = await waitForContentionProof({
      adapter, source, baseline, requireDelivery: true, timeoutMs, sleep, now,
    })
    preProof = sanitizeContentionProof(pre.proof)
    const begun = store.beginCapture({
      runId, requestId, proof: preProof, topology,
    })
    epoch = begun.epoch
  } catch (error) {
    try {
      store.setOperationState(requestId, 'failed', { error: messageOf(error) })
    } catch {}
    throw error
  }

  const createdPoints = []
  let receiptsSoFar = null
  const t0 = nowMs()

  try {
    // All six endpoints must be open and match per-session generations.
    const generations = {}
    for (const sid of CONTENTION_APPS) {
      const appStatus = await rpc(vmOf(source, sid), 'status')
      const dbStatus = await rpc(vmOf(source, 'db'), 'status', sid)
      const appRelay = appStatus?.relay
      if (!isPlainObject(appRelay) || appRelay.role !== 'app' || appRelay.phase !== 'open') {
        throw new Error(`app ${sid} relay is not open: ${JSON.stringify(appRelay)}`)
      }
      if (!isPlainObject(dbStatus) || dbStatus.role !== 'db' || dbStatus.phase !== 'open') {
        throw new Error(`db session ${sid} relay is not open: ${JSON.stringify(dbStatus)}`)
      }
      if (!Number.isSafeInteger(appRelay.generation) || appRelay.generation < 1) {
        throw new Error(`app ${sid} generation is invalid`)
      }
      if (appRelay.generation !== dbStatus.generation) {
        throw new Error(
          `session ${sid} generations differ: app ${appRelay.generation}, db ${dbStatus.generation}`,
        )
      }
      generations[sid] = appRelay.generation
    }

    inject('before-arm')
    for (const sid of CONTENTION_APPS) {
      const gen = generations[sid]
      const appAck = await rpc(vmOf(source, sid), 'arm', String(epoch), String(gen))
      if (!sameAck(appAck, { role: 'app', epoch, generation: gen })) {
        throw new Error(`app ${sid} arm acknowledgement was invalid: ${JSON.stringify(appAck)}`)
      }
      store.appendEvent(
        runId, 'participant.armed',
        { role: 'app', sessionId: sid, epoch, generation: gen },
        { operationId: requestId },
      )
      inject(`after-arm-${sid}`)
      const dbAck = await rpc(vmOf(source, 'db'), 'arm_session', sid, String(epoch), String(gen))
      if (!sameAck(dbAck, { role: 'db', epoch, generation: gen })) {
        throw new Error(`db ${sid} arm acknowledgement was invalid: ${JSON.stringify(dbAck)}`)
      }
      store.appendEvent(
        runId, 'participant.armed',
        { role: 'db', sessionId: sid, epoch, generation: gen },
        { operationId: requestId },
      )
      inject(`after-arm-db-${sid}`)
    }

    // Recheck the exact blocked graph and unchanged counters before sealing.
    const armed = await waitForContentionProof({
      adapter, source, baseline, requireDelivery: true, timeoutMs, sleep, now,
    })
    if (!compareContentionStates(preProof, armed.proof).match) {
      throw new Error('contention state drifted before seal')
    }

    inject('before-seal')
    const [appARec, appBRec, dbARec, dbBRec] = await Promise.all([
      rpc(vmOf(source, 'app-a'), 'seal', String(epoch)),
      rpc(vmOf(source, 'app-b'), 'seal', String(epoch)),
      rpc(vmOf(source, 'db'), 'seal_session', 'app-a', String(epoch)),
      rpc(vmOf(source, 'db'), 'seal_session', 'app-b', String(epoch)),
    ])
    const appReceipts = { 'app-a': appARec, 'app-b': appBRec }
    const dbReceipts = { 'app-a': dbARec, 'app-b': dbBRec }
    inject('after-seal-app-a')
    inject('after-seal-db-app-a')
    inject('after-seal-app-b')
    inject('after-seal-db-app-b')
    let verified
    try {
      verified = verifyMultiSessionReceipts(epoch, CONTENTION_APPS, appReceipts, dbReceipts)
      for (const sid of CONTENTION_APPS) {
        const receipt = verified[sid]
        const delivered = baseline.sessions[sid].app
        if (receipt.generation !== generations[sid] || receipt.appToDb !== delivered.sent ||
            receipt.dbToApp !== delivered.received) {
          throw new Error(`${sid} seal differs from the registered delivery boundary`)
        }
      }
    } catch (error) {
      throw new Error(`contention receipts rejected: ${messageOf(error)}`)
    }
    receiptsSoFar = {
      epoch,
      generations,
      app: appReceipts,
      db: dbReceipts,
      verified,
    }
    for (const sid of CONTENTION_APPS) {
      store.appendEvent(
        runId, 'participant.sealed',
        {
          role: 'app', sessionId: sid, epoch, generation: generations[sid],
          tx: appReceipts[sid].sent, rx: appReceipts[sid].received,
        },
        { operationId: requestId },
      )
      store.appendEvent(
        runId, 'participant.sealed',
        {
          role: 'db', sessionId: sid, epoch, generation: generations[sid],
          tx: dbReceipts[sid].sent, rx: dbReceipts[sid].received,
        },
        { operationId: requestId },
      )
    }
    store.saveCheckpoint({
      runId, epoch, status: 'pending', sourceProof: preProof, receipts: receiptsSoFar, topology,
    })
    inject('after-receipts')

    // Recheck the blocked graph and unchanged counters after drain, before points.
    const drained = await waitForContentionProof({
      adapter, source, baseline, requireDelivery: true, timeoutMs, sleep, now,
    })
    if (!compareContentionStates(preProof, drained.proof).match) {
      throw new Error('contention state drifted after seal')
    }

    const points = {}
    for (const id of CONTENTION_PARTICIPANTS) {
      inject(`before-point-${id}`)
      const point = await adapter.capture(vmOf(source, id), `${name}-${id}`)
      createdPoints.push({ role: id, id: point.id })
      store.addResource({
        operationId: requestId,
        logicalName: `${id}-point`,
        kind: 'point',
        providerId: point.id,
        dependencies: [vmOf(source, id)],
        ownerEvidence: { epoch, of: vmOf(source, id) },
      })
      store.appendEvent(
        runId, 'point.requested',
        { role: id, point: point.id, of: vmOf(source, id), epoch },
        { operationId: requestId },
      )
      inject(`after-point-${id}`)
      inject(`before-ready-${id}`)
      const ready = await adapter.waitReady(point, { of: vmOf(source, id) })
      points[id] = ready
      store.appendEvent(
        runId, 'point.ready',
        { role: id, point: ready.id, of: ready.of, boot: ready.disks.boot, epoch },
        { operationId: requestId },
      )
      inject(`after-ready-${id}`)
    }

    inject('before-resume')
    await adapter.linkContention(source)
    const resumed = await waitForContentionProof({
      adapter, source, baseline: null, requireDelivery: false, timeoutMs, sleep, now,
    })
    const drift = compareContentionStates(preProof, resumed.proof)
    if (!drift.match) throw new Error(`resumed contention state drifted: ${drift.mismatches.join('; ')}`)
    onTiming?.('pause', nowMs() - t0, { epoch })
    store.appendEvent(
      runId, 'source.resumed',
      { epoch, proof: sanitizeContentionProof(resumed.proof) },
      { operationId: requestId },
    )
    inject('after-resume')

    inject('before-publish')
    const mapping = {}
    for (const id of CONTENTION_PARTICIPANTS) {
      mapping[id] = {
        point: points[id].id,
        sourceVm: vmOf(source, id),
        disk: points[id].disks.boot,
        of: points[id].of,
      }
    }
    const checkpoint = store.publishCheckpoint({
      runId,
      epoch,
      sourceProof: preProof,
      receipts: receiptsSoFar,
      mapping,
      topology,
      requestId,
    })
    store.setOperationState(requestId, 'succeeded')
    return {
      duplicate: false,
      epoch,
      checkpoint,
      points,
      receipts: receiptsSoFar,
      proof: resumed.proof,
      operation: store.getOperation(requestId),
    }
  } catch (error) {
    const baseReason = messageOf(error)
    try {
      store.appendEvent(runId, 'capture.failed', { epoch, reason: baseReason }, { operationId: requestId })
    } catch {}
    const errorProviderIds = error instanceof CaptureError || Array.isArray(error?.providerIds)
      ? error.providerIds ?? []
      : []
    const providerIds = [...errorProviderIds, ...createdPoints.map(p => p.id)]

    let recoveryFailure = null
    try {
      const states = await readEndpointStates(adapter, source)
      const plan = planContentionRecovery(states, epoch)
      if (plan.action !== 'recover') {
        throw new Error(`barrier recovery blocked: ${(plan.errors ?? []).join('; ') || 'unsafe phases'}`)
      }
      for (const item of plan.disarm) {
        if (item.role === 'app') {
          await rpc(vmOf(source, item.sessionId), 'disarm', String(epoch))
        } else {
          await rpc(vmOf(source, 'db'), 'disarm_session', item.sessionId, String(epoch))
        }
      }
      for (const item of plan.seal) {
        if (item.role === 'app') {
          await rpc(vmOf(source, item.sessionId), 'seal', String(epoch))
        } else {
          await rpc(vmOf(source, 'db'), 'seal_session', item.sessionId, String(epoch))
        }
      }
      const sealed = CONTENTION_APPS.filter(sid =>
        states.some(s => s.sessionId === sid && s.phase === 'sealed'))
      if (sealed.length) await adapter.linkContention(source, sealed)
      const resumed = await waitForContentionProof({
        adapter, source, baseline: null, requireDelivery: false, timeoutMs, sleep, now,
      })
      const drift = compareContentionStates(preProof, resumed.proof)
      if (!drift.match) {
        throw new Error(`resumed contention state drifted: ${drift.mismatches.join('; ')}`)
      }
      store.appendEvent(
        runId, 'source.resumed',
        { epoch, proof: sanitizeContentionProof(resumed.proof) },
        { operationId: requestId },
      )
    } catch (recoveryError) {
      recoveryFailure = recoveryError
    }

    if (recoveryFailure === null) onTiming?.('pause', nowMs() - t0, { epoch })

    if (recoveryFailure !== null) {
      const reason = `${baseReason} (recovery blocked: ${messageOf(recoveryFailure)})`
      store.abortCapture({
        runId, epoch, status: 'blocked', reason, receipts: receiptsSoFar, resumed: false,
      })
      store.setOperationState(requestId, 'blocked', { error: reason })
      throw new CaptureError(`capture blocked: ${reason}`, {
        status: 'blocked', epoch, providerIds, removedPoints: [], resumed: false, cause: error,
      })
    }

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
      runId, epoch, status: 'aborted', reason, receipts: receiptsSoFar, resumed: true,
    })
    store.setOperationState(requestId, 'failed', { error: reason })
    throw new CaptureError(`capture aborted: ${reason}`, {
      status: 'aborted', epoch, providerIds, removedPoints, resumed: true, cause: error,
    })
  }
}
