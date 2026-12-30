// F88: Framed contention source setup, capture and recovery.
import { setTimeout as realSleep } from 'node:timers/promises'
import {
  FRAMED_PROOF_VERSION,
  FRAMED_TRANSPORT_VERSION,
  compareFramedCutStates,
  compareFramedOffsets,
  compareFramedReleased,
  sanitizeFramedProof,
  verifyFramedCutProof,
  verifyFramedReceipts,
  verifyFramedReleasedState,
} from '../domain/framed.mjs'
import { planContentionRecovery } from '../domain/contention.mjs'
import { CaptureError } from './capture.mjs'

export const FRAMED_PARTICIPANTS = ['db', 'app-a', 'app-b']
export const FRAMED_APPS = ['app-a', 'app-b']
export const FRAMED_OPENING = 1000
export const FRAMED_BLOCKER_DEBIT = 100
export const FRAMED_WAITER_DEBIT = 300
export const FRAMED_RELATION = 'account'

export const FRAMED_INJECTION_POINTS = [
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
  'before-release',
  'after-release',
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

function requireFramedSource(source) {
  requireObject(source, 'source')
  requireObject(source.resources, 'source.resources')
  requireString(source.resources.network, 'source.resources.network')
  requireObject(source.resources.vms, 'source.resources.vms')
  requireObject(source.resources.disks, 'source.resources.disks')
  for (const id of FRAMED_PARTICIPANTS) {
    requireString(source.resources.vms[id], `source.resources.vms.${id}`)
    requireString(source.resources.disks[id], `source.resources.disks.${id}`)
  }
  requireString(source.ip, 'source.ip')
  return source
}

export function framedTopology(source) {
  const vms = {}
  const disks = {}
  for (const id of FRAMED_PARTICIPANTS) {
    vms[id] = source.resources.vms[id]
    disks[id] = source.resources.disks[id]
  }
  return {
    transport: 'framed',
    transportVersion: FRAMED_TRANSPORT_VERSION,
    proofVersion: FRAMED_PROOF_VERSION,
    network: source.resources.network,
    vms,
    disks,
    ip: source.ip,
    sessions: FRAMED_APPS.map(id => ({ id, appId: id, dbId: 'db' })),
  }
}

function vmOf(source, id) {
  return source.resources.vms[id]
}

function buildReceipts({ epoch, appA, appB, dbA, dbB }) {
  const generations = {
    'app-a': appA.linkGeneration ?? appA.generation,
    'app-b': appB.linkGeneration ?? appB.generation,
  }
  return {
    transport: 'framed',
    transportVersion: FRAMED_TRANSPORT_VERSION,
    epoch,
    generations,
    endpoints: {
      'app-a': { app: appA, db: dbA },
      'app-b': { app: appB, db: dbB },
    },
  }
}

function heldFrameFromReceipts(receipts) {
  const staged = receipts?.endpoints?.['app-a']?.app?.staged
  if (!isPlainObject(staged)) return null
  return {
    sessionId: 'app-a',
    seq: staged.seq,
    length: staged.length,
    digest: staged.digest,
    messageType: 'Z',
    txState: 'T',
  }
}

async function readFramedRaw(adapter, source) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const dbVm = vmOf(source, 'db')
  const aStatus = await rpc(vmOf(source, 'app-a'), 'status')
  const bStatus = await rpc(vmOf(source, 'app-b'), 'status')
  const delivery = await rpc(vmOf(source, 'app-b'), 'delivery')
  const appA = await rpc(vmOf(source, 'app-a'), 'framed_receipts')
  const appB = await rpc(vmOf(source, 'app-b'), 'framed_receipts')
  const dbReceipts = await rpc(dbVm, 'framed_receipts')
  const observerBalance = await rpc(dbVm, 'balance')
  const dbState = await rpc(
    dbVm, 'contention_state',
    aStatus.backendPid, bStatus.backendPid,
    aStatus.xid, bStatus.xid,
    bStatus.registeredQueryHash, FRAMED_RELATION,
  )
  const receipts = buildReceipts({
    epoch: appA.epoch,
    appA, appB, dbA: dbReceipts['app-a'], dbB: dbReceipts['app-b'],
  })
  return { aStatus, bStatus, delivery, appA, appB, dbReceipts, observerBalance, dbState, receipts }
}

function makeProof(raw, { epoch = null, phases } = {}) {
  const { aStatus, bStatus, delivery, observerBalance, dbState, receipts } = raw
  const receiptEpoch = epoch === null ? receipts.epoch : epoch
  const proofReceipts = { ...receipts, epoch: receiptEpoch }
  const marker = delivery?.marker ?? null
  return {
    version: FRAMED_PROOF_VERSION,
    transport: 'framed',
    transportVersion: FRAMED_TRANSPORT_VERSION,
    epoch: receiptEpoch,
    blocker: {
      sessionId: 'app-a',
      appPid: aStatus.appPid,
      nonce: aStatus.nonce,
      backendPid: aStatus.backendPid,
      xid: aStatus.xid,
      tempUuid: aStatus.tempUuid,
      debitBalance: aStatus.debitBalance,
      readState: aStatus.queryState,
      registeredReadHash: aStatus.registeredReadHash,
    },
    waiter: {
      sessionId: 'app-b',
      appPid: bStatus.appPid,
      nonce: bStatus.nonce,
      backendPid: bStatus.backendPid,
      xid: bStatus.xid,
      tempUuid: bStatus.tempUuid,
      queryState: bStatus.queryState,
      registeredQueryHash: bStatus.registeredQueryHash,
      registeredQueryAmount: bStatus.registeredQueryAmount,
      admissionClosed: bStatus.admissionClosed,
    },
    observerBalance,
    graph: dbState.graph,
    identities: dbState.identities,
    extraWriters: dbState.extraWriters,
    expectedEdge: dbState.expectedEdge,
    heldFrame: heldFrameFromReceipts(proofReceipts),
    receipts: proofReceipts,
    delivery: isPlainObject(marker) ? {
      sessionId: 'app-b',
      messageType: marker.messageType,
      frameSeq: marker.frameSeq ?? marker.sentOffset ?? null,
    } : null,
    errors: Array.isArray(dbState.errors) ? dbState.errors : [],
  }
}

export async function collectFramedProof({
  adapter, source, epoch = null, phases = ['open'],
}) {
  const raw = await readFramedRaw(adapter, source)
  const proof = makeProof(raw, { epoch, phases })
  const verification = verifyFramedCutProof(proof, {
    epoch: proof.receipts.epoch,
    generations: proof.receipts.generations,
    phases,
  })
  return { proof, verification, raw }
}

export async function collectFramedReleasedState({ adapter, source }) {
  const raw = await readFramedRaw(adapter, source)
  const proof = makeProof(raw, {})
  // Released state uses the current open receipts and completed read.
  const state = {
    proof: { ...proof, heldFrame: null },
    readResult: raw.aStatus.queryResult,
    observerBalance: raw.observerBalance,
    receipts: proof.receipts,
  }
  const verification = verifyFramedReleasedState(state, {})
  return { state, verification, raw }
}

export async function waitForFramedProof({
  adapter, source, epoch = null, phases = ['open'],
  timeoutMs = 15000, sleep = ms => realSleep(ms), now = () => Date.now(),
}) {
  const deadline = now() + timeoutMs
  let last = null
  while (now() < deadline) {
    const result = await collectFramedProof({ adapter, source, epoch, phases })
    last = result
    if (result.verification.ok) return result
    await sleep(100)
  }
  const errors = last === null ? ['no framed proof collected'] : last.verification.errors
  throw new Error(`framed proof rejected: ${errors.join('; ')}`)
}

export async function setupFramedContentionSource({
  adapter, source, timeoutMs = 15000, sleep = ms => realSleep(ms), now = () => Date.now(),
}) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const aDebit = await rpc(vmOf(source, 'app-a'), 'debit_sync', String(FRAMED_BLOCKER_DEBIT))
  if (!isPlainObject(aDebit) || aDebit.balance !== FRAMED_OPENING - FRAMED_BLOCKER_DEBIT) {
    throw new Error(`blocker debit returned ${JSON.stringify(aDebit)}`)
  }
  const bBefore = await rpc(vmOf(source, 'app-b'), 'status')
  if (!isPlainObject(bBefore) || !bBefore.backendPid || !bBefore.xid) {
    throw new Error('waiter identity was not established before the registered read')
  }
  await rpc(vmOf(source, 'app-a'), 'arm_hold')
  await rpc(vmOf(source, 'app-a'), 'read_async')
  const staged = await rpc(vmOf(source, 'app-a'), 'wait_held', '5.0')
  if (!isPlainObject(staged)) {
    throw new Error('frame already delivered before hold or hold unsupported')
  }
  await rpc(vmOf(source, 'app-b'), 'debit_async', String(FRAMED_WAITER_DEBIT))
  const deadline = now() + timeoutMs
  let last = null
  while (now() < deadline) {
    const delivery = await rpc(vmOf(source, 'app-b'), 'delivery')
    if (isPlainObject(delivery) && isPlainObject(delivery.marker)) {
      last = await collectFramedProof({ adapter, source, epoch: 0, phases: ['open'] })
      if (last.verification.ok) {
        return {
          proof: sanitizeFramedProof(last.proof),
          receipts: last.proof.receipts,
          delivery: last.proof.delivery,
          heldFrame: last.proof.heldFrame,
        }
      }
    }
    await sleep(100)
  }
  const errors = last === null ? ['waiter delivery marker or proof not observed'] : last.verification.errors
  throw new Error(`framed source setup rejected: ${errors.join('; ')}`)
}

function sameAck(ack, { role, epoch, generation }) {
  return isPlainObject(ack) && ack.role === role && ack.phase === 'armed' &&
    ack.epoch === epoch && ack.generation === generation
}

async function endpointStates(adapter, source) {
  const rpc = (...args) => adapter.contentionRpc(...args)
  const states = []
  for (const sid of FRAMED_APPS) {
    const app = await rpc(vmOf(source, sid), 'status')
    states.push({
      role: 'app', sessionId: sid,
      phase: app?.relay?.phase, epoch: app?.relay?.epoch ?? 0,
    })
    const db = await rpc(vmOf(source, 'db'), 'status', sid)
    states.push({
      role: 'db', sessionId: sid,
      phase: db?.phase, epoch: db?.epoch ?? 0,
    })
  }
  return states
}

export async function captureFramedCheckpoint({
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
  requireFramedSource(source)
  requireString(name, 'name')
  if (failAt !== null && failAt !== undefined && !FRAMED_INJECTION_POINTS.includes(failAt)) {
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
  if (run.transport !== 'framed') {
    store.setOperationState(requestId, 'failed', { error: `run ${runId} is not framed` })
    throw new Error(`run ${runId} is not framed`)
  }
  let baselineProof = source.framedProof ?? null
  if (!isPlainObject(baselineProof)) {
    for (const event of store.events(runId)) {
      if (event.type === 'source.ready' && isPlainObject(event.data?.proof)) {
        baselineProof = event.data.proof
      }
    }
  }
  if (!isPlainObject(baselineProof)) {
    store.setOperationState(requestId, 'failed', { error: 'framed baseline proof is missing' })
    throw new Error('framed baseline proof is missing')
  }
  const topology = framedTopology(source)
  let epoch
  try {
    const begun = store.beginCapture({ runId, requestId, proof: baselineProof, topology })
    epoch = begun.epoch
  } catch (error) {
    try { store.setOperationState(requestId, 'failed', { error: messageOf(error) }) } catch {}
    throw error
  }

  const createdPoints = []
  let receiptsSoFar = null
  let cutProof = null
  let releasedAttempted = false
  const t0 = nowMs()

  try {
    // Pre-arm: exact witness, graph and unchanged counters.
    const pre = await waitForFramedProof({
      adapter, source, epoch: 0, phases: ['open'], timeoutMs, sleep, now,
    })
    const preCompare = compareFramedCutStates(baselineProof, pre.proof)
    const preOffsets = compareFramedOffsets(baselineProof.receipts, pre.proof.receipts)
    if (!preCompare.match || !preOffsets.match) {
      throw new Error(
        `pre-arm framed state changed: ${[...preCompare.mismatches, ...preOffsets.mismatches].join('; ')}`,
      )
    }
    const generations = { ...pre.proof.receipts.generations }

    inject('before-arm')
    for (const sid of FRAMED_APPS) {
      const gen = generations[sid]
      const appAck = await rpc(vmOf(source, sid), 'arm', String(epoch), String(gen))
      if (!sameAck(appAck, { role: 'app', epoch, generation: gen })) {
        throw new Error(`app ${sid} arm acknowledgement was invalid: ${JSON.stringify(appAck)}`)
      }
      store.appendEvent(runId, 'participant.armed', {
        role: 'app', sessionId: sid, epoch, generation: gen, transport: 'framed',
      }, { operationId: requestId })
      inject(`after-arm-${sid}`)
      const dbAck = await rpc(vmOf(source, 'db'), 'arm_session', sid, String(epoch), String(gen))
      if (!sameAck(dbAck, { role: 'db', epoch, generation: gen })) {
        throw new Error(`db ${sid} arm acknowledgement was invalid: ${JSON.stringify(dbAck)}`)
      }
      store.appendEvent(runId, 'participant.armed', {
        role: 'db', sessionId: sid, epoch, generation: gen, transport: 'framed',
      }, { operationId: requestId })
      inject(`after-arm-db-${sid}`)
    }

    const armed = await waitForFramedProof({
      adapter, source, epoch, phases: ['armed'], timeoutMs, sleep, now,
    })
    const armedCompare = compareFramedCutStates(baselineProof, armed.proof)
    const armedOffsets = compareFramedOffsets(pre.proof.receipts, armed.proof.receipts)
    if (!armedCompare.match || !armedOffsets.match) {
      throw new Error('framed state drifted while armed')
    }

    inject('before-seal')
    const [appARec, appBRec, dbARec, dbBRec] = await Promise.all([
      rpc(vmOf(source, 'app-a'), 'seal', String(epoch)),
      rpc(vmOf(source, 'app-b'), 'seal', String(epoch)),
      rpc(vmOf(source, 'db'), 'seal_session', 'app-a', String(epoch)),
      rpc(vmOf(source, 'db'), 'seal_session', 'app-b', String(epoch)),
    ])
    inject('after-seal-app-a')
    inject('after-seal-db-app-a')
    inject('after-seal-app-b')
    inject('after-seal-db-app-b')
    const sealedReceipts = buildReceipts({
      epoch, appA: appARec, appB: appBRec, dbA: dbARec, dbB: dbBRec,
    })
    const receiptCheck = verifyFramedReceipts(sealedReceipts, {
      epoch, generations, phases: ['sealed'],
    })
    if (!receiptCheck.ok) {
      throw new Error(`framed receipts rejected: ${receiptCheck.errors.join('; ')}`)
    }
    receiptsSoFar = sealedReceipts
    cutProof = {
      ...pre.proof,
      epoch,
      receipts: sealedReceipts,
      heldFrame: heldFrameFromReceipts(sealedReceipts),
    }
    const cutCheck = verifyFramedCutProof(cutProof, {
      epoch, generations, phases: ['sealed'],
    })
    if (!cutCheck.ok) throw new Error(`framed cut proof rejected: ${cutCheck.errors.join('; ')}`)
    for (const sid of FRAMED_APPS) {
      const a = sealedReceipts.endpoints[sid].app
      const d = sealedReceipts.endpoints[sid].db
      store.appendEvent(runId, 'participant.sealed', {
        role: 'app', sessionId: sid, epoch, generation: generations[sid],
        transport: 'framed', sentOffset: a.sentOffset, receivedOffset: a.receivedOffset,
        ackedOffset: a.ackedOffset, staged: a.staged,
      }, { operationId: requestId })
      store.appendEvent(runId, 'participant.sealed', {
        role: 'db', sessionId: sid, epoch, generation: generations[sid],
        transport: 'framed', sentOffset: d.sentOffset, receivedOffset: d.receivedOffset,
        ackedOffset: d.ackedOffset, undelivered: d.undelivered,
      }, { operationId: requestId })
    }
    store.saveCheckpoint({
      runId, epoch, status: 'pending', sourceProof: sanitizeFramedProof(cutProof),
      receipts: sealedReceipts, topology,
    })
    inject('after-receipts')

    const sealed = await waitForFramedProof({
      adapter, source, epoch, phases: ['sealed'], timeoutMs, sleep, now,
    })
    const sealedCompare = compareFramedCutStates(cutProof, sealed.proof)
    if (!sealedCompare.match) {
      throw new Error(`framed state drifted after seal: ${sealedCompare.mismatches.join('; ')}`)
    }

    const points = {}
    for (const id of FRAMED_PARTICIPANTS) {
      inject(`before-point-${id}`)
      const point = await adapter.capture(vmOf(source, id), `${name}-${id}`)
      createdPoints.push({ role: id, id: point.id })
      store.addResource({
        operationId: requestId, logicalName: `${id}-point`, kind: 'point',
        providerId: point.id, dependencies: [vmOf(source, id)],
        ownerEvidence: { epoch, of: vmOf(source, id), transport: 'framed' },
      })
      store.appendEvent(runId, 'point.requested', {
        role: id, point: point.id, of: vmOf(source, id), epoch, transport: 'framed',
      }, { operationId: requestId })
      inject(`after-point-${id}`)
      inject(`before-ready-${id}`)
      const ready = await adapter.waitReady(point, { of: vmOf(source, id) })
      points[id] = ready
      store.appendEvent(runId, 'point.ready', {
        role: id, point: ready.id, of: ready.of, boot: ready.disks.boot, epoch,
      }, { operationId: requestId })
      inject(`after-ready-${id}`)
    }

    inject('before-resume')
    await adapter.linkContention(source)
    const gateClosed = await waitForFramedProof({
      adapter, source, epoch: 0, phases: ['open'], timeoutMs, sleep, now,
    })
    const closedCompare = compareFramedCutStates(cutProof, gateClosed.proof)
    if (!closedCompare.match) {
      throw new Error(`resumed gate-closed state drifted: ${closedCompare.mismatches.join('; ')}`)
    }
    if (gateClosed.proof.receipts.generations['app-a'] === generations['app-a']) {
      throw new Error('resume did not advance the link generation')
    }
    store.appendEvent(runId, 'source.gate-closed', {
      epoch, proof: sanitizeFramedProof(gateClosed.proof),
    }, { operationId: requestId })
    inject('after-resume')

    inject('before-release')
    releasedAttempted = true
    const released = await rpc(vmOf(source, 'app-a'), 'release_held')
    if (!isPlainObject(released) || released.bytes !== cutProof.heldFrame.length ||
      released.seq !== cutProof.heldFrame.seq) {
      throw new Error(`released frame does not match held witness: ${JSON.stringify(released)}`)
    }
    let duplicateRejected = false
    try {
      await rpc(vmOf(source, 'app-a'), 'release_held')
    } catch {
      duplicateRejected = true
    }
    if (!duplicateRejected) throw new Error('duplicate release was not rejected')
    const readDone = await rpc(vmOf(source, 'app-a'), 'wait_query', '5.0')
    if (!isPlainObject(readDone)) throw new Error('registered read completion missing')
    const releasedResult = await collectFramedReleasedState({ adapter, source })
    if (!releasedResult.verification.ok) {
      throw new Error(`released state rejected: ${releasedResult.verification.errors.join('; ')}`)
    }
    if (readDone.state !== 'done' || readDone.result !== 900 ||
      releasedResult.state.readResult !== 900) {
      throw new Error('registered read did not complete with 900 exactly once')
    }
    const releasedCompare = compareFramedReleased(cutProof, releasedResult.state)
    if (!releasedCompare.match) {
      throw new Error(`released state drifted: ${releasedCompare.mismatches.join('; ')}`)
    }
    onTiming?.('pause', nowMs() - t0, { epoch })
    store.appendEvent(runId, 'source.resumed', {
      epoch,
      released: true,
      readResult: 900,
      proof: sanitizeFramedProof(releasedResult.state.proof),
      receipts: releasedResult.state.receipts,
    }, { operationId: requestId })
    inject('after-release')

    inject('before-publish')
    const mapping = {}
    for (const id of FRAMED_PARTICIPANTS) {
      mapping[id] = {
        point: points[id].id,
        sourceVm: vmOf(source, id),
        disk: points[id].disks.boot,
        of: points[id].of,
      }
    }
    const checkpoint = store.publishCheckpoint({
      runId, epoch, sourceProof: sanitizeFramedProof(cutProof),
      receipts: sealedReceipts, mapping, topology, requestId,
    })
    store.setOperationState(requestId, 'succeeded')
    return {
      duplicate: false,
      epoch,
      checkpoint,
      points,
      receipts: sealedReceipts,
      proof: releasedResult.state.proof,
      released: releasedResult.state,
      operation: store.getOperation(requestId),
    }
  } catch (error) {
    const baseReason = messageOf(error)
    try {
      store.appendEvent(runId, 'capture.failed', { epoch, reason: baseReason }, { operationId: requestId })
    } catch {}
    const providerIds = [
      ...(Array.isArray(error?.providerIds) ? error.providerIds : []),
      ...createdPoints.map(p => p.id),
    ]
    let recoveryFailure = null
    try {
      const states = await endpointStates(adapter, source)
      const plan = planContentionRecovery(states, epoch)
      if (plan.action !== 'recover') {
        throw new Error(`barrier recovery blocked: ${(plan.errors ?? []).join('; ') || 'unsafe phases'}`)
      }
      for (const item of plan.disarm) {
        if (item.role === 'app') await rpc(vmOf(source, item.sessionId), 'disarm', String(epoch))
        else await rpc(vmOf(source, 'db'), 'disarm_session', item.sessionId, String(epoch))
      }
      for (const item of plan.seal) {
        if (item.role === 'app') await rpc(vmOf(source, item.sessionId), 'seal', String(epoch))
        else await rpc(vmOf(source, 'db'), 'seal_session', item.sessionId, String(epoch))
      }
      const sealedNow = states.some(s => s.phase === 'sealed') || plan.seal.length > 0
      if (sealedNow) await adapter.linkContention(source)
      const aStatus = await rpc(vmOf(source, 'app-a'), 'status')
      if (aStatus.queryState === 'done' && aStatus.queryResult === 900) {
        const releasedNow = await collectFramedReleasedState({ adapter, source })
        if (!releasedNow.verification.ok) {
          throw new Error(`released recovery rejected: ${releasedNow.verification.errors.join('; ')}`)
        }
        const compare = compareFramedReleased(cutProof ?? baselineProof, releasedNow.state)
        if (!compare.match) {
          throw new Error(`released recovery drifted: ${compare.mismatches.join('; ')}`)
        }
        store.appendEvent(runId, 'source.resumed', {
          epoch, recovered: true, released: true, readResult: 900,
          proof: sanitizeFramedProof(releasedNow.state.proof),
        }, { operationId: requestId })
      } else {
        const closed = await waitForFramedProof({
          adapter, source, epoch: 0, phases: ['open'], timeoutMs, sleep, now,
        })
        const compare = compareFramedCutStates(cutProof ?? baselineProof, closed.proof)
        if (!compare.match) {
          throw new Error(`gate-closed recovery drifted: ${compare.mismatches.join('; ')}`)
        }
        store.appendEvent(runId, 'source.resumed', {
          epoch, recovered: true, released: false,
          proof: sanitizeFramedProof(closed.proof),
        }, { operationId: requestId })
      }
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
