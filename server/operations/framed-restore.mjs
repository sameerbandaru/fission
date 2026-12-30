// F89: Restore framed contention children, verify staged state, release once.
import {
  compareFramedCutStates,
  compareFramedReleased,
  sanitizeFramedProof,
  verifyFramedCutProof,
  verifyFramedReleasedState,
} from '../domain/framed.mjs'
import { RestoreError, parseCheckpointId } from './restore.mjs'
import {
  FRAMED_APPS,
  FRAMED_PARTICIPANTS,
  collectFramedProof,
  collectFramedReleasedState,
} from './framed-capture.mjs'

function messageOf(error) {
  return error instanceof Error ? error.message : String(error)
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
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

function validateFramedCheckpoint(checkpoint, checkpointId) {
  if (!isPlainObject(checkpoint.sourceProof)) {
    throw new Error(`checkpoint ${checkpointId} sourceProof is not an object`)
  }
  if (checkpoint.sourceProof.transport !== 'framed') {
    throw new Error(`checkpoint ${checkpointId} is not framed`)
  }
  if (!isPlainObject(checkpoint.mapping)) throw new Error(`checkpoint ${checkpointId} mapping missing`)
  if (!isPlainObject(checkpoint.topology)) throw new Error(`checkpoint ${checkpointId} topology missing`)
  if (checkpoint.topology.transport !== 'framed') {
    throw new Error(`checkpoint ${checkpointId} topology is not framed`)
  }
  const { mapping, topology } = checkpoint
  if (!isPlainObject(topology.vms) || !isPlainObject(topology.disks) ||
    !nonEmptyString(topology.network)) {
    throw new Error(`checkpoint ${checkpointId} topology is incomplete`)
  }
  for (const id of FRAMED_PARTICIPANTS) {
    if (!nonEmptyString(topology.vms[id])) throw new Error(`topology.vms.${id} missing`)
    if (!nonEmptyString(topology.disks[id])) throw new Error(`topology.disks.${id} missing`)
    const entry = mapping[id]
    if (!isPlainObject(entry)) throw new Error(`mapping.${id} missing`)
    for (const field of ['point', 'sourceVm', 'disk', 'of']) {
      if (!nonEmptyString(entry[field])) throw new Error(`mapping.${id}.${field} missing`)
    }
    if (entry.sourceVm !== topology.vms[id]) throw new Error(`mapping.${id}.sourceVm mismatch`)
    if (entry.of !== entry.sourceVm) throw new Error(`mapping.${id}.of mismatch`)
  }
  return { mapping, topology }
}

export async function restoreFramedBranches({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  checkpointId,
  count,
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
  requireString(checkpointId, 'checkpointId')
  const parsed = parseCheckpointId(checkpointId)
  if (parsed.runId !== runId) throw new Error(`checkpoint ${checkpointId} does not belong to run ${runId}`)
  if (!Number.isSafeInteger(count) || count < 1 || count > 3) {
    throw new Error('count must be an integer between 1 and 3')
  }
  if (onTiming !== null && onTiming !== undefined && typeof onTiming !== 'function') {
    throw new Error('onTiming must be a function')
  }
  if (typeof nowMs !== 'function') throw new Error('nowMs must be a function')

  const accepted = store.submitCommand({
    requestId, runId, expectedRevision, type: 'fork', checkpointId, count,
  })
  if (accepted.duplicate) return { duplicate: true, operation: accepted.operation, run: accepted.run }
  store.setOperationState(requestId, 'running')
  const tAccepted = nowMs()
  const failBeforeCreation = (message, { providerIds = [], cause } = {}) => {
    store.setOperationState(requestId, 'failed', { error: message })
    return new RestoreError(message, { providerIds, cause })
  }
  const run = store.getRun(runId)
  if (run.workload !== 'contention' || run.transport !== 'framed') {
    throw failBeforeCreation(`run ${runId} is not a framed contention workload`)
  }
  const { epoch } = parsed
  let checkpoint
  try {
    checkpoint = store.checkpoint(runId, epoch)
  } catch (error) {
    throw failBeforeCreation(`checkpoint ${checkpointId} is not available: ${messageOf(error)}`, { cause: error })
  }
  if (checkpoint.status !== 'ready') throw failBeforeCreation(`checkpoint ${checkpointId} is not ready`)
  let mapping
  let topology
  try {
    ({ mapping, topology } = validateFramedCheckpoint(checkpoint, checkpointId))
  } catch (error) {
    throw failBeforeCreation(messageOf(error), { cause: error })
  }
  const cutProof = checkpoint.sourceProof
  if (!isPlainObject(cutProof.heldFrame)) throw failBeforeCreation('checkpoint heldFrame missing')

  const points = {}
  for (const id of FRAMED_PARTICIPANTS) {
    const entry = mapping[id]
    try {
      const point = await adapter.getPoint(entry.point)
      if (!isPlainObject(point) || point.id !== entry.point || point.of !== entry.sourceVm ||
        point.ready !== true || point.failed || point.doubtful ||
        !isPlainObject(point.disks) || point.disks.boot !== entry.disk) {
        throw new Error('point health or mapping mismatch')
      }
      points[id] = point
    } catch (error) {
      const inherited = Array.isArray(error?.providerIds) ? error.providerIds : []
      throw failBeforeCreation(`point ${entry.point} for ${id} is not healthy: ${messageOf(error)}`, {
        providerIds: [entry.point, entry.of, entry.disk, ...inherited], cause: error,
      })
    }
  }

  const verified = []
  const quarantined = []
  const seen = { networks: new Set(), vms: new Set(), disks: new Set() }
  const sourceVms = new Set(Object.values(topology.vms))
  const sourceDisks = new Set(Object.values(topology.disks))
  const pointDisks = new Set(FRAMED_PARTICIPANTS.map(id => mapping[id].disk))

  for (let i = 1; i <= count; i++) {
    const branchId = `br-${requestId}-${i}`
    store.saveBranch({ branchId, runId, checkpointId, state: 'created' })
    store.appendEvent(runId, 'branch.created', { branchId, checkpointId, index: i, transport: 'framed' }, { operationId: requestId })
    const createdIds = []
    const created = { networks: new Set(), vms: new Set(), disks: new Set() }
    let childNetworkId = null
    const onResource = resource => {
      if (!isPlainObject(resource) || !nonEmptyString(resource.id)) throw new Error(`child ${i} resource malformed`)
      if (resource.kind === 'network') {
        childNetworkId = resource.id; createdIds.push(resource.id); created.networks.add(resource.id)
        store.addResource({ operationId: requestId, logicalName: `child-${i}-network`, kind: 'network', providerId: resource.id })
      } else if (resource.kind === 'disk') {
        if (!FRAMED_PARTICIPANTS.includes(resource.role)) throw new Error(`child ${i} disk role invalid`)
        createdIds.push(resource.id); created.disks.add(resource.id)
        store.addResource({
          operationId: requestId, logicalName: `child-${i}-${resource.role}-disk`, kind: 'disk',
          providerId: resource.id, dependencies: [mapping[resource.role].point],
        })
      } else if (resource.kind === 'vm') {
        if (!FRAMED_PARTICIPANTS.includes(resource.role)) throw new Error(`child ${i} VM role invalid`)
        createdIds.push(resource.id); created.vms.add(resource.id)
        store.addResource({
          operationId: requestId, logicalName: `child-${i}-${resource.role}-vm`, kind: 'vm',
          providerId: resource.id, dependencies: [mapping[resource.role].disk, childNetworkId],
        })
      }
    }
    const mergeCreated = () => {
      for (const id of created.networks) seen.networks.add(id)
      for (const id of created.vms) seen.vms.add(id)
      for (const id of created.disks) seen.disks.add(id)
    }
    const providerIdsFor = extra => [...new Set([...createdIds, ...extra].filter(id => typeof id === 'string' && id.length > 0))]
    let tChild = null
    const recordTimings = () => {
      if (onTiming === null || onTiming === undefined) return
      const now = nowMs()
      const start = tChild === null ? now : tChild
      onTiming('restored-query', now - start, { branchId })
      onTiming('branch', now - tAccepted, { branchId })
    }
    try {
      tChild = nowMs()
      const child = await adapter.createContentionGroup({
        label: `child-${i}`, name: `${runId}-child-${i}`, image: run.imageDigest,
        debit: run.debit, points, onResource, transport: 'framed',
      })
      const cr = child?.resources
      if (!isPlainObject(cr)) throw new Error(`child ${i} resources missing`)
      const network = cr.network
      if (!nonEmptyString(network) || network === topology.network || seen.networks.has(network)) {
        throw new Error(`child ${i} network is invalid or reused`)
      }
      const childVms = cr.vms; const childDisks = cr.disks; const childPoints = cr.points
      if (!isPlainObject(childVms) || !isPlainObject(childDisks) || !isPlainObject(childPoints)) {
        throw new Error(`child ${i} resource maps missing`)
      }
      for (const id of FRAMED_PARTICIPANTS) {
        if (!nonEmptyString(childVms[id]) || !nonEmptyString(childDisks[id])) {
          throw new Error(`child ${i} ${id} resource id missing`)
        }
        if (childPoints[id] !== mapping[id].point) throw new Error(`child ${i} ${id} point mismatch`)
        if (childVms[id] === topology.vms[id] || sourceVms.has(childVms[id]) || seen.vms.has(childVms[id])) {
          throw new Error(`child ${i} ${id} VM reused`)
        }
        if (childDisks[id] === mapping[id].disk || pointDisks.has(childDisks[id]) ||
          sourceDisks.has(childDisks[id]) || seen.disks.has(childDisks[id])) {
          throw new Error(`child ${i} ${id} disk reused`)
        }
      }
      if (new Set(Object.values(childVms)).size !== 3) throw new Error(`child ${i} VMs not distinct`)
      if (new Set(Object.values(childDisks)).size !== 3) throw new Error(`child ${i} disks not distinct`)
      for (const id of FRAMED_PARTICIPANTS) {
        const net = await adapter.readNet(childVms[id], 'main')
        if (!isPlainObject(net) || net.network !== network || net.egress !== false) {
          throw new Error(`child ${i} ${id} network policy invalid`)
        }
      }
      const childMapping = {
        checkpointId, network, vms: { ...childVms }, disks: { ...childDisks },
        points: { ...childPoints }, ip: child.ip, transport: 'framed', proofVersion: 2,
        sessions: FRAMED_APPS.map(id => ({ id, appId: id, dbId: 'db' })),
      }

      // Gate closed: verify staged witness, identities, wait edge and offsets.
      const pre = await collectFramedProof({ adapter, source: child, epoch: 0, phases: ['open'] })
      if (!pre.verification.ok) {
        throw new Error(`child ${i} staged proof rejected: ${pre.verification.errors.join('; ')}`)
      }
      const preCompare = compareFramedCutStates(cutProof, pre.proof)
      if (!preCompare.match) {
        throw new Error(`child ${i} staged state mismatch: ${preCompare.mismatches.join('; ')}`)
      }
      for (const sid of FRAMED_APPS) {
        const cutGen = cutProof.receipts?.generations?.[sid]
        const childGen = pre.proof.receipts?.generations?.[sid]
        if (!Number.isInteger(cutGen) || !Number.isInteger(childGen) || childGen <= cutGen) {
          throw new Error(`child ${i} ${sid} generation did not advance`)
        }
      }

      // Release the held frame exactly once, then verify completion and alignment.
      const rpc = (...args) => adapter.contentionRpc(...args)
      const appVm = childVms['app-a']
      const dbVm = childVms.db
      const released = await rpc(appVm, 'release_held')
      if (!isPlainObject(released) || released.bytes !== cutProof.heldFrame.length ||
        released.seq !== cutProof.heldFrame.seq) {
        throw new Error(`child ${i} released frame does not match held witness`)
      }
      let duplicateRejected = false
      try {
        await rpc(appVm, 'release_held')
      } catch {
        duplicateRejected = true
      }
      if (!duplicateRejected) throw new Error(`child ${i} duplicate release was not rejected`)
      const readDone = await rpc(appVm, 'wait_query', '5.0')
      if (!isPlainObject(readDone) || readDone.state !== 'done' || readDone.result !== 900) {
        throw new Error(`child ${i} registered read did not complete with 900`)
      }
      const releasedState = await collectFramedReleasedState({ adapter, source: child })
      if (!releasedState.verification.ok) {
        throw new Error(`child ${i} released state rejected: ${releasedState.verification.errors.join('; ')}`)
      }
      const releasedCompare = compareFramedReleased(cutProof, releasedState.state)
      if (!releasedCompare.match) {
        throw new Error(`child ${i} released state drifted: ${releasedCompare.mismatches.join('; ')}`)
      }
      if (releasedState.state.readResult !== 900) throw new Error(`child ${i} read result mismatch`)
      const appAReceipt = releasedState.state.receipts?.endpoints?.['app-a']?.app
      const releaseCount = appAReceipt?.releaseCount
      const releasedReadyT = appAReceipt?.releasedReadyT
      if (releaseCount !== 1 || releasedReadyT !== 1) {
        throw new Error(`child ${i} release counters are invalid`)
      }
      const matchedProof = {
        ...sanitizeFramedProof(releasedState.state.proof),
        released: true,
        readResult: 900,
        releaseCount,
        releasedReadyT,
      }
      store.saveBranch({
        branchId, runId, checkpointId, networkId: network,
        mapping: childMapping, matchedProof, state: 'verified',
      })
      store.appendEvent(runId, 'branch.verified', {
        branchId, checkpointId, network, transport: 'framed', proofVersion: 2,
        vms: childMapping.vms, disks: childMapping.disks, points: childMapping.points,
        released: true, readResult: 900, releaseCount, releasedReadyT,
      }, { operationId: requestId })
      verified.push({ branchId, checkpointId, network, mapping: childMapping, matchedProof })
      recordTimings()
      mergeCreated()
    } catch (error) {
      const reason = messageOf(error)
      const inherited = Array.isArray(error?.providerIds) ? error.providerIds : []
      const providerIds = providerIdsFor(inherited)
      store.saveBranch({ branchId, runId, checkpointId, state: 'quarantined' })
      store.appendEvent(runId, 'branch.quarantined', {
        branchId, transport: 'framed', reason, providerIds,
      }, { operationId: requestId })
      quarantined.push({ branchId, reason, providerIds })
      recordTimings()
      mergeCreated()
    }
  }

  const operationState = quarantined.length === 0 ? 'succeeded' : 'failed'
  store.setOperationState(requestId, operationState, {
    error: quarantined.length === 0
      ? null
      : `quarantined branches: ${quarantined.map(item => item.branchId).join(', ')}`,
  })
  return {
    duplicate: false, checkpointId, epoch, verified, quarantined,
    operation: store.getOperation(requestId),
  }
}
