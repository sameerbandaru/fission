// F80: Restore and verify isolated three-VM contention children.
import {
  compareContentionStates,
  sanitizeContentionProof,
} from '../domain/contention.mjs'
import { RestoreError, parseCheckpointId } from './restore.mjs'
import {
  CONTENTION_APPS,
  CONTENTION_PARTICIPANTS,
  readContentionProof,
} from './contention-capture.mjs'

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

function validateContentionCheckpoint(checkpoint, checkpointId) {
  if (!isPlainObject(checkpoint.sourceProof)) {
    throw new Error(`checkpoint ${checkpointId} sourceProof is not an object`)
  }
  if (!isPlainObject(checkpoint.mapping)) {
    throw new Error(`checkpoint ${checkpointId} mapping is not an object`)
  }
  if (!isPlainObject(checkpoint.topology)) {
    throw new Error(`checkpoint ${checkpointId} topology is not an object`)
  }
  const { mapping, topology } = checkpoint
  if (!isPlainObject(topology.vms) || !isPlainObject(topology.disks) ||
    !nonEmptyString(topology.network)) {
    throw new Error(`checkpoint ${checkpointId} topology is incomplete`)
  }
  for (const id of CONTENTION_PARTICIPANTS) {
    if (!nonEmptyString(topology.vms[id])) {
      throw new Error(`checkpoint ${checkpointId} topology.vms.${id} must be a non-empty string`)
    }
    if (!nonEmptyString(topology.disks[id])) {
      throw new Error(`checkpoint ${checkpointId} topology.disks.${id} must be a non-empty string`)
    }
    const entry = mapping[id]
    if (!isPlainObject(entry)) {
      throw new Error(`checkpoint ${checkpointId} mapping.${id} is not an object`)
    }
    for (const field of ['point', 'sourceVm', 'disk', 'of']) {
      if (!nonEmptyString(entry[field])) {
        throw new Error(`checkpoint ${checkpointId} mapping.${id}.${field} must be a non-empty string`)
      }
    }
    if (entry.sourceVm !== topology.vms[id]) {
      throw new Error(
        `checkpoint ${checkpointId} mapping.${id}.sourceVm does not match topology.vms.${id}`,
      )
    }
    if (entry.of !== entry.sourceVm) {
      throw new Error(
        `checkpoint ${checkpointId} mapping.${id}.of does not match mapping.${id}.sourceVm`,
      )
    }
  }
  return { mapping, topology }
}

export async function restoreContentionBranches({
  store,
  adapter,
  runId,
  requestId,
  expectedRevision,
  checkpointId,
  count,
  onTiming = null,
  nowMs = () => performance.now(),
  timeoutMs = 15000,
  sleep = ms => new Promise(resolve => setTimeout(resolve, ms)),
  now = () => Date.now(),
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
  if (parsed.runId !== runId) {
    throw new Error(`checkpointId ${checkpointId} does not belong to run ${runId}`)
  }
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
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')
  const tAccepted = nowMs()

  const failBeforeCreation = (message, { providerIds = [], cause } = {}) => {
    store.setOperationState(requestId, 'failed', { error: message })
    return new RestoreError(message, { providerIds, cause })
  }

  const run = store.getRun(runId)
  if (run.workload !== 'contention') {
    throw failBeforeCreation(`run ${runId} is not a contention workload`)
  }
  const { epoch } = parsed
  let checkpoint
  try {
    checkpoint = store.checkpoint(runId, epoch)
  } catch (error) {
    throw failBeforeCreation(
      `checkpoint ${checkpointId} is not available: ${messageOf(error)}`,
      { cause: error },
    )
  }
  if (checkpoint.status !== 'ready') {
    throw failBeforeCreation(`checkpoint ${checkpointId} is not ready`)
  }
  let mapping
  let topology
  try {
    ({ mapping, topology } = validateContentionCheckpoint(checkpoint, checkpointId))
  } catch (error) {
    throw failBeforeCreation(messageOf(error), { cause: error })
  }

  // Verify all three stored points before creating any child.
  const points = {}
  for (const id of CONTENTION_PARTICIPANTS) {
    const entry = mapping[id]
    try {
      const point = await adapter.getPoint(entry.point)
      if (!isPlainObject(point)) throw new Error('point answer was empty')
      if (point.id !== entry.point) {
        throw new Error(`point id ${String(point.id)} does not match ${entry.point}`)
      }
      if (point.of !== entry.sourceVm) {
        throw new Error(`point ${entry.point} belongs to ${String(point.of)}, expected ${entry.sourceVm}`)
      }
      if (point.ready !== true) throw new Error(`point ${entry.point} is not ready`)
      if (point.failed) throw new Error(`point ${entry.point} failed: ${String(point.failed)}`)
      if (point.doubtful) throw new Error(`point ${entry.point} is doubtful: ${String(point.doubtful)}`)
      if (!isPlainObject(point.disks) || point.disks.boot !== entry.disk) {
        throw new Error(
          `point ${entry.point} boot disk ${String(point.disks?.boot)} does not match ${entry.disk}`,
        )
      }
      points[id] = point
    } catch (error) {
      const inherited = error !== null && typeof error === 'object' && Array.isArray(error.providerIds)
        ? error.providerIds
        : []
      throw failBeforeCreation(
        `point ${entry.point} for ${id} is not healthy: ${messageOf(error)}`,
        { providerIds: [entry.point, entry.of, entry.disk, ...inherited], cause: error },
      )
    }
  }

  const verified = []
  const quarantined = []
  const seen = { networks: new Set(), vms: new Set(), disks: new Set() }
  const sourceVms = new Set(Object.values(topology.vms))
  const sourceDisks = new Set(Object.values(topology.disks))
  const pointDisks = new Set(CONTENTION_PARTICIPANTS.map(id => mapping[id].disk))

  for (let i = 1; i <= count; i++) {
    const branchId = `br-${requestId}-${i}`
    store.saveBranch({ branchId, runId, checkpointId, state: 'created' })
    store.appendEvent(
      runId, 'branch.created', { branchId, checkpointId, index: i }, { operationId: requestId },
    )

    const createdIds = []
    const created = { networks: new Set(), vms: new Set(), disks: new Set() }
    let childNetworkId = null
    const onResource = resource => {
      if (!isPlainObject(resource) || !nonEmptyString(resource.id)) {
        throw new Error(`child ${i} resource is malformed`)
      }
      if (resource.kind === 'network') {
        childNetworkId = resource.id
        createdIds.push(resource.id)
        created.networks.add(resource.id)
        store.addResource({
          operationId: requestId, logicalName: `child-${i}-network`,
          kind: 'network', providerId: resource.id,
        })
      } else if (resource.kind === 'disk') {
        if (!CONTENTION_PARTICIPANTS.includes(resource.role)) {
          throw new Error(`child ${i} disk has unknown role ${JSON.stringify(resource.role)}`)
        }
        createdIds.push(resource.id)
        created.disks.add(resource.id)
        store.addResource({
          operationId: requestId,
          logicalName: `child-${i}-${resource.role}-disk`,
          kind: 'disk',
          providerId: resource.id,
          dependencies: [mapping[resource.role].point],
        })
      } else if (resource.kind === 'vm') {
        if (!CONTENTION_PARTICIPANTS.includes(resource.role)) {
          throw new Error(`child ${i} VM has unknown role ${JSON.stringify(resource.role)}`)
        }
        createdIds.push(resource.id)
        created.vms.add(resource.id)
        store.addResource({
          operationId: requestId,
          logicalName: `child-${i}-${resource.role}-vm`,
          kind: 'vm',
          providerId: resource.id,
          dependencies: [mapping[resource.role].disk, childNetworkId],
        })
      }
    }
    const mergeCreated = () => {
      for (const id of created.networks) seen.networks.add(id)
      for (const id of created.vms) seen.vms.add(id)
      for (const id of created.disks) seen.disks.add(id)
    }
    const providerIdsFor = extra => [...new Set(
      [...createdIds, ...extra].filter(id => typeof id === 'string' && id.length > 0),
    )]
    let tChild = null
    const recordChildTimings = () => {
      if (onTiming === null || onTiming === undefined) return
      const nowValue = nowMs()
      const start = tChild === null ? nowValue : tChild
      onTiming('restored-query', nowValue - start, { branchId })
      onTiming('branch', nowValue - tAccepted, { branchId })
    }

    try {
      tChild = nowMs()
      const child = await adapter.createContentionGroup({
        label: `child-${i}`,
        name: `${runId}-child-${i}`,
        image: run.imageDigest,
        debit: run.debit,
        points,
        onResource,
      })
      const childResources = child?.resources
      if (!isPlainObject(childResources)) throw new Error(`child ${i} resources are missing`)
      const network = childResources.network
      if (!nonEmptyString(network)) throw new Error(`child ${i} network id is missing`)
      if (network === topology.network) throw new Error(`child ${i} reuses source network ${network}`)
      if (seen.networks.has(network)) throw new Error(`child ${i} reuses network ${network}`)

      const childVms = childResources.vms
      const childDisks = childResources.disks
      const childPoints = childResources.points
      if (!isPlainObject(childVms) || !isPlainObject(childDisks) || !isPlainObject(childPoints)) {
        throw new Error(`child ${i} resource maps are missing`)
      }
      for (const id of CONTENTION_PARTICIPANTS) {
        if (!nonEmptyString(childVms[id])) throw new Error(`child ${i} ${id} VM id is missing`)
        if (!nonEmptyString(childDisks[id])) throw new Error(`child ${i} ${id} disk id is missing`)
        if (childPoints[id] !== mapping[id].point) {
          throw new Error(
            `child ${i} ${id} point ${String(childPoints[id])} does not match ${mapping[id].point}`,
          )
        }
        if (childVms[id] === topology.vms[id] || sourceVms.has(childVms[id])) {
          throw new Error(`child ${i} ${id} VM reuses source VM ${childVms[id]}`)
        }
        if (seen.vms.has(childVms[id])) throw new Error(`child ${i} ${id} VM reuses VM ${childVms[id]}`)
        if (childDisks[id] === mapping[id].disk || pointDisks.has(childDisks[id])) {
          throw new Error(`child ${i} ${id} disk reuses point boot disk ${childDisks[id]}`)
        }
        if (sourceDisks.has(childDisks[id])) {
          throw new Error(`child ${i} ${id} disk reuses source disk ${childDisks[id]}`)
        }
        if (seen.disks.has(childDisks[id])) {
          throw new Error(`child ${i} ${id} disk reuses disk ${childDisks[id]}`)
        }
      }
      const distinctVms = new Set(Object.values(childVms))
      const distinctDisks = new Set(Object.values(childDisks))
      if (distinctVms.size !== CONTENTION_PARTICIPANTS.length) {
        throw new Error(`child ${i} participant VMs are not distinct`)
      }
      if (distinctDisks.size !== CONTENTION_PARTICIPANTS.length) {
        throw new Error(`child ${i} participant disks are not distinct`)
      }

      for (const id of CONTENTION_PARTICIPANTS) {
        const net = await adapter.readNet(childVms[id], 'main')
        if (!isPlainObject(net)) throw new Error(`child ${i} ${id} net readback was empty`)
        if (net.network !== network) {
          throw new Error(`child ${i} ${id} net is on ${String(net.network)}, expected ${network}`)
        }
        if (net.egress !== false) throw new Error(`child ${i} ${id} net has egress enabled`)
      }

      const childMapping = {
        checkpointId,
        network,
        vms: { ...childVms },
        disks: { ...childDisks },
        points: { ...childPoints },
        ip: child.ip,
        sessions: CONTENTION_APPS.map(id => ({ id, appId: id, dbId: 'db' })),
      }
      // Verify all three participants' identities, edge and balances in the child.
      const childRead = await readContentionProof({
        adapter, source: child, baseline: null, requireDelivery: false,
      })
      if (!childRead.verification.ok) {
        throw new Error(`child ${i} contention proof rejected: ${childRead.verification.errors.join('; ')}`)
      }
      const childProof = sanitizeContentionProof(childRead.proof)
      const comparison = compareContentionStates(checkpoint.sourceProof, childProof)
      if (!comparison.match) {
        const reason = `contention state mismatch: ${comparison.mismatches.join('; ')}`
        const providerIds = providerIdsFor([])
        store.saveBranch({
          branchId, runId, checkpointId, networkId: network,
          mapping: childMapping, matchedProof: childProof, state: 'quarantined',
        })
        store.appendEvent(
          runId, 'branch.quarantined',
          { branchId, mismatches: comparison.mismatches, providerIds },
          { operationId: requestId },
        )
        quarantined.push({ branchId, reason, providerIds, mismatches: comparison.mismatches })
        recordChildTimings()
        mergeCreated()
        continue
      }

      store.saveBranch({
        branchId, runId, checkpointId, networkId: network,
        mapping: childMapping, matchedProof: childProof, state: 'verified',
      })
      store.appendEvent(
        runId, 'branch.verified',
        {
          branchId, checkpointId, network,
          vms: childMapping.vms, disks: childMapping.disks, points: childMapping.points,
        },
        { operationId: requestId },
      )
      verified.push({
        branchId, checkpointId, network,
        mapping: childMapping, matchedProof: childProof,
      })
      recordChildTimings()
      mergeCreated()
    } catch (error) {
      const reason = messageOf(error)
      const inherited = error !== null && typeof error === 'object' && Array.isArray(error.providerIds)
        ? error.providerIds
        : []
      const providerIds = providerIdsFor(inherited)
      store.saveBranch({ branchId, runId, checkpointId, state: 'quarantined' })
      store.appendEvent(
        runId, 'branch.quarantined',
        { branchId, reason, providerIds },
        { operationId: requestId },
      )
      quarantined.push({ branchId, reason, providerIds })
      recordChildTimings()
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
    duplicate: false,
    checkpointId,
    epoch,
    verified,
    quarantined,
    operation: store.getOperation(requestId),
  }
}
