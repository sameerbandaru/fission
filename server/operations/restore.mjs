import { compareProof } from '../domain/coordinator.mjs'

const ROLES = ['app', 'db']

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

export function checkpointIdFor(runId, epoch) {
  return `${runId}:${epoch}`
}

export function parseCheckpointId(id) {
  if (typeof id !== 'string' || id.length === 0) {
    throw new Error('checkpointId must be a non-empty string')
  }
  const at = id.lastIndexOf(':')
  if (at <= 0) throw new Error(`malformed checkpointId: ${JSON.stringify(id)}`)
  const runId = id.slice(0, at)
  const epochText = id.slice(at + 1)
  if (runId.trim().length === 0) throw new Error(`malformed checkpointId: ${JSON.stringify(id)}`)
  if (!/^[1-9][0-9]*$/.test(epochText)) {
    throw new Error(`malformed checkpointId: ${JSON.stringify(id)}`)
  }
  const epoch = Number(epochText)
  if (!Number.isSafeInteger(epoch) || epoch < 1) {
    throw new Error(`malformed checkpointId: ${JSON.stringify(id)}`)
  }
  return { runId, epoch }
}

export class RestoreError extends Error {
  constructor(message, { providerIds = [], cause, quarantined = [], verified = [] } = {}) {
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'RestoreError'
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    const inherited = cause !== null && typeof cause === 'object' && Array.isArray(cause.providerIds)
      ? cause.providerIds
      : []
    this.providerIds = [...new Set([...ids, ...inherited].filter(id => typeof id === 'string' && id.length > 0))]
    this.quarantined = Array.isArray(quarantined) ? [...quarantined] : []
    this.verified = Array.isArray(verified) ? [...verified] : []
    this.cause = cause
  }
}

function validateCheckpoint(checkpoint, checkpointId) {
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
  if (!isPlainObject(topology.vms) || !isPlainObject(topology.disks) || !nonEmptyString(topology.network)) {
    throw new Error(`checkpoint ${checkpointId} topology is incomplete`)
  }
  for (const role of ROLES) {
    if (!nonEmptyString(topology.vms[role])) {
      throw new Error(`checkpoint ${checkpointId} topology.vms.${role} must be a non-empty string`)
    }
    if (!nonEmptyString(topology.disks[role])) {
      throw new Error(`checkpoint ${checkpointId} topology.disks.${role} must be a non-empty string`)
    }
  }
  for (const role of ROLES) {
    const entry = mapping[role]
    if (!isPlainObject(entry)) {
      throw new Error(`checkpoint ${checkpointId} mapping.${role} is not an object`)
    }
    for (const field of ['point', 'sourceVm', 'disk', 'of']) {
      if (!nonEmptyString(entry[field])) {
        throw new Error(`checkpoint ${checkpointId} mapping.${role}.${field} must be a non-empty string`)
      }
    }
    if (entry.sourceVm !== topology.vms[role]) {
      throw new Error(
        `checkpoint ${checkpointId} mapping.${role}.sourceVm does not match topology.vms.${role}`,
      )
    }
    if (entry.of !== entry.sourceVm) {
      throw new Error(
        `checkpoint ${checkpointId} mapping.${role}.of does not match mapping.${role}.sourceVm`,
      )
    }
  }
  return { mapping, topology }
}

export async function restoreBranches({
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
  if (parsed.runId !== runId) {
    throw new Error(`checkpointId ${checkpointId} does not belong to run ${runId}`)
  }
  if (!Number.isSafeInteger(count) || count < 1 || count > 3) {
    throw new Error('count must be an integer between 1 and 3')
  }
  if (onTiming !== null && onTiming !== undefined && typeof onTiming !== 'function') {
    throw new Error('onTiming must be a function')
  }
  if (typeof nowMs !== 'function') {
    throw new Error('nowMs must be a function')
  }

  // 1-2. Persist the command intent before any provider write; never repeat a fork.
  const accepted = store.submitCommand({
    requestId,
    runId,
    expectedRevision,
    type: 'fork',
    checkpointId,
    count,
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

  // 3. Load the run and published checkpoint; every pre-creation failure is terminal.
  const run = store.getRun(runId)
  const inside = 1000 - run.debit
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
    ({ mapping, topology } = validateCheckpoint(checkpoint, checkpointId))
  } catch (error) {
    throw failBeforeCreation(messageOf(error), { cause: error })
  }

  // 4. Verify stored point identity and fresh health for both roles before any child exists.
  const points = {}
  for (const role of ROLES) {
    const entry = mapping[role]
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
      points[role] = point
    } catch (error) {
      const inherited = error !== null && typeof error === 'object' && Array.isArray(error.providerIds)
        ? error.providerIds
        : []
      throw failBeforeCreation(
        `point ${entry.point} for ${role} is not healthy: ${messageOf(error)}`,
        { providerIds: [entry.point, entry.of, entry.disk, ...inherited], cause: error },
      )
    }
  }

  const verified = []
  const quarantined = []
  const seen = { networks: new Set(), vms: new Set(), disks: new Set() }

  // 5. Restore each child on its own network with independent disks; quarantine failures.
  for (let i = 1; i <= count; i++) {
    const branchId = `br-${requestId}-${i}`
    store.saveBranch({ branchId, runId, checkpointId, state: 'created' })
    store.appendEvent(
      runId,
      'branch.created',
      { branchId, checkpointId, index: i },
      { operationId: requestId },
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
          operationId: requestId,
          logicalName: `child-${i}-network`,
          kind: 'network',
          providerId: resource.id,
        })
      } else if (resource.kind === 'disk') {
        if (resource.role !== 'app' && resource.role !== 'db') {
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
        if (resource.role !== 'app' && resource.role !== 'db') {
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
      const now = nowMs()
      const start = tChild === null ? now : tChild
      onTiming('restored-query', now - start, { branchId })
      onTiming('branch', now - tAccepted, { branchId })
    }

    try {
      tChild = nowMs()
      const child = await adapter.createPair({
        label: `child-${i}`,
        name: `${runId}-child-${i}`,
        image: run.imageDigest,
        debit: run.debit,
        points: { app: points.app, db: points.db },
        onResource,
      })

      const childResources = child?.resources
      if (!isPlainObject(childResources)) throw new Error(`child ${i} resources are missing`)
      const network = childResources.network
      if (!nonEmptyString(network)) throw new Error(`child ${i} network id is missing`)
      if (network === topology.network) throw new Error(`child ${i} reuses the source network ${network}`)
      if (seen.networks.has(network)) throw new Error(`child ${i} reuses network ${network}`)

      const childVms = childResources.vms
      const childDisks = childResources.disks
      const childPoints = childResources.points
      if (!isPlainObject(childVms) || !isPlainObject(childDisks) || !isPlainObject(childPoints)) {
        throw new Error(`child ${i} resource maps are missing`)
      }
      for (const role of ROLES) {
        if (!nonEmptyString(childVms[role])) throw new Error(`child ${i} ${role} VM id is missing`)
        if (!nonEmptyString(childDisks[role])) throw new Error(`child ${i} ${role} disk id is missing`)
        if (childPoints[role] !== mapping[role].point) {
          throw new Error(
            `child ${i} ${role} point ${String(childPoints[role])} does not match ${mapping[role].point}`,
          )
        }
      }
      if (childVms.app === childVms.db) throw new Error(`child ${i} app and db VMs are not distinct`)
      if (childDisks.app === childDisks.db) throw new Error(`child ${i} app and db disks are not distinct`)
      for (const role of ROLES) {
        if (childVms[role] === topology.vms.app || childVms[role] === topology.vms.db) {
          throw new Error(`child ${i} ${role} VM reuses source VM ${childVms[role]}`)
        }
        if (seen.vms.has(childVms[role])) throw new Error(`child ${i} ${role} VM reuses VM ${childVms[role]}`)
        if (childDisks[role] === mapping.app.disk || childDisks[role] === mapping.db.disk) {
          throw new Error(`child ${i} ${role} disk reuses point boot disk ${childDisks[role]}`)
        }
        if (childDisks[role] === topology.disks.app || childDisks[role] === topology.disks.db) {
          throw new Error(`child ${i} ${role} disk reuses source disk ${childDisks[role]}`)
        }
        if (seen.disks.has(childDisks[role])) {
          throw new Error(`child ${i} ${role} disk reuses disk ${childDisks[role]}`)
        }
      }

      for (const role of ROLES) {
        const net = await adapter.readNet(child[role], 'main')
        if (!isPlainObject(net)) throw new Error(`child ${i} ${role} net readback was empty`)
        if (net.network !== network) {
          throw new Error(`child ${i} ${role} net is on ${String(net.network)}, expected ${network}`)
        }
        if (net.egress !== false) throw new Error(`child ${i} ${role} net has egress enabled`)
      }

      const childMapping = {
        checkpointId,
        network,
        vms: { app: childVms.app, db: childVms.db },
        disks: { app: childDisks.app, db: childDisks.db },
        points: { app: childPoints.app, db: childPoints.db },
        ip: child.ip,
      }
      const childProof = await adapter.inspect(child, inside)
      const comparison = compareProof(childProof, checkpoint.sourceProof)
      if (!comparison.equal) {
        const mismatches = comparison.mismatches
        const reason = `proof mismatch: ${mismatches.join(', ')}`
        const providerIds = providerIdsFor([])
        store.saveBranch({
          branchId,
          runId,
          checkpointId,
          networkId: network,
          mapping: childMapping,
          matchedProof: childProof,
          state: 'quarantined',
        })
        store.appendEvent(
          runId,
          'branch.quarantined',
          { branchId, mismatches, providerIds },
          { operationId: requestId },
        )
        quarantined.push({ branchId, reason, providerIds, mismatches })
        recordChildTimings()
        mergeCreated()
        continue
      }

      store.saveBranch({
        branchId,
        runId,
        checkpointId,
        networkId: network,
        mapping: childMapping,
        matchedProof: childProof,
        state: 'verified',
      })
      store.appendEvent(
        runId,
        'branch.verified',
        {
          branchId,
          checkpointId,
          network,
          vms: childMapping.vms,
          disks: childMapping.disks,
          points: childMapping.points,
        },
        { operationId: requestId },
      )
      verified.push({
        branchId,
        checkpointId,
        network,
        mapping: childMapping,
        matchedProof: childProof,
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
        runId,
        'branch.quarantined',
        { branchId, reason, providerIds },
        { operationId: requestId },
      )
      quarantined.push({ branchId, reason, providerIds })
      recordChildTimings()
      mergeCreated()
    }
  }

  // 6. Any quarantined child fails the operation while verified siblings stay usable.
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
