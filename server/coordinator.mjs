import { validateDebit } from './domain/contracts.mjs'
import { validateWorkload } from './domain/workload.mjs'
import { compareContentionStates, sanitizeContentionProof } from './domain/contention.mjs'
import { compareFramedReleased } from './domain/framed.mjs'
import { ValidationError, NotFoundError } from './store/store.mjs'
import { EVIDENCE_SOURCES } from './evidence/report.mjs'
import { INJECTION_POINTS, captureCheckpoint } from './operations/capture.mjs'
import {
  CONTENTION_INJECTION_POINTS,
  captureContentionCheckpoint,
  contentionTopology,
  readContentionProof,
  setupContentionSource,
} from './operations/contention-capture.mjs'
import {
  FRAMED_INJECTION_POINTS,
  captureFramedCheckpoint,
  collectFramedReleasedState,
  framedTopology,
  setupFramedContentionSource,
} from './operations/framed-capture.mjs'
import { restoreBranches } from './operations/restore.mjs'
import { restoreContentionBranches } from './operations/contention-restore.mjs'
import { restoreFramedBranches } from './operations/framed-restore.mjs'
import { decideBranch } from './operations/decide.mjs'
import { resolveContentionBranch } from './operations/contention-decide.mjs'
import { reconcileRun } from './operations/reconcile.mjs'
import { reconcileContentionRun } from './operations/contention-reconcile.mjs'
import { reconcileFramedRun } from './operations/framed-reconcile.mjs'
import { destroyRun } from './operations/destroy.mjs'

function messageOf(error) {
  return error instanceof Error ? error.message : String(error)
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function requireObject(value, label) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`${label} must be an object`)
  }
  return value
}

function requireString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ValidationError(`${label} must be a non-empty string`)
  }
  return value
}

function sameSource(a, b) {
  return isPlainObject(a) && isPlainObject(b) && a.app === b.app && a.db === b.db
}

function sameContentionSource(a, b) {
  return isPlainObject(a) && isPlainObject(b) &&
    a.db === b.db && a['app-a'] === b['app-a'] && a['app-b'] === b['app-b']
}

// Live coordinator wiring: provisions the source pair through the Virtax
// adapter, executes queued operations against the durable store, and records
// timing and inventory evidence as events that the report derives from.
export function createCoordinator({
  store,
  adapter,
  image,
  registryCredential = null,
  evidenceSource = 'unknown',
  now = () => new Date().toISOString(),
  monotonicNow = () => performance.now(),
  captureFailAt = null,
} = {}) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  if (typeof image !== 'string' || image.trim().length === 0) {
    throw new TypeError('image must be a non-empty string')
  }
  if (registryCredential !== null &&
    (typeof registryCredential !== 'string' || registryCredential.length === 0)) {
    throw new TypeError('registryCredential must be null or a non-empty string')
  }
  if (typeof evidenceSource !== 'string' || !EVIDENCE_SOURCES.includes(evidenceSource)) {
    throw new TypeError(`evidenceSource must be one of ${EVIDENCE_SOURCES.join(', ')}`)
  }
  if (typeof now !== 'function') throw new TypeError('now must be a function')
  if (typeof monotonicNow !== 'function') throw new TypeError('monotonicNow must be a function')
  const ALL_CAPTURE_INJECTIONS = [
    ...INJECTION_POINTS, ...CONTENTION_INJECTION_POINTS, ...FRAMED_INJECTION_POINTS,
  ]
  if (captureFailAt !== null && !ALL_CAPTURE_INJECTIONS.includes(captureFailAt)) {
    throw new TypeError(`captureFailAt must be null or one of ${ALL_CAPTURE_INJECTIONS.join(', ')}`)
  }

  function recordTiming(runId, kind, ms, meta = {}) {
    return store.appendEvent(runId, 'timing.sample', { kind, ms, ...meta })
  }

  async function recordInventory(runId, phase) {
    const snapshot = await adapter.inventorySnapshot(new Date(now()))
    store.appendEvent(runId, `inventory.${phase}`, { snapshot })
    return snapshot
  }

  // The source group is reconstructed from the latest source.ready topology,
  // falling back to the newest checkpoint that carries one.
  function sourceGroupFor(runId) {
    const run = store.getRun(runId)
    const events = store.events(runId)
    let topology = null
    for (const event of events) {
      if (event.type !== 'source.ready') continue
      if (isPlainObject(event.data) && isPlainObject(event.data.topology)) {
        topology = event.data.topology
      }
    }
    if (topology === null) {
      const checkpoints = typeof store.checkpoints === 'function'
        ? store.checkpoints(runId)
        : store.snapshot(runId).checkpoints
      for (const checkpoint of checkpoints) {
        if (isPlainObject(checkpoint.topology)) topology = checkpoint.topology
      }
    }
    if (!isPlainObject(topology)) return null
    if (typeof topology.ip !== 'string' || topology.ip.length === 0) return null
    if (run.workload === 'contention') {
      if (!isPlainObject(topology.vms) || !isPlainObject(topology.disks)) return null
      let baseline = null
      let framedProof = null
      for (let index = events.length - 1; index >= 0; index -= 1) {
        const event = events[index]
        if (event.type !== 'source.ready') continue
        const proof = event.data?.proof
        if (isPlainObject(proof) && proof.transport === 'framed' && framedProof === null) {
          framedProof = proof
        }
        if (baseline === null && isPlainObject(proof) && isPlainObject(proof.delivery) &&
          isPlainObject(proof.delivery.marker) && isPlainObject(proof.delivery.baseline)) {
          baseline = { marker: proof.delivery.marker, sessions: proof.delivery.baseline }
        }
      }
      return {
        workload: 'contention',
        transport: run.transport ?? 'relay',
        proofVersion: run.proofVersion ?? 1,
        resources: {
          network: topology.network,
          vms: topology.vms,
          disks: topology.disks,
          points: {},
        },
        sessions: topology.sessions,
        baseline,
        framedProof,
        ip: topology.ip,
      }
    }
    return {
      resources: {
        network: topology.network,
        vms: { app: run.source.app, db: run.source.db },
        disks: topology.disks,
        points: {},
      },
      // Capture validates that both source guests are objects carrying an id.
      app: { id: run.source.app },
      db: { id: run.source.db },
      ip: topology.ip,
    }
  }

  function sameProvisionInput(existing, input, events) {
    if (existing.imageDigest !== input.imageDigest) return false
    if (existing.clusterId !== input.clusterId) return false
    if (existing.debit !== input.debit) return false
    if (sameSource(existing.source, input.source)) return true
    // The stored run source holds the provisioned VM IDs; compare the caller's
    // requested source against the one recorded when the pair was provisioned.
    for (let index = events.length - 1; index >= 0; index -= 1) {
      const event = events[index]
      if (event.type !== 'source.ready') continue
      if (isPlainObject(event.data) && isPlainObject(event.data.source)) {
        return sameSource(event.data.source, input.source)
      }
    }
    return false
  }

  // API createRun hook: create the run once, provision its source pair, and
  // record the evidence needed to derive a report later.
  async function provisionContentionRun(input, spec) {
    const { requestId, runId, imageDigest, clusterId, source, debit } = input
    const openingAmount = input.openingAmount === undefined ? 1000 : input.openingAmount
    const transport = spec.transport
    let existing = null
    try {
      existing = store.getRun(runId)
    } catch (error) {
      if (!(error instanceof NotFoundError)) throw error
    }
    if (existing !== null) {
      let requestedSource = null
      for (const event of store.events(runId)) {
        if (event.type === 'source.ready' && isPlainObject(event.data?.source)) {
          requestedSource = event.data.source
        }
      }
      const same = existing.workload === 'contention' &&
        (existing.transport ?? 'relay') === transport &&
        existing.imageDigest === imageDigest && existing.clusterId === clusterId &&
        existing.debit === debit &&
        sameContentionSource(requestedSource ?? existing.source, spec.source) &&
        JSON.stringify(existing.sessions) === JSON.stringify(spec.sessions)
      if (same) return { run: existing, duplicate: true }
      throw new ValidationError('run exists with different inputs')
    }
    const baselineSnapshot = await adapter.inventorySnapshot(new Date(now()))
    const tCold = monotonicNow()
    const created = []
    let sourceNetworkId = null
    const sourceDiskIds = {}
    const onResource = resource => {
      if (!isPlainObject(resource) || typeof resource.id !== 'string' || resource.id.length === 0) return
      if (resource.kind === 'network') {
        sourceNetworkId = resource.id
        created.push({ kind: 'network', id: resource.id })
        store.addResource({
          logicalName: 'source-network', kind: 'network', providerId: resource.id,
        })
      } else if (resource.kind === 'disk') {
        sourceDiskIds[resource.role] = resource.id
        created.push({ kind: 'disk', id: resource.id })
        store.addResource({
          logicalName: `source-${resource.role}-disk`,
          kind: 'disk',
          providerId: resource.id,
          dependencies: sourceNetworkId === null ? [] : [sourceNetworkId],
        })
      } else if (resource.kind === 'vm') {
        created.push({ kind: 'vm', id: resource.id })
        const dependencies = []
        if (typeof sourceDiskIds[resource.role] === 'string') dependencies.push(sourceDiskIds[resource.role])
        if (sourceNetworkId !== null) dependencies.push(sourceNetworkId)
        store.addResource({
          logicalName: `source-${resource.role}-vm`,
          kind: 'vm',
          providerId: resource.id,
          dependencies,
        })
      }
    }
    try {
      const groupOptions = {
        label: 'source',
        name: `${runId}-source`,
        image,
        debit,
        onResource,
        transport,
      }
      if (registryCredential !== null) groupOptions.registryCredential = registryCredential
      const group = await adapter.createContentionGroup(groupOptions)
      const setup = transport === 'framed'
        ? await setupFramedContentionSource({ adapter, source: group })
        : await setupContentionSource({ adapter, source: group })
      const topology = transport === 'framed' ? framedTopology(group) : contentionTopology(group)
      store.createRun({
        id: runId,
        imageDigest,
        clusterId,
        workload: 'contention',
        transport,
        source: topology.vms,
        sessions: topology.sessions,
        debit,
        openingAmount,
      })
      store.appendEvent(
        runId,
        'source.ready',
        {
          topology,
          proof: setup.proof,
          ...(transport === 'framed' ? {} : { delivery: setup.baseline }),
          transport,
          proofVersion: transport === 'framed' ? 2 : 1,
          requestId,
          source,
        },
        { operationId: null },
      )
      store.appendEvent(
        runId,
        'source.observer',
        { observer: setup.proof.observerBalance, expected: openingAmount,
          match: setup.proof.observerBalance === openingAmount, phase: 'init' },
        { operationId: null },
      )
      recordTiming(runId, 'cold-query', monotonicNow() - tCold, { name: 'source' })
      if (!store.events(runId).some(event => event.type === 'inventory.baseline')) {
        store.appendEvent(runId, 'inventory.baseline', { snapshot: baselineSnapshot })
      }
    } catch (error) {
      const unresolved = []
      for (const resource of [...created].reverse()) {
        try {
          if (resource.kind === 'vm') await adapter.removeMachine(resource.id)
          else if (resource.kind === 'disk') await adapter.removeDisk(resource.id)
          else if (resource.kind === 'network') await adapter.removeNetwork(resource.id)
          try {
            store.setResourceLifecycle(resource.kind, resource.id, 'removed')
          } catch {}
        } catch {
          unresolved.push(`${resource.kind}/${resource.id}`)
        }
      }
      if (unresolved.length > 0) {
        const suffix = ` (cleanup unresolved: ${unresolved.join(', ')})`
        if (error instanceof Error) {
          error.message = `${error.message}${suffix}`
          throw error
        }
        throw new Error(`${messageOf(error)}${suffix}`, { cause: error })
      }
      throw error
    }
    return { run: store.getRun(runId), duplicate: false }
  }

  async function provisionRun(input) {
    if (!isPlainObject(input)) throw new ValidationError('createRun input must be an object')
    const { requestId, runId, imageDigest, clusterId, source, debit } = input
    const openingAmount = input.openingAmount === undefined ? 1000 : input.openingAmount
    requireString(requestId, 'requestId')
    requireString(runId, 'runId')
    requireString(imageDigest, 'imageDigest')
    requireString(clusterId, 'clusterId')
    let workloadSpec
    try {
      workloadSpec = validateWorkload({
        workload: input.workload,
        transport: input.transport,
        source,
        sessions: input.sessions,
      })
    } catch (error) {
      throw new ValidationError(messageOf(error))
    }
    try {
      validateDebit(debit)
    } catch (error) {
      throw new ValidationError(messageOf(error))
    }
    if (openingAmount !== 1000) throw new ValidationError('run.openingAmount must be 1000')
    if (workloadSpec.kind === 'contention') {
      return provisionContentionRun(input, workloadSpec)
    }
    requireString(source.app, 'source.app')
    requireString(source.db, 'source.db')
    if (source.app === source.db) throw new ValidationError('run.source must name distinct guests')

    let existing = null
    try {
      existing = store.getRun(runId)
    } catch (error) {
      if (!(error instanceof NotFoundError)) throw error
    }
    if (existing !== null) {
      if (sameProvisionInput(existing, { imageDigest, clusterId, source, debit }, store.events(runId))) {
        return { run: existing, duplicate: true }
      }
      throw new ValidationError('run exists with different inputs')
    }

    // Capture the pre-provisioning baseline so the after-destroy diff proves
    // the run left no resources behind.
    const baselineSnapshot = await adapter.inventorySnapshot(new Date(now()))
    const tCold = monotonicNow()
    const created = []
    let sourceNetworkId = null
    const sourceDiskIds = {}

    const onResource = resource => {
      if (!isPlainObject(resource) || typeof resource.id !== 'string' || resource.id.length === 0) return
      if (resource.kind === 'network') {
        sourceNetworkId = resource.id
        created.push({ kind: 'network', id: resource.id })
        store.addResource({
          logicalName: 'source-network',
          kind: 'network',
          providerId: resource.id,
        })
      } else if (resource.kind === 'disk') {
        sourceDiskIds[resource.role] = resource.id
        created.push({ kind: 'disk', id: resource.id })
        store.addResource({
          logicalName: `source-${resource.role}-disk`,
          kind: 'disk',
          providerId: resource.id,
          dependencies: sourceNetworkId === null ? [] : [sourceNetworkId],
        })
      } else if (resource.kind === 'vm') {
        created.push({ kind: 'vm', id: resource.id })
        const dependencies = []
        if (typeof sourceDiskIds[resource.role] === 'string') dependencies.push(sourceDiskIds[resource.role])
        if (sourceNetworkId !== null) dependencies.push(sourceNetworkId)
        store.addResource({
          logicalName: `source-${resource.role}-vm`,
          kind: 'vm',
          providerId: resource.id,
          dependencies,
        })
      }
    }

    try {
      const pairOptions = {
        label: 'source',
        name: `${runId}-source`,
        image,
        debit,
        onResource,
      }
      if (registryCredential !== null) pairOptions.registryCredential = registryCredential
      const group = await adapter.createPair(pairOptions)

      const inside = 1000 - debit
      const proof = await adapter.inspect(group, inside)
      let sourceObserver = null
      let sourceObserverError = null
      try {
        sourceObserver = await adapter.rpc(group.db, 'balance')
      } catch (error) {
        sourceObserverError = messageOf(error)
      }
      const topology = {
        network: group.resources.network,
        vms: { app: group.resources.vms.app, db: group.resources.vms.db },
        disks: { app: group.resources.disks.app, db: group.resources.disks.db },
        ip: group.ip,
      }
      // Store the real source VM IDs so later captures, decisions and
      // reconciliation address the provisioned guests directly.
      store.createRun({
        id: runId,
        imageDigest,
        clusterId,
        source: { app: topology.vms.app, db: topology.vms.db },
        debit,
        openingAmount,
      })
      store.appendEvent(
        runId,
        'source.ready',
        { topology, proof, requestId, source: { app: source.app, db: source.db } },
        { operationId: null },
      )
      store.appendEvent(
        runId,
        'source.observer',
        {
          observer: sourceObserver,
          expected: openingAmount,
          match: sourceObserver === null ? null : sourceObserver === openingAmount,
          phase: 'init',
          ...(sourceObserverError === null ? {} : { error: sourceObserverError }),
        },
        { operationId: null },
      )
      recordTiming(runId, 'cold-query', monotonicNow() - tCold, { name: 'source' })
      if (!store.events(runId).some(event => event.type === 'inventory.baseline')) {
        store.appendEvent(runId, 'inventory.baseline', { snapshot: baselineSnapshot })
      }
    } catch (error) {
      const unresolved = []
      for (const resource of [...created].reverse()) {
        try {
          if (resource.kind === 'vm') await adapter.removeMachine(resource.id)
          else if (resource.kind === 'disk') await adapter.removeDisk(resource.id)
          else if (resource.kind === 'network') await adapter.removeNetwork(resource.id)
          try {
            store.setResourceLifecycle(resource.kind, resource.id, 'removed')
          } catch {}
        } catch {
          unresolved.push(`${resource.kind}/${resource.id}`)
        }
      }
      if (unresolved.length > 0) {
        const suffix = ` (cleanup unresolved: ${unresolved.join(', ')})`
        if (error instanceof Error) {
          error.message = `${error.message}${suffix}`
          throw error
        }
        throw new Error(`${messageOf(error)}${suffix}`, { cause: error })
      }
      throw error
    }

    return { run: store.getRun(runId), duplicate: false }
  }

  // The API persists command intent before scheduling dispatch. The operations
  // modules normally persist it themselves and treat a repeated request as a
  // duplicate, so this facade lets the single scheduled dispatch execute the
  // command the API already accepted for this requestId.
  function operationStore(requestId) {
    if (typeof requestId !== 'string' || requestId.length === 0) return store
    return new Proxy(store, {
      get(target, prop) {
        if (prop === 'submitCommand') {
          return input => {
            const result = target.submitCommand(input)
            if (result !== null && typeof result === 'object' && result.duplicate === true &&
              isPlainObject(input) && input.requestId === requestId) {
              return { ...result, duplicate: false }
            }
            return result
          }
        }
        const value = Reflect.get(target, prop, target)
        return typeof value === 'function' ? value.bind(target) : value
      },
    })
  }

  // Restore and confirmation can be minutes apart. Re-read the actual sessions
  // before any SQL mutation, even if the stored restore proof looked valid.
  async function checkContentionDecision(run, branchId, requestId) {
    const branches = store.branches(run.id)
    const target = branches.find(b => b.branchId === branchId)
    if (target?.state !== 'verified' || target.decisionIntent) {
      throw new Error('contention target is not available for a decision')
    }
    const siblings = branches.filter(b => b.checkpointId === target.checkpointId)
    if (siblings.length !== 3 || siblings.some(b => !['verified', 'decided'].includes(b.state))) {
      throw new Error('contention requires three verified children')
    }
    const checks = [['source', run.source], ...siblings.filter(b => b.state === 'verified')
      .map(b => [b.branchId, b.mapping?.vms])]
    for (const [id, vms] of checks) {
      if (run.transport === 'framed') {
        const { state, verification } = await collectFramedReleasedState({
          adapter, source: { transport: 'framed', resources: { vms } },
        })
        const comparison = compareFramedReleased(target.matchedProof, state)
        if (!verification.ok || !comparison.match) {
          throw new Error(`framed proof changed before decision on ${id}: ` +
            [...verification.errors, ...comparison.mismatches].join(', '))
        }
        store.appendEvent(run.id, 'contention.checked', {
          id, branchId, transport: 'framed',
          edge: state.proof.expectedEdge, observer: state.observerBalance,
        }, { operationId: requestId })
        continue
      }
      const { proof, verification } = await readContentionProof({
        adapter, source: { resources: { vms } }, requireDelivery: false,
      })
      const comparison = compareContentionStates(target.matchedProof, proof)
      if (!verification.ok || !comparison.match) {
        throw new Error(`contention proof changed before decision on ${id}: ` +
          [...verification.errors, ...comparison.mismatches].join(', '))
      }
      store.appendEvent(run.id, 'contention.checked', {
        id, branchId, edge: proof.expectedEdge, observer: proof.observerBalance,
      }, { operationId: requestId })
    }
  }

  async function dispatch(operation) {
    const requestId = operation?.requestId
    const runId = operation?.runId
    const payload = isPlainObject(operation?.payload) ? operation.payload : {}
    const expectedRevision = operation?.expectedRevision
    const type = payload.type
    try {
      if (type === 'capture') {
        const group = sourceGroupFor(runId)
        if (group === null) {
          store.setOperationState(requestId, 'failed', { error: 'source is not provisioned' })
          return
        }
        if (group.workload === 'contention' && group.transport === 'framed') {
          await captureFramedCheckpoint({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
            source: group,
            name: payload.name,
            failAt: captureFailAt,
            onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
            nowMs: monotonicNow,
          })
          return
        }
        if (group.workload === 'contention') {
          await captureContentionCheckpoint({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
            source: group,
            baseline: group.baseline,
            name: payload.name,
            failAt: captureFailAt,
            onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
            nowMs: monotonicNow,
          })
          return
        }
        await captureCheckpoint({
          store: operationStore(requestId),
          adapter,
          runId,
          requestId,
          expectedRevision,
          source: group,
          name: payload.name,
          failAt: captureFailAt,
          onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
          nowMs: monotonicNow,
        })
        return
      }
      if (type === 'fork') {
        const run = store.getRun(runId)
        if (run.workload === 'contention' && run.transport === 'framed') {
          await restoreFramedBranches({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
            checkpointId: payload.checkpointId,
            count: payload.count,
            onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
            nowMs: monotonicNow,
          })
          return
        }
        if (run.workload === 'contention') {
          await restoreContentionBranches({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
            checkpointId: payload.checkpointId,
            count: payload.count,
            onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
            nowMs: monotonicNow,
          })
          return
        }
        await restoreBranches({
          store: operationStore(requestId),
          adapter,
          runId,
          requestId,
          expectedRevision,
          checkpointId: payload.checkpointId,
          count: payload.count,
          onTiming: (kind, ms, meta) => recordTiming(runId, kind, ms, meta),
          nowMs: monotonicNow,
        })
        return
      }
      if (type === 'decision') {
        const run = store.getRun(runId)
        if (run.workload === 'contention') {
          try {
            await checkContentionDecision(run, payload.branchId, requestId)
          } catch (error) {
            store.setOperationState(requestId, 'blocked', { error: messageOf(error) })
            return
          }
          await resolveContentionBranch({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
            branchId: payload.branchId,
            ending: payload.decision,
          })
          return
        }
        await decideBranch({
          store: operationStore(requestId),
          adapter,
          runId,
          requestId,
          expectedRevision,
          branchId: payload.branchId,
          decision: payload.decision,
        })
        return
      }
      if (type === 'reconcile') {
        const run = store.getRun(runId)
        if (run.workload === 'contention' && run.transport === 'framed') {
          await reconcileFramedRun({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
          })
          return
        }
        if (run.workload === 'contention') {
          await reconcileContentionRun({
            store: operationStore(requestId),
            adapter,
            runId,
            requestId,
            expectedRevision,
          })
          return
        }
        await reconcileRun({
          store: operationStore(requestId),
          adapter,
          runId,
          requestId,
          expectedRevision,
        })
        return
      }
      if (type === 'destroy') {
        await destroyRun({
          store: operationStore(requestId),
          adapter,
          runId,
          requestId,
          expectedRevision,
          confirm: payload.confirm,
        })
        if (store.getOperation(requestId).state === 'succeeded') {
          try {
            await recordInventory(runId, 'after')
          } catch {
            // Inventory evidence is best effort and must not fail a clean destroy.
          }
        }
        return
      }
      store.setOperationState(requestId, 'failed', { error: `unknown operation type ${String(type)}` })
    } catch (error) {
      try {
        const current = store.getOperation(requestId)
        if (current.state === 'queued' || current.state === 'running') {
          store.setOperationState(requestId, 'failed', { error: messageOf(error) })
        }
      } catch {}
    }
  }

  return { provisionRun, dispatch, recordTiming, recordInventory, sourceGroupFor }
}
