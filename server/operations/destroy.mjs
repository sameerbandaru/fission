import { NotFoundError } from '../store/store.mjs'
import { previewCleanup } from './reconcile.mjs'

const KIND_RANK = { vm: 0, disk: 1, network: 2, point: 3 }
const KINDS = ['vm', 'disk', 'network', 'point']
const INVENTORY_KEY = { vm: 'machines', disk: 'disks', network: 'networks', point: 'points' }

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

export class DestroyError extends Error {
  constructor(message, { providerIds = [], unresolved = [], cause } = {}) {
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'DestroyError'
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    const inherited = cause !== null && typeof cause === 'object' && Array.isArray(cause.providerIds)
      ? cause.providerIds
      : []
    this.providerIds = dedupeIds(ids, inherited)
    this.unresolved = Array.isArray(unresolved) ? [...unresolved] : []
    this.cause = cause
  }
}

// Pure reverse-dependency removal order. A node is ready once nothing still
// remaining depends on it; ready nodes are taken by kind rank (VMs before disks
// before networks before points), then later-created (higher input index) first.
export function teardownOrder(owned) {
  if (!Array.isArray(owned)) throw new Error('owned must be an array')
  const items = owned.map((entry, index) => ({
    entry,
    index,
    id: entry?.id,
    kind: entry?.kind,
    dependencies: Array.isArray(entry?.dependencies) ? entry.dependencies : [],
  }))
  const remaining = new Set(items)
  const order = []
  while (remaining.size > 0) {
    const pool = [...remaining]
    const ready = pool.filter(item => !pool.some(other =>
      other !== item && other.dependencies.includes(item.id)))
    if (ready.length === 0) {
      for (const item of pool.sort((a, b) => b.index - a.index)) order.push(item.entry)
      break
    }
    ready.sort((a, b) => {
      const rankA = KIND_RANK[a.kind] ?? 4
      const rankB = KIND_RANK[b.kind] ?? 4
      if (rankA !== rankB) return rankA - rankB
      return b.index - a.index
    })
    for (const chosen of ready) {
      remaining.delete(chosen)
      order.push(chosen.entry)
    }
  }
  return order
}

export async function destroyRun({ store, adapter, runId, requestId, expectedRevision, confirm }) {
  requireObject(store, 'store')
  requireObject(adapter, 'adapter')
  requireString(runId, 'runId')
  requireString(requestId, 'requestId')
  if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
    throw new Error('expectedRevision must be an integer >= 0')
  }
  requireString(confirm, 'confirm')

  // Persist the command intent first; validateCommand rejects a confirm that
  // does not exactly match runId before any state change.
  const accepted = store.submitCommand({ requestId, runId, expectedRevision, type: 'destroy', confirm })
  if (accepted.duplicate) {
    return { duplicate: true, operation: accepted.operation, run: accepted.run }
  }
  store.setOperationState(requestId, 'running')

  const preview = await previewCleanup({ store, adapter, runId })
  if (!preview.ok) {
    const message = `destroy blocked: inventory read failed: ${preview.error}`
    store.setOperationState(requestId, 'blocked', { error: message })
    throw new DestroyError(message, { providerIds: preview.providerIds, unresolved: [] })
  }

  const owned = preview.owned
  const order = teardownOrder(owned)
  const liveSets = { vm: new Set(), disk: new Set(), network: new Set(), point: new Set() }
  for (const entry of owned) {
    if (entry.present && liveSets[entry.kind] !== undefined) liveSets[entry.kind].add(entry.id)
  }

  const removed = []
  const alreadyMissing = []
  const failureReasons = new Map()
  const keyOf = (kind, id) => `${kind}\u0000${id}`

  const markRemoved = (kind, id) => {
    try {
      store.setResourceLifecycle(kind, id, 'removed')
    } catch (error) {
      if (!(error instanceof NotFoundError)) throw error
    }
  }

  const removers = {
    vm: id => adapter.removeMachine(id),
    disk: id => adapter.removeDisk(id),
    network: id => adapter.removeNetwork(id),
    point: id => adapter.removePoint(id),
  }

  for (const entry of order) {
    const { kind, id } = entry
    const set = liveSets[kind]
    if (set === undefined) {
      failureReasons.set(keyOf(kind, id), `unsupported resource kind ${String(kind)}`)
      continue
    }
    if (!set.has(id)) {
      alreadyMissing.push({ kind, id })
      markRemoved(kind, id)
      continue
    }
    try {
      await removers[kind](id)
      set.delete(id)
      markRemoved(kind, id)
      removed.push({ kind, id })
    } catch (error) {
      failureReasons.set(keyOf(kind, id), messageOf(error))
    }
  }

  let finalInventory
  try {
    finalInventory = await adapter.inventory()
  } catch (error) {
    const message = messageOf(error)
    const unresolvedMap = new Map()
    for (const entry of owned) {
      if (!liveSets[entry.kind]?.has(entry.id)) continue
      const key = keyOf(entry.kind, entry.id)
      const reason = failureReasons.get(key) ?? `inventory verification failed: ${message}`
      unresolvedMap.set(key, { kind: entry.kind, id: entry.id, reason })
    }
    const unresolved = [...unresolvedMap.values()]
    const errorText = unresolved.length === 0
      ? null
      : `unresolved resources: ${unresolved.map(item => `${item.kind}/${item.id}`).join(', ')}`
    store.setOperationState(requestId, unresolved.length === 0 ? 'succeeded' : 'failed', { error: errorText })
    return {
      duplicate: false,
      removed,
      alreadyMissing,
      unresolved,
      foreign: null,
      inventory: { ok: false, error: message },
      operation: store.getOperation(requestId),
    }
  }

  const finalSets = inventorySets(finalInventory)
  const ownedIds = { vm: new Set(), disk: new Set(), network: new Set(), point: new Set() }
  for (const entry of owned) {
    if (ownedIds[entry.kind] !== undefined) ownedIds[entry.kind].add(entry.id)
  }
  const unresolvedMap = new Map()
  for (const entry of owned) {
    if (!finalSets[entry.kind]?.has(entry.id)) continue
    const key = keyOf(entry.kind, entry.id)
    const reason = failureReasons.get(key) ?? 'still present in inventory'
    unresolvedMap.set(key, { kind: entry.kind, id: entry.id, reason })
  }
  const unresolved = [...unresolvedMap.values()]
  const foreign = { machines: [], disks: [], networks: [], points: [] }
  for (const kind of KINDS) {
    for (const id of finalSets[kind]) {
      if (!ownedIds[kind].has(id)) foreign[INVENTORY_KEY[kind]].push(id)
    }
  }
  const remaining = {
    machines: [...finalSets.vm],
    disks: [...finalSets.disk],
    networks: [...finalSets.network],
    points: [...finalSets.point],
  }
  const errorText = unresolved.length === 0
    ? null
    : `unresolved resources: ${unresolved.map(item => `${item.kind}/${item.id}`).join(', ')}`
  store.setOperationState(requestId, unresolved.length === 0 ? 'succeeded' : 'failed', { error: errorText })

  return {
    duplicate: false,
    removed,
    alreadyMissing,
    unresolved,
    foreign,
    inventory: { ok: true, remaining },
    operation: store.getOperation(requestId),
  }
}
