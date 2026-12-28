// F45 & F46: Recursive execution tree checkpoints and lineage-aware resource GC.
// Uses node:sqlite for durable arbitrary-depth parent-child checkpoint lineage,
// independent per-environment epochs, resource reference counting and safe
// reverse-dependency garbage collection.

import { DatabaseSync } from 'node:sqlite'

const GC_ORDER = { vm: 0, disk: 1, network: 2, point: 3 }

function requireNonEmpty(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`${label} must be a non-empty string`)
  }
  return value.trim()
}

export class LineageConflictError extends Error {
  constructor(message, code = 'lineage-conflict') {
    super(message)
    this.name = 'LineageConflictError'
    this.code = code
  }
}

export function openExecutionTree(dbPath = ':memory:', { now = () => new Date().toISOString() } = {}) {
  const db = new DatabaseSync(dbPath)
  db.exec('PRAGMA foreign_keys = ON;')
  db.exec('PRAGMA journal_mode = WAL;')
  db.exec(`
    CREATE TABLE IF NOT EXISTS environments (
      id TEXT PRIMARY KEY,
      project TEXT NOT NULL,
      parent_checkpoint_id TEXT,
      kind TEXT NOT NULL CHECK (kind IN ('root', 'branch')),
      state TEXT NOT NULL CHECK (state IN ('active', 'destroyed')),
      next_epoch INTEGER NOT NULL DEFAULT 1,
      depth INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      destroyed_at TEXT
    );

    CREATE TABLE IF NOT EXISTS checkpoints (
      id TEXT PRIMARY KEY,
      project TEXT NOT NULL,
      parent_env_id TEXT NOT NULL REFERENCES environments(id),
      name TEXT NOT NULL,
      epoch INTEGER NOT NULL,
      depth INTEGER NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('ready', 'aborted', 'deleted')),
      metadata TEXT NOT NULL DEFAULT '{}',
      created_at TEXT NOT NULL,
      deleted_at TEXT,
      UNIQUE(project, name)
    );

    CREATE TABLE IF NOT EXISTS tree_resources (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL CHECK (kind IN ('vm', 'disk', 'network', 'point')),
      provider_id TEXT NOT NULL,
      owner_env_id TEXT,
      checkpoint_id TEXT,
      lifecycle TEXT NOT NULL CHECK (lifecycle IN ('live', 'gc')),
      logical_bytes INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      deleted_at TEXT
    );

    CREATE TABLE IF NOT EXISTS resource_refs (
      resource_id TEXT NOT NULL REFERENCES tree_resources(id),
      holder_kind TEXT NOT NULL CHECK (holder_kind IN ('env', 'checkpoint')),
      holder_id TEXT NOT NULL,
      PRIMARY KEY (resource_id, holder_kind, holder_id)
    );
  `)

  const stmts = {
    getEnv: db.prepare('SELECT * FROM environments WHERE id = ?'),
    getEnvByProjectRoot: db.prepare("SELECT * FROM environments WHERE project = ? AND kind = 'root'"),
    getCheckpoint: db.prepare('SELECT * FROM checkpoints WHERE id = ?'),
    getCheckpointByName: db.prepare('SELECT * FROM checkpoints WHERE project = ? AND name = ?'),
    getResource: db.prepare('SELECT * FROM tree_resources WHERE id = ?'),
    insertEnv: db.prepare(`
      INSERT INTO environments (id, project, parent_checkpoint_id, kind, state, next_epoch, depth, created_at)
      VALUES (?, ?, ?, ?, 'active', 1, ?, ?)
    `),
    bumpEpoch: db.prepare('UPDATE environments SET next_epoch = next_epoch + 1 WHERE id = ?'),
    destroyEnv: db.prepare("UPDATE environments SET state = 'destroyed', destroyed_at = ? WHERE id = ?"),
    insertCheckpoint: db.prepare(`
      INSERT INTO checkpoints (id, project, parent_env_id, name, epoch, depth, status, metadata, created_at)
      VALUES (?, ?, ?, ?, ?, ?, 'ready', ?, ?)
    `),
    deleteCheckpoint: db.prepare("UPDATE checkpoints SET status = 'deleted', deleted_at = ? WHERE id = ?"),
    insertResource: db.prepare(`
      INSERT INTO tree_resources (id, kind, provider_id, owner_env_id, checkpoint_id, lifecycle, logical_bytes, created_at)
      VALUES (?, ?, ?, ?, ?, 'live', ?, ?)
    `),
    addRef: db.prepare(`
      INSERT OR IGNORE INTO resource_refs (resource_id, holder_kind, holder_id)
      VALUES (?, ?, ?)
    `),
    releaseHolderRefs: db.prepare('DELETE FROM resource_refs WHERE holder_kind = ? AND holder_id = ?'),
    refCount: db.prepare('SELECT COUNT(*) AS cnt FROM resource_refs WHERE resource_id = ?'),
    childEnvsOfCheckpoint: db.prepare(
      "SELECT id FROM environments WHERE parent_checkpoint_id = ? AND state = 'active'",
    ),
    childCheckpointsOfEnv: db.prepare(
      "SELECT id, name FROM checkpoints WHERE parent_env_id = ? AND status = 'ready'",
    ),
    liveResources: db.prepare("SELECT * FROM tree_resources WHERE lifecycle = 'live'"),
    markGc: db.prepare("UPDATE tree_resources SET lifecycle = 'gc', deleted_at = ? WHERE id = ?"),
    projectEnvs: db.prepare('SELECT * FROM environments WHERE project = ? ORDER BY depth, created_at, id'),
    projectCheckpoints: db.prepare('SELECT * FROM checkpoints WHERE project = ? ORDER BY depth, created_at, id'),
    allResources: db.prepare('SELECT * FROM tree_resources ORDER BY created_at, id'),
  }

  function ensureResource(res, ownerEnvId, checkpointId) {
    const id = requireNonEmpty(res.id ?? `${res.kind}:${res.providerId}`, 'resource.id')
    const existing = stmts.getResource.get(id)
    if (!existing) {
      if (!Object.hasOwn(GC_ORDER, res.kind)) {
        throw new TypeError(`unknown resource kind "${res.kind}"`)
      }
      stmts.insertResource.run(
        id,
        res.kind,
        requireNonEmpty(res.providerId, 'resource.providerId'),
        ownerEnvId ?? null,
        checkpointId ?? null,
        Number.isInteger(res.logicalBytes) && res.logicalBytes >= 0 ? res.logicalBytes : 0,
        now(),
      )
    }
    return id
  }

  function initProject(project, { resources = [] } = {}) {
    requireNonEmpty(project, 'project')
    const existing = stmts.getEnvByProjectRoot.get(project)
    if (existing) return { id: existing.id, project, depth: existing.depth, duplicate: true }

    db.exec('BEGIN IMMEDIATE')
    try {
      const ts = now()
      stmts.insertEnv.run(project, project, null, 'root', 0, ts)
      for (const res of resources) {
        const rid = ensureResource(res, project, null)
        stmts.addRef.run(rid, 'env', project)
      }
      db.exec('COMMIT')
      return { id: project, project, depth: 0, duplicate: false }
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }
  }

  function captureCheckpoint(envId, name, { pointResources = [], sharedResourceIds = [], metadata = {} } = {}) {
    requireNonEmpty(envId, 'envId')
    requireNonEmpty(name, 'name')
    const env = stmts.getEnv.get(envId)
    if (!env) throw new Error(`environment "${envId}" not found`)
    if (env.state !== 'active') throw new LineageConflictError(`environment "${envId}" is ${env.state}`)

    db.exec('BEGIN IMMEDIATE')
    try {
      const epoch = env.next_epoch
      stmts.bumpEpoch.run(envId)
      const checkpointId = `${env.project}/${name}`
      const depth = env.depth
      stmts.insertCheckpoint.run(
        checkpointId,
        env.project,
        envId,
        name,
        epoch,
        depth,
        JSON.stringify(metadata ?? {}),
        now(),
      )
      for (const res of pointResources) {
        const rid = ensureResource(res, envId, checkpointId)
        stmts.addRef.run(rid, 'checkpoint', checkpointId)
      }
      for (const rid of sharedResourceIds) {
        if (!stmts.getResource.get(rid)) {
          throw new Error(`shared resource "${rid}" not found`)
        }
        stmts.addRef.run(rid, 'checkpoint', checkpointId)
      }
      db.exec('COMMIT')
      return { id: checkpointId, project: env.project, parentEnvId: envId, name, epoch, depth, status: 'ready' }
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }
  }

  function resolveCheckpoint(ref) {
    return stmts.getCheckpoint.get(ref) ?? db.prepare(
      'SELECT * FROM checkpoints WHERE name = ?',
    ).get(ref) ?? null
  }

  function forkCheckpoint(checkpointRef, { names = null, copies = 1, resourceFactory = null } = {}) {
    requireNonEmpty(checkpointRef, 'checkpointRef')
    const cp = resolveCheckpoint(checkpointRef)
    if (!cp) throw new Error(`checkpoint "${checkpointRef}" not found`)
    if (cp.status !== 'ready') throw new LineageConflictError(`checkpoint "${cp.id}" is ${cp.status}`)

    const branchNames = Array.isArray(names)
      ? names.map(n => requireNonEmpty(n, 'branch name'))
      : Array.from({ length: copies }, (_, i) => `${cp.name}-branch-${i + 1}`)
    if (branchNames.length === 0) throw new TypeError('must fork at least 1 branch')

    // Collect every resource referenced by this checkpoint so every child pins it.
    const cpRefs = db.prepare(
      "SELECT resource_id FROM resource_refs WHERE holder_kind = 'checkpoint' AND holder_id = ?",
    ).all(cp.id).map(r => r.resource_id)

    db.exec('BEGIN IMMEDIATE')
    try {
      const created = []
      for (const name of branchNames) {
        const branchId = `${cp.project}/${name}`
        const depth = cp.depth + 1
        stmts.insertEnv.run(branchId, cp.project, cp.id, 'branch', depth, now())
        for (const rid of cpRefs) {
          stmts.addRef.run(rid, 'env', branchId)
        }
        if (typeof resourceFactory === 'function') {
          for (const res of resourceFactory(name, depth)) {
            const rid = ensureResource(res, branchId, null)
            stmts.addRef.run(rid, 'env', branchId)
          }
        }
        created.push({
          id: branchId,
          project: cp.project,
          name,
          parentCheckpointId: cp.id,
          depth,
          state: 'active',
        })
      }
      db.exec('COMMIT')
      return created
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }
  }

  function destroyEnvironment(envId) {
    const env = stmts.getEnv.get(envId)
    if (!env) throw new Error(`environment "${envId}" not found`)
    if (env.state === 'destroyed') return { id: envId, alreadyDestroyed: true }

    const activeChildCps = stmts.childCheckpointsOfEnv.all(envId)
    if (activeChildCps.length > 0) {
      // Allow destroying an intermediate VM environment cleanly while retaining
      // its child checkpoints (their own resource refs remain pinned!).
      db.exec('BEGIN IMMEDIATE')
      try {
        stmts.destroyEnv.run(now(), envId)
        stmts.releaseHolderRefs.run('env', envId)
        db.exec('COMMIT')
        return {
          id: envId,
          alreadyDestroyed: false,
          retainedCheckpoints: activeChildCps.map(c => c.id),
        }
      } catch (err) {
        db.exec('ROLLBACK')
        throw err
      }
    }

    db.exec('BEGIN IMMEDIATE')
    try {
      stmts.destroyEnv.run(now(), envId)
      stmts.releaseHolderRefs.run('env', envId)
      db.exec('COMMIT')
      return { id: envId, alreadyDestroyed: false, retainedCheckpoints: [] }
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }
  }

  function deleteCheckpoint(checkpointRef) {
    const cp = resolveCheckpoint(checkpointRef)
    if (!cp) throw new Error(`checkpoint "${checkpointRef}" not found`)
    if (cp.status === 'deleted') return { id: cp.id, alreadyDeleted: true }

    const activeChildren = stmts.childEnvsOfCheckpoint.all(cp.id)
    if (activeChildren.length > 0) {
      throw new LineageConflictError(
        `cannot delete checkpoint "${cp.id}": referenced by active environments [${activeChildren.map(e => e.id).join(', ')}]`,
      )
    }

    db.exec('BEGIN IMMEDIATE')
    try {
      stmts.deleteCheckpoint.run(now(), cp.id)
      stmts.releaseHolderRefs.run('checkpoint', cp.id)
      db.exec('COMMIT')
      return { id: cp.id, alreadyDeleted: false }
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }
  }

  function gc({ dryRun = false } = {}) {
    const live = stmts.liveResources.all()
    const reclaimable = []
    for (const row of live) {
      const cnt = stmts.refCount.get(row.id).cnt
      if (cnt === 0) reclaimable.push(row)
    }
    reclaimable.sort((a, b) => (GC_ORDER[a.kind] ?? 99) - (GC_ORDER[b.kind] ?? 99) || a.id.localeCompare(b.id))

    if (!dryRun && reclaimable.length > 0) {
      const ts = now()
      db.exec('BEGIN IMMEDIATE')
      try {
        for (const row of reclaimable) {
          stmts.markGc.run(ts, row.id)
        }
        db.exec('COMMIT')
      } catch (err) {
        db.exec('ROLLBACK')
        throw err
      }
    }

    return {
      dryRun: Boolean(dryRun),
      reclaimed: reclaimable.map(r => ({
        id: r.id,
        kind: r.kind,
        providerId: r.provider_id,
        logicalBytes: r.logical_bytes,
      })),
      reclaimedBytes: reclaimable.reduce((sum, r) => sum + r.logical_bytes, 0),
    }
  }

  function refCounts() {
    const out = {}
    for (const row of stmts.allResources.all()) {
      out[row.id] = {
        kind: row.kind,
        providerId: row.provider_id,
        lifecycle: row.lifecycle,
        refs: stmts.refCount.get(row.id).cnt,
        logicalBytes: row.logical_bytes,
      }
    }
    return out
  }

  function tree(project) {
    requireNonEmpty(project, 'project')
    const envs = stmts.projectEnvs.all(project)
    const cps = stmts.projectCheckpoints.all(project)
    const root = envs.find(e => e.kind === 'root')
    if (!root) throw new Error(`project "${project}" not found`)

    const cpsByEnv = new Map()
    for (const cp of cps) {
      if (!cpsByEnv.has(cp.parent_env_id)) cpsByEnv.set(cp.parent_env_id, [])
      cpsByEnv.get(cp.parent_env_id).push(cp)
    }
    const envsByCp = new Map()
    for (const env of envs) {
      if (!env.parent_checkpoint_id) continue
      if (!envsByCp.has(env.parent_checkpoint_id)) envsByCp.set(env.parent_checkpoint_id, [])
      envsByCp.get(env.parent_checkpoint_id).push(env)
    }

    const buildEnvNode = env => ({
      kind: 'env',
      id: env.id,
      name: env.id === project ? project : env.id.split('/').pop(),
      state: env.state,
      depth: env.depth,
      nextEpoch: env.next_epoch,
      children: (cpsByEnv.get(env.id) ?? []).map(cp => ({
        kind: 'checkpoint',
        id: cp.id,
        name: cp.name,
        epoch: cp.epoch,
        depth: cp.depth,
        status: cp.status,
        children: (envsByCp.get(cp.id) ?? []).map(buildEnvNode),
      })),
    })

    return buildEnvNode(root)
  }

  function formatTree(project) {
    const root = tree(project)
    const lines = []
    const visit = (node, prefix, isLast, isRoot) => {
      const tag = node.kind === 'checkpoint'
        ? `${node.name} [epoch=${node.epoch}, ${node.status}]`
        : `${node.name}${node.state === 'destroyed' ? ' (destroyed)' : ''}`
      if (isRoot) {
        lines.push(tag)
      } else {
        lines.push(`${prefix}${isLast ? '└── ' : '├── '}${tag}`)
      }
      const childPrefix = isRoot ? '' : `${prefix}${isLast ? '    ' : '│   '}`
      node.children.forEach((child, idx) => {
        visit(child, childPrefix, idx === node.children.length - 1, false)
      })
    }
    visit(root, '', true, true)
    return lines.join('\n')
  }

  function cowAmplification(project) {
    const envs = stmts.projectEnvs.all(project).filter(e => e.state === 'active')
    const byDepth = new Map()
    for (const env of envs) {
      const refs = db.prepare(
        "SELECT r.id, r.logical_bytes FROM resource_refs rr JOIN tree_resources r ON r.id = rr.resource_id WHERE rr.holder_kind = 'env' AND rr.holder_id = ?",
      ).all(env.id)
      const entry = byDepth.get(env.depth) ?? {
        depth: env.depth,
        envCount: 0,
        logicalRefBytes: 0,
        uniqueIds: new Set(),
        uniqueBytes: 0,
      }
      entry.envCount += 1
      for (const r of refs) {
        entry.logicalRefBytes += r.logical_bytes
        if (!entry.uniqueIds.has(r.id)) {
          entry.uniqueIds.add(r.id)
          entry.uniqueBytes += r.logical_bytes
        }
      }
      byDepth.set(env.depth, entry)
    }
    return [...byDepth.values()]
      .sort((a, b) => a.depth - b.depth)
      .map(e => ({
        depth: e.depth,
        envCount: e.envCount,
        logicalRefBytes: e.logicalRefBytes,
        uniqueBackingBytes: e.uniqueBytes,
        sharingRatio: e.uniqueBytes > 0 ? Number((e.logicalRefBytes / e.uniqueBytes).toFixed(2)) : null,
      }))
  }

  return {
    initProject,
    captureCheckpoint,
    forkCheckpoint,
    destroyEnvironment,
    deleteCheckpoint,
    gc,
    refCounts,
    tree,
    formatTree,
    cowAmplification,
    close: () => db.close(),
  }
}
