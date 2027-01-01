// Executable YAML Fault-Tree Runner for Raftiverse (Zero-Restart Kernel VXLAN).
// Turns declarative specs/*.yaml into real multi-VM fault trees on stock Virtax,
// including asymmetric partial partitions, tc netem delay/loss/reorder/corrupt,
// power-cuts, recursive depth-2 branching mid-fault, structured `expect:` assertions,
// and delta-debug minimization. Supports etcd*, redis*, and nats*.

import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { performance } from 'node:perf_hooks'
import { getRegistryCredential, loadInventory, loadVirtaxConnect } from './config.mjs'
import { bootEtcd, bootNats, bootRedis, probeEtcd, probeNats, probeRedis, resolveEngineFamily } from './engines/index.mjs'
import {
  assertSafeNodeName,
  captureMeshCluster,
  createMeshCluster,
  destroyOwned,
  freezeCommand,
  healCommand,
  inspectSockets,
  netemCommand,
  partitionCommand,
  shExec,
} from './mesh/vxlan.mjs'

export { resolveEngineFamily }

function parseScalar(raw) {
  const s = raw.trim()
  if (s === '' || s === 'null' || s === '~') return null
  if (s === 'true') return true
  if (s === 'false') return false
  if ((s.startsWith('"') && s.endsWith('"')) || (s.startsWith("'") && s.endsWith("'"))) {
    return s.slice(1, -1)
  }
  if (/^-?\d+(\.\d+)?$/.test(s)) return Number(s)
  if (s.startsWith('{') && s.endsWith('}')) {
    const obj = {}
    const inner = s.slice(1, -1).trim()
    if (!inner) return obj
    for (const part of inner.split(',')) {
      const idx = part.indexOf(':')
      if (idx === -1) throw new Error(`Invalid inline map entry: ${part}`)
      obj[part.slice(0, idx).trim()] = parseScalar(part.slice(idx + 1))
    }
    return obj
  }
  if (s.startsWith('[') && s.endsWith(']')) {
    const inner = s.slice(1, -1).trim()
    return inner ? inner.split(',').map(parseScalar) : []
  }
  return s
}

function stripComment(line) {
  let quote = null
  for (let i = 0; i < line.length; i++) {
    const ch = line[i]
    if ((ch === '"' || ch === "'") && line[i - 1] !== '\\') {
      quote = quote === ch ? null : (quote ?? ch)
    } else if (ch === '#' && !quote && (i === 0 || /\s/.test(line[i - 1]))) {
      return line.slice(0, i)
    }
  }
  return line
}

/** Zero-dependency YAML subset parser supporting nested maps, lists, and inline maps/lists. */
export function parseSpecYaml(text) {
  const lines = text
    .split(/\r?\n/)
    .map(stripComment)
    .filter(l => l.trim().length > 0)
    .map(l => ({ indent: l.search(/\S/), text: l.trim() }))

  let pos = 0

  function findColon(s) {
    let quote = null
    for (let i = 0; i < s.length; i++) {
      const ch = s[i]
      if ((ch === '"' || ch === "'") && s[i - 1] !== '\\') quote = quote === ch ? null : (quote ?? ch)
      else if (ch === ':' && !quote && (i === s.length - 1 || /\s/.test(s[i + 1]))) return i
    }
    return -1
  }

  function parseNode(minIndent) {
    if (pos >= lines.length || lines[pos].indent < minIndent) return null
    if (lines[pos].text.startsWith('- ')) return parseList(lines[pos].indent)
    return parseMap(lines[pos].indent)
  }

  function parseList(indent) {
    const arr = []
    while (pos < lines.length && lines[pos].indent === indent && lines[pos].text.startsWith('- ')) {
      const rest = lines[pos].text.slice(2).trim()
      pos++
      const kvIdx = findColon(rest)
      if (kvIdx !== -1 && !rest.startsWith('{') && !rest.startsWith('[')) {
        const obj = {}
        const k = rest.slice(0, kvIdx).trim()
        const v = rest.slice(kvIdx + 1).trim()
        obj[k] = v === '' ? parseNode(indent + 1) : parseScalar(v)
        while (pos < lines.length && lines[pos].indent > indent) {
          const item = lines[pos]
          const cIdx = findColon(item.text)
          if (cIdx === -1) throw new Error(`Expected key: value at "${item.text}"`)
          const mk = item.text.slice(0, cIdx).trim()
          const mv = item.text.slice(cIdx + 1).trim()
          pos++
          obj[mk] = mv === '' ? parseNode(item.indent + 1) : parseScalar(mv)
        }
        arr.push(obj)
      } else if (rest === '') {
        arr.push(parseNode(indent + 1))
      } else {
        arr.push(parseScalar(rest))
      }
    }
    return arr
  }

  function parseMap(indent) {
    const obj = {}
    while (pos < lines.length && lines[pos].indent === indent && !lines[pos].text.startsWith('- ')) {
      const line = lines[pos].text
      const cIdx = findColon(line)
      if (cIdx === -1) throw new Error(`Expected key: value at "${line}"`)
      const k = line.slice(0, cIdx).trim()
      const v = line.slice(cIdx + 1).trim()
      pos++
      // Only treat key as nested container when value is empty; preserves colons inside unquoted prose values.
      obj[k] = v === '' ? parseNode(indent + 1) : parseScalar(v)
    }
    return obj
  }

  return parseNode(0)
}

export function evaluateExpect(expect, probe) {
  if (!expect || typeof expect !== 'object') return { ok: true, failures: [] }
  const failures = []
  if ('writeOk' in expect && Boolean(probe.writeOk) !== Boolean(expect.writeOk)) {
    failures.push(`writeOk expected=${expect.writeOk} actual=${probe.writeOk}`)
  }
  if ('readVal' in expect && probe.readVal !== expect.readVal) {
    failures.push(`readVal expected=${JSON.stringify(expect.readVal)} actual=${JSON.stringify(probe.readVal)}`)
  }
  if ('minHealthyNodes' in expect && (probe.healthyNodes ?? 0) < expect.minHealthyNodes) {
    failures.push(`healthyNodes expected>=${expect.minHealthyNodes} actual=${probe.healthyNodes}`)
  }
  if ('aliveNodes' in expect && probe.aliveNodes !== expect.aliveNodes) {
    failures.push(`aliveNodes expected=${expect.aliveNodes} actual=${probe.aliveNodes}`)
  }
  if ('waitAckedReplicas' in expect && probe.waitAckedReplicas !== expect.waitAckedReplicas) {
    failures.push(`waitAckedReplicas expected=${expect.waitAckedReplicas} actual=${probe.waitAckedReplicas}`)
  }
  if ('minWaitAckedReplicas' in expect && (probe.waitAckedReplicas ?? 0) < expect.minWaitAckedReplicas) {
    failures.push(`waitAckedReplicas expected>=${expect.minWaitAckedReplicas} actual=${probe.waitAckedReplicas}`)
  }
  return { ok: failures.length === 0, failures }
}

export function validateSpec(spec) {
  const errors = []
  if (!spec || typeof spec !== 'object') return { ok: false, errors: ['spec must be a YAML mapping'] }
  if (!spec.engine || typeof spec.engine !== 'string') errors.push('missing engine')
  else {
    try { resolveEngineFamily(spec.engine) } catch (e) { errors.push(e.message) }
  }
  if (!spec.image || typeof spec.image !== 'string') errors.push('missing image')
  if (!Array.isArray(spec.nodes) || spec.nodes.length < 2) errors.push('nodes must have >= 2 entries')
  else {
    for (const n of spec.nodes) {
      try { assertSafeNodeName(n) } catch (e) { errors.push(e.message) }
    }
  }
  if (!spec.overlay || spec.overlay.type !== 'vxlan') errors.push('overlay.type must be vxlan')
  if (!Array.isArray(spec.branches) || spec.branches.length < 1) errors.push('branches must be non-empty')

  const nodeSet = new Set(spec.nodes || [])
  let totalBranches = 0
  let maxDepth = 0

  function checkBranch(b, depth) {
    totalBranches++
    if (depth > maxDepth) maxDepth = depth
    if (!b || !b.name) errors.push(`depth ${depth} branch missing name`)
    const faults = Array.isArray(b.faults) ? b.faults : []
    for (const f of faults) {
      if (!f || !f.type) {
        errors.push(`branch ${b?.name} has fault without type`)
        continue
      }
      if (!['none', 'isolate', 'asymmetric_partition', 'netem', 'power_cut', 'heal'].includes(f.type)) {
        errors.push(`branch ${b?.name} unknown fault type "${f.type}"`)
      }
      if (f.type === 'asymmetric_partition') {
        if (!nodeSet.has(f.from) || !nodeSet.has(f.to) || f.from === f.to) {
          errors.push(`branch ${b?.name} invalid asymmetric_partition ${f.from}->${f.to}`)
        }
      }
      if ((f.type === 'isolate' || f.type === 'power_cut') && !nodeSet.has(f.node)) {
        errors.push(`branch ${b?.name} unknown node "${f.node}" in ${f.type}`)
      }
      if (f.type === 'netem' && f.nodes) {
        for (const n of f.nodes) if (!nodeSet.has(n)) errors.push(`branch ${b?.name} unknown netem node "${n}"`)
      }
    }
    if (Array.isArray(b.children)) {
      if (depth >= 3) errors.push(`branch ${b?.name} exceeds max depth 3`)
      for (const c of b.children) checkBranch(c, depth + 1)
    }
  }

  for (const b of spec.branches || []) checkBranch(b, 1)
  return {
    ok: errors.length === 0,
    errors,
    plan: {
      engine: spec.engine,
      nodeCount: (spec.nodes || []).length,
      totalBranches,
      maxDepth,
      executionMode: 'sequential-depth-first',
      estimatedPeakVMs: (spec.nodes || []).length * (1 + maxDepth),
    },
  }
}

/** Delta-debugging minimizer: returns shortest subset of faults that still triggers predicate. */
export async function minimizeFaults(faults, predicate) {
  let trials = 0
  async function test(arr) {
    trials++
    return Boolean(await predicate(arr))
  }
  if (!(await test(faults))) return { reproduced: false, trials, minimal: faults }
  let best = [...faults]
  let n = 2
  while (best.length >= 2) {
    const chunk = Math.ceil(best.length / n)
    let reduced = false
    for (let i = 0; i < best.length; i += chunk) {
      const cand = [...best.slice(0, i), ...best.slice(i + chunk)]
      if (cand.length > 0 && await test(cand)) {
        best = cand
        n = Math.max(n - 1, 2)
        reduced = true
        break
      }
    }
    if (!reduced) {
      if (n >= best.length) break
      n = Math.min(best.length, n * 2)
    }
  }
  return { reproduced: true, trials, originalLen: faults.length, minimalLen: best.length, minimal: best }
}

const sleep = ms => new Promise(r => setTimeout(r, ms))

async function applyFault(client, group, fault, dl) {
  const t0 = performance.now()
  if (fault.type === 'none') return { type: 'none', ok: true, ms: 0 }
  if (fault.type === 'isolate') {
    const r = await shExec(client, group.vms[fault.node], freezeCommand())
    if (r.code !== 0) throw new Error(`isolate ${fault.node} failed: ${r.err}`)
    return { type: 'isolate', node: fault.node, ok: true, ms: Number((performance.now() - t0).toFixed(2)) }
  }
  if (fault.type === 'asymmetric_partition') {
    const toIp = group.overlay.ips[fault.to]
    const cmd = partitionCommand({ peerOverlayIp: toIp, symmetric: false })
    const r = await shExec(client, group.vms[fault.from], cmd)
    if (r.code !== 0) throw new Error(`asymmetric_partition ${fault.from}->${fault.to} failed: ${r.err}`)
    return {
      type: 'asymmetric_partition',
      from: fault.from,
      to: fault.to,
      rule: `${fault.from} drops outbound to ${fault.to} (${toIp})`,
      ok: true,
      ms: Number((performance.now() - t0).toFixed(2)),
    }
  }
  if (fault.type === 'netem') {
    const targets = fault.nodes ?? group.nodeNames
    const cmd = netemCommand({
      delayMs: fault.delayMs ?? 0,
      jitterMs: fault.jitterMs ?? 0,
      lossPct: fault.lossPct ?? 0,
      reorderPct: fault.reorderPct ?? 0,
      corruptPct: fault.corruptPct ?? 0,
      duplicatePct: fault.duplicatePct ?? 0,
    })
    for (const n of targets) {
      if (group.killed.has(n)) continue
      const r = await shExec(client, group.vms[n], cmd)
      if (r.code !== 0) throw new Error(`netem on ${n} failed: ${r.err}`)
    }
    return { type: 'netem', nodes: targets, cmd, ok: true, ms: Number((performance.now() - t0).toFixed(2)) }
  }
  if (fault.type === 'power_cut') {
    await client.machine.stop(group.vms[fault.node], { force: true, wait: true, ...dl() })
    group.killed.add(fault.node)
    return { type: 'power_cut', node: fault.node, ok: true, ms: Number((performance.now() - t0).toFixed(2)) }
  }
  if (fault.type === 'heal') {
    const targets = fault.nodes ?? group.nodeNames
    for (const n of targets) {
      if (group.killed.has(n)) continue
      const r = await shExec(client, group.vms[n], `${healCommand()}; tc qdisc del dev vxlan0 root 2>/dev/null || true`)
      if (r.code !== 0) throw new Error(`heal on ${n} failed: ${r.err}`)
    }
    return { type: 'heal', nodes: targets, ok: true, ms: Number((performance.now() - t0).toFixed(2)) }
  }
  throw new Error(`Unhandled fault type ${fault.type}`)
}

export async function runSpecLive(specPath, { outPath = null } = {}) {
  const raw = readFileSync(specPath, 'utf8')
  const spec = parseSpecYaml(raw)
  const validation = validateSpec(spec)
  if (!validation.ok) throw new Error(`Invalid spec: ${validation.errors.join('; ')}`)
  const family = resolveEngineFamily(spec.engine)

  const connect = loadVirtaxConnect()
  const { snapshot: inventorySnapshot, compareSnapshots } = await loadInventory()
  const regCred = getRegistryCredential()

  const runId = `rft-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  const dl = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
  let baseline = null
  let report = null
  const results = []
  let peakLiveVMs = 0

  async function destroySubset(groups) {
    const sub = {
      machines: groups.flatMap(g => Object.values(g.vmIds)),
      disks: groups.flatMap(g => Object.values(g.disks)),
      networks: groups.map(g => g.network),
      points: [],
    }
    cleanupErrors.push(...await destroyOwned(client, sub))
    const ms = new Set(sub.machines), ds = new Set(sub.disks), ns = new Set(sub.networks)
    owned.machines = owned.machines.filter(x => !ms.has(x))
    owned.disks = owned.disks.filter(x => !ds.has(x))
    owned.networks = owned.networks.filter(x => !ns.has(x))
  }

  async function removePoints(pts) {
    if (!pts) return
    const entries = Object.values(pts)
    const settled = await Promise.allSettled(entries.map(p => client.point.remove(p.id)))
    for (let i = 0; i < entries.length; i++) {
      if (settled[i].status === 'fulfilled') {
        owned.points = owned.points.filter(x => x !== entries[i].id)
      } else {
        cleanupErrors.push(`point ${entries[i].id}: ${settled[i].reason?.message ?? settled[i].reason}`)
      }
    }
  }

  const client = await connect()
  try {
    baseline = await inventorySnapshot(client)
    console.log(`[runner] Booting ${spec.engine} (${spec.nodes.join(',')}) from ${specPath}...`)
    const src = await createMeshCluster(client, {
      runId, label: 'src', nodeNames: spec.nodes, image: spec.image, regCred, owned,
    })
    peakLiveVMs = Math.max(peakLiveVMs, owned.machines.length)
    const meta = family === 'etcd'
      ? await bootEtcd(client, src)
      : family === 'redis'
        ? await bootRedis(client, src)
        : await bootNats(client, src)
    const before = {}
    for (const n of spec.nodes) before[n] = await inspectSockets(client, src.vms[n], meta.port, meta.pidFile)

    const { points: rootPts, pauseMs } = await captureMeshCluster(client, src, 'root', { runId, owned })
    console.log(`[runner] Root zero-restart cut captured in ${pauseMs}ms (sockets=${before[spec.nodes[0]].tcpSockets.length})`)

    async function executeBranch(branch, parentPts, depth, labelPrefix) {
      const safeLabel = labelPrefix.replace(/[^a-z0-9]/gi, '').slice(0, 12).toLowerCase()
      const grp = await createMeshCluster(client, {
        runId, label: safeLabel, nodeNames: spec.nodes, image: spec.image, regCred, points: parentPts, owned,
      })
      peakLiveVMs = Math.max(peakLiveVMs, owned.machines.length)
      let childPts = null
      try {
        const ins = await inspectSockets(client, grp.vms[spec.nodes[0]], meta.port, meta.pidFile)
        const samePid = ins.alive && ins.pid === before[spec.nodes[0]].pid
        const sameTcp = ins.tcpSockets.length > 0 && ins.tcpSockets.some(s => before[spec.nodes[0]].tcpSockets.includes(s))

        const faultLog = []
        for (const f of branch.faults || []) faultLog.push(await applyFault(client, grp, f, dl))
        if (branch.settleMs) await sleep(branch.settleMs)

        const probe = family === 'etcd'
          ? await probeEtcd(client, grp, safeLabel)
          : family === 'redis'
            ? await probeRedis(client, grp, safeLabel)
            : await probeNats(client, grp, safeLabel)
        const expectResult = evaluateExpect(branch.expect, probe)

        const rec = {
          name: branch.name,
          depth,
          restoreMs: grp.createMs,
          samePid,
          sameTcp,
          faults: faultLog,
          probe,
          expectOk: expectResult.ok,
          expectFailures: expectResult.failures,
          assert: branch.assert ?? null,
        }
        results.push(rec)
        console.log(`  [depth ${depth}] ${branch.name}: restore=${grp.createMs}ms samePid=${samePid} sameTcp=${sameTcp} expectOk=${expectResult.ok} probe=${JSON.stringify(probe)}`)

        if (Array.isArray(branch.children) && branch.children.length > 0) {
          if (!spec.nodes.every(n => !grp.killed.has(n))) {
            throw new Error(`cannot recursively capture branch ${branch.name} while a VM is stopped`)
          }
          const cap = await captureMeshCluster(client, grp, `${safeLabel}cp`, { runId, owned })
          childPts = cap.points
          rec.childCapturePauseMs = cap.pauseMs
          console.log(`  [depth ${depth}] captured recursive point for ${branch.name} in ${cap.pauseMs}ms`)
          for (let i = 0; i < branch.children.length; i++) {
            await executeBranch(branch.children[i], childPts, depth + 1, `${safeLabel}c${i}`)
          }
        }
      } finally {
        await removePoints(childPts)
        await destroySubset([grp])
      }
    }

    const tTree = performance.now()
    try {
      for (let i = 0; i < spec.branches.length; i++) {
        await executeBranch(spec.branches[i], rootPts, 1, `b${i}`)
      }
    } finally {
      await removePoints(rootPts)
      await destroySubset([src])
    }
    const treeMs = Number((performance.now() - tTree).toFixed(2))

    const allZeroRestart = results.every(r => r.samePid && r.sameTcp)
    const allExpectOk = results.every(r => r.expectOk)
    report = {
      project: 'Raftiverse-YAML-Runner',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      date: new Date().toISOString(),
      runId,
      specPath,
      engine: spec.engine,
      image: spec.image,
      cold3VmMs: src.createMs,
      rootCapturePauseMs: pauseMs,
      totalTreeMs: treeMs,
      peakLiveVMs,
      plan: validation.plan,
      allZeroRestart,
      allExpectOk,
      maxDepthExecuted: Math.max(...results.map(r => r.depth)),
      branches: results,
      ok: allZeroRestart && allExpectOk && results.length === validation.plan.totalBranches,
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    let cleanupSummary = { errors: cleanupErrors, match: null, poolUsedAfter: null }
    if (baseline) {
      const after = await inventorySnapshot(client)
      const diff = compareSnapshots(baseline, after)
      cleanupSummary = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
    }
    if (report) {
      report.cleanup = cleanupSummary
      if (outPath) writeFileSync(outPath, JSON.stringify(report, null, 2))
      console.log(`[runner] DONE ok=${report.ok} branches=${report.branches.length} maxDepth=${report.maxDepthExecuted} zeroRestart=${report.allZeroRestart} expectOk=${report.allExpectOk} cleanup=${cleanupSummary.match} poolAfter=${cleanupSummary.poolUsedAfter}`)
    }
    await client.close?.()
  }
  return report
}
