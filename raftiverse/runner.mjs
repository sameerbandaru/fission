// Executable YAML Fault-Tree Runner for Raftiverse (Zero-Restart Kernel VXLAN).
// Turns declarative specs/*.yaml into real multi-VM fault trees on stock Virtax 0.1.21,
// including asymmetric partial partitions, tc netem delay/loss/reorder/corrupt,
// power-cuts, recursive depth-2 branching mid-fault, and delta-debug minimization.

import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import {
  captureMeshCluster,
  createMeshCluster,
  destroyOwned,
  freezeCommand,
  healCommand,
  inspectSockets,
  netemCommand,
  partitionCommand,
  shExec,
  unfreezeCommand,
} from './mesh/vxlan.mjs'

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
      obj[k] = v === '' ? parseNode(indent + 1) : parseScalar(v)
    }
    return obj
  }

  function findColon(s) {
    let quote = null
    for (let i = 0; i < s.length; i++) {
      const ch = s[i]
      if ((ch === '"' || ch === "'") && s[i - 1] !== '\\') quote = quote === ch ? null : (quote ?? ch)
      else if (ch === ':' && !quote && (i === s.length - 1 || /\s/.test(s[i + 1]))) return i
    }
    return -1
  }

  return parseNode(0)
}

export function validateSpec(spec) {
  const errors = []
  if (!spec || typeof spec !== 'object') return { ok: false, errors: ['spec must be a YAML mapping'] }
  if (!spec.engine || typeof spec.engine !== 'string') errors.push('missing engine')
  if (!spec.image || typeof spec.image !== 'string') errors.push('missing image')
  if (!Array.isArray(spec.nodes) || spec.nodes.length < 2) errors.push('nodes must have >= 2 entries')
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
      estimatedPeakVMs: (spec.nodes || []).length * (1 + Math.min(totalBranches, 6)),
    },
  }
}

/** Delta-debugging minimizer: returns shortest subset of fault indices that still triggers predicate. */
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

function resolveEngineFamily(engine) {
  if (engine.startsWith('etcd')) return 'etcd'
  if (engine.startsWith('redis')) return 'redis'
  throw new Error(`Unsupported runner engine "${engine}" (supported: etcd*, redis*)`)
}

const sleep = ms => new Promise(r => setTimeout(r, ms))

async function applyFault(client, group, fault, dl) {
  const t0 = performance.now()
  if (fault.type === 'none') {
    return { type: 'none', ok: true, ms: 0 }
  }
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
      await shExec(client, group.vms[n], `${healCommand()}; tc qdisc del dev vxlan0 root 2>/dev/null || true`)
    }
    return { type: 'heal', nodes: targets, ok: true, ms: Number((performance.now() - t0).toFixed(2)) }
  }
  throw new Error(`Unhandled fault type ${fault.type}`)
}

async function bootEtcd(client, group) {
  const initial = group.nodeNames.map(n => `${n}=http://${group.overlay.ips[n]}:2380`).join(',')
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const cmd = [
      'nohup etcd',
      `--name ${n}`,
      `--data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380`,
      `--initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379`,
      `--advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token rv-runner`,
      `--initial-cluster ${initial}`,
      `--initial-cluster-state new`,
      `--heartbeat-interval 100`,
      `--election-timeout 1000`,
      '>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid',
    ].join(' ')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start etcd failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms[group.nodeNames[0]],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips[group.nodeNames[0]]}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) {
      await shExec(client, group.vms[group.nodeNames[0]],
        `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips[group.nodeNames[0]]}:2379 put seed v0 --command-timeout=5s`, 10)
      return { port: 2380, pidFile: '/tmp/etcd.pid' }
    }
    await sleep(300)
  }
  throw new Error('etcd quorum timeout')
}

async function probeEtcd(client, group, branchName) {
  const alive = group.nodeNames.filter(n => !group.killed.has(n))
  const statuses = []
  let leader = null
  for (const n of alive) {
    const ip = group.overlay.ips[n]
    const r = await shExec(client, group.vms[n],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 endpoint status -w json --command-timeout=3s`, 6)
    if (r.code === 0) {
      try {
        const s = JSON.parse(r.out)[0]?.Status
        statuses.push({ node: n, term: s?.raftTerm, index: s?.raftIndex, leader: s?.leader, member: s?.header?.member_id })
        if (s?.header?.member_id && s?.header?.member_id === s?.leader) leader = n
      } catch {}
    }
  }
  let writeOk = false
  let readVal = ''
  if (leader || alive.length >= 2) {
    const target = leader ?? alive[0]
    const ip = group.overlay.ips[target]
    const pr = await shExec(client, group.vms[target],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 put branch_${branchName} ok --command-timeout=4s`, 8)
    writeOk = pr.code === 0
    if (writeOk) {
      const gr = await shExec(client, group.vms[target],
        `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 get branch_${branchName} --consistency=l --print-value-only --command-timeout=3s`, 6)
      readVal = gr.code === 0 ? gr.out : ''
    }
  }
  const terms = [...new Set(statuses.map(s => s.term).filter(x => x != null))]
  return { healthyNodes: statuses.length, leader, terms, writeOk, readVal, statuses }
}

async function bootRedis(client, group) {
  const primary = group.nodeNames[0]
  const primaryIp = group.overlay.ips[primary]
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const rep = n === primary ? '' : `--replicaof ${primaryIp} 6379`
    const cmd = [
      `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
      `--dir /var/lib/redis --appendonly no --save ""`,
      `--repl-diskless-sync yes --repl-diskless-sync-delay 0`,
      `--pidfile /tmp/redis.pid --loglevel notice`,
      rep,
      `>/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
    ].join(' ')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start redis failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 20000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms[primary], `redis-cli -h ${primaryIp} -p 6379 --raw INFO replication`, 8)
    const online = (r.out.match(/state=online/g) || []).length
    if (r.code === 0 && online === group.nodeNames.length - 1) {
      await shExec(client, group.vms[primary], `redis-cli -h ${primaryIp} -p 6379 --raw SET seed v0`, 8)
      return { port: 6379, pidFile: '/tmp/redis.pid' }
    }
    await sleep(250)
  }
  throw new Error('redis replicas did not come online')
}

async function probeRedis(client, group, branchName) {
  const alive = group.nodeNames.filter(n => !group.killed.has(n))
  const primary = alive.includes(group.nodeNames[0]) ? group.nodeNames[0] : alive[0]
  const pIp = group.overlay.ips[primary]
  if (primary !== group.nodeNames[0]) {
    await shExec(client, group.vms[primary], `redis-cli -h ${pIp} -p 6379 --raw REPLICAOF NO ONE`, 8)
    for (const r of alive.filter(x => x !== primary)) {
      await shExec(client, group.vms[r], `redis-cli -h ${group.overlay.ips[r]} -p 6379 --raw REPLICAOF ${pIp} 6379`, 8)
    }
    await sleep(500)
  }
  const safeName = branchName.replace(/[^a-zA-Z0-9_-]/g, '_')
  const sr = await shExec(client, group.vms[primary],
    `printf 'SET branch_${safeName} ok\\nWAIT 1 700\\n' | redis-cli -h ${pIp} -p 6379 --raw`, 10)
  const lines = sr.out.split('\n').map(s => s.trim()).filter(Boolean)
  const ackedReplicas = Number(lines[lines.length - 1] ?? '0')
  const gr = await shExec(client, group.vms[primary], `redis-cli -h ${pIp} -p 6379 --raw GET branch_${safeName}`, 8)
  return {
    aliveNodes: alive.length,
    primary,
    writeOk: lines[0] === 'OK',
    waitAckedReplicas: Number.isNaN(ackedReplicas) ? 0 : ackedReplicas,
    readVal: gr.out,
  }
}

export async function runSpecLive(specPath, { outPath = null } = {}) {
  const raw = readFileSync(specPath, 'utf8')
  const spec = parseSpecYaml(raw)
  const validation = validateSpec(spec)
  if (!validation.ok) throw new Error(`Invalid spec: ${validation.errors.join('; ')}`)
  const family = resolveEngineFamily(spec.engine)

  const require = createRequire(process.env.FISSION_PKG_JSON ?? '/home/boxd/fission/package.json')
  const { connect } = require('virtax')
  const { snapshot: inventorySnapshot, compareSnapshots } = await import(
    process.env.FISSION_INVENTORY_MJS ?? '/home/boxd/fission/scripts/inventory.mjs'
  )

  const regCred = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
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

  const client = await connect()
  try {
    baseline = await inventorySnapshot(client)
    console.log(`[runner] Booting ${spec.engine} (${spec.nodes.join(',')}) from ${specPath}...`)
    const src = await createMeshCluster(client, {
      runId, label: 'src', nodeNames: spec.nodes, image: spec.image, regCred, owned,
    })
    peakLiveVMs = Math.max(peakLiveVMs, owned.machines.length)
    const meta = family === 'etcd' ? await bootEtcd(client, src) : await bootRedis(client, src)
    const before = {}
    for (const n of spec.nodes) before[n] = await inspectSockets(client, src.vms[n], meta.port, meta.pidFile)

    const { points: rootPts, pauseMs } = await captureMeshCluster(client, src, 'root', { runId, owned })
    console.log(`[runner] Root zero-restart cut captured in ${pauseMs}ms (sockets=${before[spec.nodes[0]].tcpSockets.length})`)

    async function executeBranch(branch, parentPts, depth, labelPrefix) {
      const safeLabel = labelPrefix.replace(/[^a-z0-9]/gi, '').slice(0, 12).toLowerCase()
      const grp = await createMeshCluster(client, {
        runId, label: `${safeLabel}`, nodeNames: spec.nodes, image: spec.image, regCred, points: parentPts, owned,
      })
      peakLiveVMs = Math.max(peakLiveVMs, owned.machines.length)

      const ins = await inspectSockets(client, grp.vms[spec.nodes[0]], meta.port, meta.pidFile)
      const samePid = ins.alive && ins.pid === before[spec.nodes[0]].pid
      const sameTcp = ins.tcpSockets.length > 0 && ins.tcpSockets.some(s => before[spec.nodes[0]].tcpSockets.includes(s))

      const faultLog = []
      for (const f of branch.faults || []) {
        faultLog.push(await applyFault(client, grp, f, dl))
      }
      if (branch.settleMs) await sleep(branch.settleMs)

      const probe = family === 'etcd'
        ? await probeEtcd(client, grp, safeLabel)
        : await probeRedis(client, grp, safeLabel)

      const rec = {
        name: branch.name,
        depth,
        restoreMs: grp.createMs,
        samePid,
        sameTcp,
        faults: faultLog,
        probe,
        assert: branch.assert ?? null,
      }
      results.push(rec)
      console.log(`  [depth ${depth}] ${branch.name}: restore=${grp.createMs}ms samePid=${samePid} sameTcp=${sameTcp} probe=${JSON.stringify(probe)}`)

      // Recursive depth-2+ branching straight from the faulted live cluster!
      if (Array.isArray(branch.children) && branch.children.length > 0) {
        const aliveOnly = spec.nodes.every(n => !grp.killed.has(n))
        if (!aliveOnly) {
          throw new Error(`cannot recursively capture branch ${branch.name} while a VM is stopped`)
        }
        const { points: childPts, pauseMs: childPauseMs } = await captureMeshCluster(client, grp, `${safeLabel}cp`, { runId, owned })
        rec.childCapturePauseMs = childPauseMs
        console.log(`  [depth ${depth}] captured recursive point for ${branch.name} in ${childPauseMs}ms`)
        for (let i = 0; i < branch.children.length; i++) {
          await executeBranch(branch.children[i], childPts, depth + 1, `${safeLabel}c${i}`)
        }
        for (const p of Object.values(childPts)) {
          await client.point.remove(p.id)
          owned.points = owned.points.filter(x => x !== p.id)
        }
      }

      await destroySubset([grp])
    }

    const tTree = performance.now()
    for (let i = 0; i < spec.branches.length; i++) {
      await executeBranch(spec.branches[i], rootPts, 1, `b${i}`)
    }
    const treeMs = Number((performance.now() - tTree).toFixed(2))

    await destroySubset([src])
    for (const p of Object.values(rootPts)) {
      await client.point.remove(p.id)
      owned.points = owned.points.filter(x => x !== p.id)
    }

    const allZeroRestart = results.every(r => r.samePid && r.sameTcp)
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
      maxDepthExecuted: Math.max(...results.map(r => r.depth)),
      branches: results,
      ok: allZeroRestart && results.length === validation.plan.totalBranches,
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      if (outPath) writeFileSync(outPath, JSON.stringify(report, null, 2))
      console.log(`[runner] DONE ok=${report.ok} branches=${report.branches.length} maxDepth=${report.maxDepthExecuted} zeroRestart=${report.allZeroRestart} cleanup=${diff.match} poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
  return report
}
