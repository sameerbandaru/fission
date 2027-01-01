// Raftiverse live Virtax 0.1.21 campaign runner.
// Non-PostgreSQL multi-VM distributed consensus counterfactual fault-space explorer.
//
// Runs real 4-VM isolated Virtax microVM clusters (switch + node-1 + node-2 + node-3)
// on egress-off private networks using a static Go Raft KV binary with fsync'd WAL,
// a CRC32-framed programmable TCP fault switch, REAL machine.stop(force=true) power cuts,
// REAL cold WAL restarts, held in-flight RPC frames, depth-2 recursive forks, parallel
// multi-universe branching, real MemAvailable CoW telemetry, and clean zero-resource teardown.

import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.RAFTIVERSE_IMAGE ?? '10.45.225.97:5000/raftiverse:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_RAFTIVERSE ?? '/tmp/raftiverse-live-virtax.json'
const ROLES = ['switch', 'node-1', 'node-2', 'node-3']
const NODES = ['node-1', 'node-2', 'node-3']
const MEM_BYTES = 256 * 1024 ** 2
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

function memAvailBytes() {
  try {
    const raw = readFileSync('/proc/meminfo', 'utf8')
    const m = raw.match(/MemAvailable:\s+(\d+)\s+kB/)
    return m ? Number(m[1]) * 1024 : null
  } catch {
    return null
  }
}

async function guestHttp(client, vm, port, path, method = 'GET', body = null, timeout = 15) {
  const code = `
import json, urllib.request, urllib.error, sys
req = urllib.request.Request(
    "http://127.0.0.1:${port}${path}",
    data=${body === null ? 'None' : `json.dumps(json.loads(${JSON.stringify(JSON.stringify(body))})).encode("utf-8")`},
    headers={"Content-Type": "application/json"},
    method=${JSON.stringify(method)},
)
try:
    with urllib.request.urlopen(req, timeout=${Math.max(2, timeout - 2)}) as r:
        print(json.dumps({"code": r.status, "data": json.loads(r.read().decode("utf-8"))}))
except urllib.error.HTTPError as e:
    raw = e.read().decode("utf-8")
    try:
        d = json.loads(raw)
    except Exception:
        d = {"ok": False, "error": raw}
    print(json.dumps({"code": e.code, "data": d}))
`
  const res = await client.machine.exec(vm, ['python3', '-c', code], { timeout })
  if (res.code !== 0) {
    throw new Error(`guestHttp ${path} exec failed (${res.code}): ${Buffer.from(res.errors ?? []).toString().trim()}`)
  }
  const out = Buffer.from(res.output ?? []).toString().trim()
  return JSON.parse(out)
}

async function waitHealth(client, vm, port, timeoutMs = 45000) {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    try {
      const r = await guestHttp(client, vm, port, '/health', 'GET', null, 8)
      if (r.code === 200 && r.data?.ok) return true
    } catch {}
    await sleep(300)
  }
  throw new Error(`health timeout on port ${port}`)
}

async function switchCall(client, group, path, method = 'GET', body = null) {
  return guestHttp(client, group.vms.switch, 8000, path, method, body)
}

async function nodeCall(client, group, nid, path, method = 'GET', body = null) {
  if (group.killed.has(nid)) return { code: 0, data: null }
  return guestHttp(client, group.vms[nid], 8100, path, method, body)
}

async function allNodeStatus(client, group) {
  const out = {}
  for (const nid of NODES) {
    if (group.killed.has(nid)) {
      out[nid] = null
      continue
    }
    try {
      const r = await nodeCall(client, group, nid, '/status')
      out[nid] = r.code === 200 ? r.data.raft : null
    } catch {
      out[nid] = null
    }
  }
  return out
}

async function connectAll(client, group, resume = false) {
  for (const nid of NODES) {
    if (group.killed.has(nid)) continue
    const path = resume ? '/resume' : '/connect'
    const r = await nodeCall(client, group, nid, path, 'POST', { addr: `${group.switchIp}:8001` })
    if (r.code !== 200) throw new Error(`${group.label}/${nid} ${path} failed: ${JSON.stringify(r)}`)
  }
  const end = Date.now() + 10000
  while (Date.now() < end) {
    const st = await switchCall(client, group, '/status')
    const links = st.data?.switch?.links ?? {}
    const expected = NODES.filter(n => !group.killed.has(n))
    if (expected.every(n => links[n]?.connected)) return
    await sleep(150)
  }
  throw new Error(`${group.label} nodes did not connect to switch`)
}

async function elect(client, group, nid, maxTries = 5) {
  for (let i = 0; i < maxTries; i++) {
    await nodeCall(client, group, nid, '/campaign', 'POST', {})
    await sleep(250)
    const r = await nodeCall(client, group, nid, '/status')
    if (r.code === 200 && r.data?.raft?.role === 'leader') return r.data.raft
  }
  throw new Error(`${group.label}/${nid} failed to win election`)
}

async function waitHeld(client, group, count = 1, timeoutMs = 8000) {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    const st = await switchCall(client, group, '/status')
    const held = st.data?.switch?.heldFrames ?? []
    if (held.length >= count) return held
    await sleep(120)
  }
  throw new Error(`${group.label} held frame timeout`)
}

async function sealGroup(client, group, epoch) {
  const t0 = performance.now()
  await switchCall(client, group, '/arm', 'POST', { epoch })
  const nodeReceipts = {}
  for (const nid of NODES) {
    if (group.killed.has(nid)) continue
    const ar = await nodeCall(client, group, nid, '/arm', 'POST', { epoch })
    if (ar.code !== 200) throw new Error(`${group.label}/${nid} arm failed: ${JSON.stringify(ar)}`)
  }
  await sleep(100)
  for (const nid of NODES) {
    if (group.killed.has(nid)) continue
    const sr = await nodeCall(client, group, nid, '/seal', 'POST', { epoch })
    if (sr.code !== 200) throw new Error(`${group.label}/${nid} seal failed: ${JSON.stringify(sr)}`)
    nodeReceipts[nid] = sr.data.receipt
  }
  await sleep(100)
  const swSeal = await switchCall(client, group, '/seal', 'POST', { epoch })
  if (swSeal.code !== 200) throw new Error(`${group.label} switch seal failed: ${JSON.stringify(swSeal)}`)
  return {
    epoch,
    killedNodes: [...group.killed],
    nodeReceipts,
    switchReceipt: swSeal.data,
    heldFrames: swSeal.data.heldFrames ?? [],
    sealMs: Number((performance.now() - t0).toFixed(2)),
  }
}

async function main() {
  const client = await connect()
  const runId = `rv-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  const telemetry = []
  const universes = []
  const cuts = []
  let baseline = null
  let baselineMem = null
  let report = null

  function recordMem(label, snap) {
    const m = memAvailBytes()
    telemetry.push({
      label,
      machines: snap.resources.machines.length,
      disks: snap.resources.disks.length,
      points: snap.resources.points.length,
      poolUsed: snap.cluster.totals.poolUsed,
      virtaxMemUsed: snap.cluster.totals.memoryUsed,
      hostMemAvailable: m,
      hostMemDeltaBytes: (baselineMem !== null && m !== null) ? (baselineMem - m) : null,
    })
  }

  async function createCluster(label, mode, points = null, killed = []) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}
    let switchIp = null
    for (const role of ROLES) {
      const selected = points ? points[role] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) {
        throw new Error(`reused point boot disk for ${role}`)
      }
      owned.disks.push(from.disk)
      disks[role] = from.disk
      const vm = await client.machine.create({
        name: `${runId}-${label}-${role}`,
        from,
        ...(!points && {
          env: {
            RAFTIVERSE_ROLE: role,
            RAFTIVERSE_MODE: mode,
            RAFTIVERSE_PEERS: 'node-1,node-2,node-3',
          },
          memory: MEM_BYTES,
        }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id || net.egress !== false) {
        throw new Error(`isolation violation on ${label}/${role}`)
      }
      if (role === 'switch') switchIp = net.ip
      await waitHealth(client, running, role === 'switch' ? 8000 : 8100)
      vms[role] = running
      vmIds[role] = running.id
    }
    const group = { label, mode, network: network.id, switchIp, vms, vmIds, disks, killed: new Set(killed), createMs: Number((performance.now() - t0).toFixed(2)) }
    if (!points) {
      await connectAll(client, group, false)
    } else {
      await switchCall(client, group, '/resume', 'POST', {})
      await connectAll(client, group, true)
    }
    return group
  }

  async function captureCluster(group, epoch, name) {
    const t0 = performance.now()
    const cut = await sealGroup(client, group, epoch)
    // Capture all 4 live microVMs in parallel!
    const created = await Promise.all(
      ROLES.map(role => client.machine.capture(group.vms[role], { name: `${runId}-${name}-${role}` }))
    )
    const points = {}
    for (let i = 0; i < ROLES.length; i++) {
      owned.points.push(created[i].id)
      points[ROLES[i]] = created[i]
    }
    await Promise.all(
      ROLES.map(async role => {
        const ready = await client.waitForReady(points[role], deadline())
        if (!ready.ready || ready.failed || ready.doubtful) {
          throw new Error(`point ${name}-${role} not ready`)
        }
        points[role] = ready
      })
    )
    cut.captureMs = Number((performance.now() - t0).toFixed(2))
    cut.name = name
    cut.mode = group.mode
    cut.pointIds = Object.fromEntries(ROLES.map(r => [r, points[r].id]))
    cuts.push(cut)
    // Resume source cluster cleanly
    await switchCall(client, group, '/resume', 'POST', {})
    await connectAll(client, group, true)
    return { points, cut }
  }

  async function powerCutNode(group, nid) {
    const t0 = performance.now()
    await client.machine.stop(group.vms[nid], { force: true, wait: true, ...deadline() })
    group.killed.add(nid)
    return Number((performance.now() - t0).toFixed(2))
  }

  async function restartNode(group, nid) {
    const t0 = performance.now()
    await client.machine.start(group.vms[nid], deadline())
    const running = await client.machine.until(group.vms[nid], 'running', deadline())
    group.vms[nid] = running
    await waitHealth(client, running, 8100)
    group.killed.delete(nid)
    const r = await nodeCall(client, group, nid, '/connect', 'POST', { addr: `${group.switchIp}:8001` })
    if (r.code !== 200) throw new Error(`restart connect failed on ${nid}: ${JSON.stringify(r)}`)
    const end = Date.now() + 8000
    while (Date.now() < end) {
      const st = await switchCall(client, group, '/status')
      if (st.data?.switch?.links?.[nid]?.connected) break
      await sleep(120)
    }
    return Number((performance.now() - t0).toFixed(2))
  }

  async function destroyAll(listOfGroups) {
    // Tear down all given groups in reverse dependency order (keep owned synced)
    const mIds = new Set(listOfGroups.flatMap(g => Object.values(g.vmIds)))
    const dIds = new Set(listOfGroups.flatMap(g => Object.values(g.disks)))
    const nIds = new Set(listOfGroups.map(g => g.network))
    for (const id of mIds) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
        owned.machines = owned.machines.filter(x => x !== id)
      } catch (e) { cleanupErrors.push(`vm ${id}: ${e.message}`) }
    }
    for (const id of dIds) {
      try { await client.disk.remove(id); owned.disks = owned.disks.filter(x => x !== id) }
      catch (e) { cleanupErrors.push(`disk ${id}: ${e.message}`) }
    }
    for (const id of nIds) {
      try { await client.network.remove(id); owned.networks = owned.networks.filter(x => x !== id) }
      catch (e) { cleanupErrors.push(`net ${id}: ${e.message}`) }
    }
  }

  async function destroyPoints(pointMap) {
    for (const p of Object.values(pointMap)) {
      try { await client.point.remove(p.id); owned.points = owned.points.filter(x => x !== p.id) }
      catch (e) { cleanupErrors.push(`point ${p.id}: ${e.message}`) }
    }
  }

  try {
    baseline = await inventorySnapshot(client)
    baselineMem = memAvailBytes()
    recordMem('baseline', baseline)

    // =========================================================================
    // CAMPAIGN 1: SAFE 4-VM CLUSTER -> HELD APPENDENTRIESREPLY -> 6 PARALLEL
    //             BRANCHES (28 LIVE VMs SIMULTANEOUSLY!)
    // =========================================================================
    console.log('[1/4] Campaign 1: safe cluster + held in-flight RPC + 6 parallel branches (28 VMs)...')
    const safeSrc = await createCluster('safe-src', 'safe')
    await elect(client, safeSrc, 'node-1')
    await nodeCall(client, safeSrc, 'node-1', '/submit', 'POST', {
      command: { kind: 'set', key: 'x', value: 1, clientId: 'c1', seq: 1, opId: 'w1' }, timeoutMs: 5000,
    })
    await switchCall(client, safeSrc, '/hold', 'POST', {
      match: { type: 'AppendEntriesReply', from: 'node-2', to: 'node-1' }, count: 1,
    })
    await nodeCall(client, safeSrc, 'node-1', '/submit', 'POST', {
      command: { kind: 'incr', key: 'bal', value: 10, clientId: 'c1', seq: 7, opId: 'i1' }, async: true,
    })
    const safeHeld = await waitHeld(client, safeSrc, 1)
    console.log(`  safe held frame: #${safeHeld[0].frameId} ${safeHeld[0].type} ${safeHeld[0].from}->${safeHeld[0].to} len=${safeHeld[0].length} digest=${safeHeld[0].digest}`)

    const { points: safePts, cut: safeCut } = await captureCluster(safeSrc, 1, 'safe-held-cut')
    console.log(`  safe cut sealed in ${safeCut.sealMs}ms, 4 points captured in parallel in ${safeCut.captureMs}ms`)

    const tStorm = performance.now()
    const [bRelease, bRetry, bPartition, bAsym, bDup, bKill] = await Promise.all([
      createCluster('s-rel', 'safe', safePts),
      createCluster('s-ret', 'safe', safePts),
      createCluster('s-prt', 'safe', safePts),
      createCluster('s-asy', 'safe', safePts),
      createCluster('s-dup', 'safe', safePts),
      createCluster('s-kil', 'safe', safePts),
    ])
    const stormMs = Number((performance.now() - tStorm).toFixed(2))
    const stormSnap = await inventorySnapshot(client)
    recordMem('safe-28vm-storm', stormSnap)
    console.log(`  6 parallel 4-VM universes restored (${stormSnap.resources.machines.length} live VMs) in ${stormMs}ms`)

    // Branch 1: release held reply -> clean commit
    {
      const snaps = [{ step: 'cut-held', nodes: await allNodeStatus(client, bRelease) }]
      await switchCall(client, bRelease, '/release', 'POST', { all: true })
      await sleep(300)
      const final = await allNodeStatus(client, bRelease)
      snaps.push({ step: 'released', nodes: final })
      universes.push({
        name: 'safe:held-release-commit', mode: 'safe', scenario: 'held-reply-release',
        restoreMs: bRelease.createMs, cut: safeCut, snapshots: snaps, finalNodes: final,
        ackedOps: final['node-1']?.ackedOps ?? [], history: [],
        trace: (await switchCall(client, bRelease, '/trace')).data.trace,
      })
    }
    // Branch 2: release held reply, then client retries same (clientId, seq) -> dedup!
    {
      await switchCall(client, bRetry, '/release', 'POST', { all: true })
      await sleep(250)
      const r2 = await nodeCall(client, bRetry, 'node-1', '/submit', 'POST', {
        command: { kind: 'incr', key: 'bal', value: 10, clientId: 'c1', seq: 7, opId: 'i1-retry' }, timeoutMs: 3000,
      })
      await sleep(200)
      const final = await allNodeStatus(client, bRetry)
      universes.push({
        name: 'safe:held-drop-retry-dedup', mode: 'safe', scenario: 'held-ack-client-retry',
        restoreMs: bRetry.createMs, cut: safeCut, snapshots: [{ step: 'after-retry', nodes: final }],
        finalNodes: final, ackedOps: final['node-1']?.ackedOps ?? [],
        history: [
          { opId: 'i1', kind: 'incr', key: 'bal', value: 10, ok: false, invokeSeq: 1, returnSeq: 2 },
          { opId: 'i1-retry', kind: 'incr', key: 'bal', value: 10, ok: r2.data.ok, result: r2.data.result, invokeSeq: 3, returnSeq: 4 },
        ],
        trace: (await switchCall(client, bRetry, '/trace')).data.trace,
      })
    }
    // Branch 3: symmetric partition + stale read rejected by ReadIndex
    {
      await switchCall(client, bPartition, '/release', 'POST', { all: true })
      await sleep(250)
      await switchCall(client, bPartition, '/partition', 'POST', { from: 'node-1', to: 'node-2', symmetric: true })
      await switchCall(client, bPartition, '/partition', 'POST', { from: 'node-1', to: 'node-3', symmetric: true })
      await elect(client, bPartition, 'node-2')
      const w2 = await nodeCall(client, bPartition, 'node-2', '/submit', 'POST', {
        command: { kind: 'set', key: 'x', value: 2, clientId: 'c1', seq: 2, opId: 'w2' }, timeoutMs: 3000,
      })
      const r1 = await nodeCall(client, bPartition, 'node-1', '/read', 'POST', { key: 'x', timeoutMs: 500 })
      await switchCall(client, bPartition, '/heal', 'POST', {})
      await nodeCall(client, bPartition, 'node-2', '/heartbeat', 'POST', {})
      await sleep(300)
      const final = await allNodeStatus(client, bPartition)
      universes.push({
        name: 'safe:partition-read-index', mode: 'safe', scenario: 'partition-stale-read',
        restoreMs: bPartition.createMs, cut: safeCut, snapshots: [{ step: 'after-heal', nodes: final }],
        finalNodes: final, ackedOps: final['node-2']?.ackedOps ?? [],
        history: [
          { opId: 'w1', kind: 'set', key: 'x', value: 1, ok: true, result: 1, invokeSeq: 1, returnSeq: 2 },
          { opId: 'w2', kind: 'set', key: 'x', value: 2, ok: w2.data.ok, result: w2.data.result, invokeSeq: 3, returnSeq: 4 },
          { opId: 'r1', kind: 'read', key: 'x', ok: r1.data.ok, result: r1.data.result, invokeSeq: 5, returnSeq: 6 },
        ],
        trace: (await switchCall(client, bPartition, '/trace')).data.trace,
      })
    }
    // Branch 4: asymmetric partition (node-1 -> node-2 dropped, node-2 -> node-1 open)
    {
      await switchCall(client, bAsym, '/release', 'POST', { all: true })
      await sleep(200)
      await switchCall(client, bAsym, '/partition', 'POST', { from: 'node-1', to: 'node-2', symmetric: false })
      await nodeCall(client, bAsym, 'node-1', '/submit', 'POST', {
        command: { kind: 'set', key: 'a', value: 42, clientId: 'c2', seq: 1, opId: 'wa1' }, timeoutMs: 3000,
      })
      await switchCall(client, bAsym, '/heal', 'POST', {})
      await nodeCall(client, bAsym, 'node-1', '/heartbeat', 'POST', {})
      await sleep(250)
      const final = await allNodeStatus(client, bAsym)
      universes.push({
        name: 'safe:asymmetric-partition', mode: 'safe', scenario: 'asymmetric-partition',
        restoreMs: bAsym.createMs, cut: safeCut, snapshots: [{ step: 'after-heal', nodes: final }],
        finalNodes: final, ackedOps: final['node-1']?.ackedOps ?? [], history: [],
        trace: (await switchCall(client, bAsym, '/trace')).data.trace,
      })
    }
    // Branch 5: duplicate stale-term RPC replay after leadership change
    {
      await switchCall(client, bDup, '/release', 'POST', { all: true })
      await sleep(200)
      const tr = (await switchCall(client, bDup, '/trace')).data.trace
      const oldAE = tr.find(e => e.rpcType === 'AppendEntries' && e.frameId)
      await elect(client, bDup, 'node-2')
      if (oldAE) await switchCall(client, bDup, '/duplicate', 'POST', { frameId: oldAE.frameId })
      await sleep(200)
      const final = await allNodeStatus(client, bDup)
      universes.push({
        name: 'safe:stale-rpc-replay', mode: 'safe', scenario: 'duplicate-stale-rpc',
        restoreMs: bDup.createMs, cut: safeCut, snapshots: [{ step: 'after-dup', nodes: final }],
        finalNodes: final, ackedOps: final['node-2']?.ackedOps ?? [], history: [],
        trace: (await switchCall(client, bDup, '/trace')).data.trace,
      })
    }
    // Branch 6: REAL VM power-cut of leader node-1 mid-flight -> node-2 elected!
    {
      const killMs = await powerCutNode(bKill, 'node-1')
      await elect(client, bKill, 'node-2')
      await nodeCall(client, bKill, 'node-2', '/submit', 'POST', {
        command: { kind: 'set', key: 'survive', value: 99, clientId: 'c3', seq: 1, opId: 'ws1' }, timeoutMs: 3000,
      })
      await sleep(200)
      const final = await allNodeStatus(client, bKill)
      universes.push({
        name: 'safe:leader-power-cut', mode: 'safe', scenario: 'real-vm-power-cut',
        restoreMs: bKill.createMs, killMs, cut: safeCut, snapshots: [{ step: 'after-kill', nodes: final }],
        finalNodes: final, ackedOps: final['node-2']?.ackedOps ?? [], history: [],
        trace: (await switchCall(client, bKill, '/trace')).data.trace,
      })
    }

    await destroyAll([bRelease, bRetry, bPartition, bAsym, bDup, bKill, safeSrc])
    await destroyPoints(safePts)
    console.log('  Campaign 1 complete & cleaned.')

    // =========================================================================
    // CAMPAIGN 2: CATCH STALE-LEADER READ (linearizability violation!)
    // =========================================================================
    console.log('[2/4] Campaign 2: stale-read mode -> asymmetric partition linearizability bug...')
    const srSrc = await createCluster('sr-src', 'stale-read')
    await elect(client, srSrc, 'node-1')
    await nodeCall(client, srSrc, 'node-1', '/submit', 'POST', {
      command: { kind: 'set', key: 'x', value: 1, clientId: 'c1', seq: 1, opId: 'w1' }, timeoutMs: 3000,
    })
    const { points: srPts, cut: srCut } = await captureCluster(srSrc, 1, 'sr-cut')
    const srBranch = await createCluster('sr-bug', 'stale-read', srPts)
    await switchCall(client, srBranch, '/partition', 'POST', { from: 'node-1', to: 'node-2', symmetric: true })
    await switchCall(client, srBranch, '/partition', 'POST', { from: 'node-1', to: 'node-3', symmetric: true })
    await elect(client, srBranch, 'node-2')
    const srW2 = await nodeCall(client, srBranch, 'node-2', '/submit', 'POST', {
      command: { kind: 'set', key: 'x', value: 2, clientId: 'c1', seq: 2, opId: 'w2' }, timeoutMs: 3000,
    })
    const srR1 = await nodeCall(client, srBranch, 'node-1', '/read', 'POST', { key: 'x', timeoutMs: 500 })
    await switchCall(client, srBranch, '/heal', 'POST', {})
    await nodeCall(client, srBranch, 'node-2', '/heartbeat', 'POST', {})
    await sleep(250)
    const srFinal = await allNodeStatus(client, srBranch)
    universes.push({
      name: 'stale-read:partition-bug', mode: 'stale-read', scenario: 'partition-stale-read',
      restoreMs: srBranch.createMs, cut: srCut, snapshots: [{ step: 'after-heal', nodes: srFinal }],
      finalNodes: srFinal, ackedOps: srFinal['node-2']?.ackedOps ?? [],
      history: [
        { opId: 'w1', kind: 'set', key: 'x', value: 1, ok: true, result: 1, invokeSeq: 1, returnSeq: 2 },
        { opId: 'w2', kind: 'set', key: 'x', value: 2, ok: srW2.data.ok, result: srW2.data.result, invokeSeq: 3, returnSeq: 4 },
        { opId: 'r1', kind: 'read', key: 'x', ok: srR1.data.ok, result: srR1.data.result, invokeSeq: 5, returnSeq: 6 },
      ],
      trace: (await switchCall(client, srBranch, '/trace')).data.trace,
    })
    await destroyAll([srBranch, srSrc])
    await destroyPoints(srPts)

    // =========================================================================
    // CAMPAIGN 3: CATCH DUPLICATE APPLY (at_most_once violation under held ACK!)
    // =========================================================================
    console.log('[3/4] Campaign 3: no-dedup mode -> held ACK client retry double-apply bug...')
    const ndSrc = await createCluster('nd-src', 'no-dedup')
    await elect(client, ndSrc, 'node-1')
    await switchCall(client, ndSrc, '/hold', 'POST', {
      match: { type: 'AppendEntriesReply', from: 'node-2', to: 'node-1' }, count: 1,
    })
    await nodeCall(client, ndSrc, 'node-1', '/submit', 'POST', {
      command: { kind: 'incr', key: 'bal', value: 10, clientId: 'c1', seq: 7, opId: 'i1' }, async: true,
    })
    await waitHeld(client, ndSrc, 1)
    const { points: ndPts, cut: ndCut } = await captureCluster(ndSrc, 1, 'nd-held-cut')
    const ndBranch = await createCluster('nd-bug', 'no-dedup', ndPts)
    await switchCall(client, ndBranch, '/release', 'POST', { all: true })
    await sleep(250)
    const ndR2 = await nodeCall(client, ndBranch, 'node-1', '/submit', 'POST', {
      command: { kind: 'incr', key: 'bal', value: 10, clientId: 'c1', seq: 7, opId: 'i1-retry' }, timeoutMs: 3000,
    })
    await sleep(200)
    const ndFinal = await allNodeStatus(client, ndBranch)
    universes.push({
      name: 'no-dedup:held-ack-double-apply', mode: 'no-dedup', scenario: 'held-ack-client-retry',
      restoreMs: ndBranch.createMs, cut: ndCut, snapshots: [{ step: 'after-retry', nodes: ndFinal }],
      finalNodes: ndFinal, ackedOps: ndFinal['node-1']?.ackedOps ?? [],
      history: [
        { opId: 'i1', kind: 'incr', key: 'bal', value: 10, ok: false, invokeSeq: 1, returnSeq: 2 },
        { opId: 'i1-retry', kind: 'incr', key: 'bal', value: 10, ok: ndR2.data.ok, result: ndR2.data.result, invokeSeq: 3, returnSeq: 4 },
      ],
      trace: (await switchCall(client, ndBranch, '/trace')).data.trace,
    })
    await destroyAll([ndBranch, ndSrc])
    await destroyPoints(ndPts)

    // =========================================================================
    // CAMPAIGN 4: RAFT §5.4.2 FIGURE 8 — REAL VM POWER-CUTS + DEPTH-2 FORKS!
    //             Compare BOTH figure8 (buggy!) AND safe (immune!)
    // =========================================================================
    console.log('[4/4] Campaign 4: Raft Figure 8 with REAL VM power-cuts + depth-2 recursive forks...')
    for (const mode of ['figure8', 'safe']) {
      const f8 = await createCluster(`f8-${mode}`, mode)
      const snaps = []
      // Term 1: commit x=1 on {n1, n2, n3}
      await elect(client, f8, 'node-1')
      await nodeCall(client, f8, 'node-1', '/submit', 'POST', {
        command: { kind: 'set', key: 'x', value: 1, clientId: 'c1', seq: 1, opId: 'w1' }, timeoutMs: 3000,
      })
      await sleep(200)
      snaps.push({ step: 't1-committed-x1', nodes: await allNodeStatus(client, f8) })

      // Term 2: REAL power-cut node-3, elect node-1, local-only (t2, x=2), REAL power-cut node-1
      await powerCutNode(f8, 'node-3')
      await elect(client, f8, 'node-1')
      await switchCall(client, f8, '/drop', 'POST', { match: { type: 'AppendEntries' }, count: -1 })
      await nodeCall(client, f8, 'node-1', '/submit', 'POST', {
        command: { kind: 'set', key: 'x', value: 2, clientId: 'c1', seq: 2, opId: 'w2' }, async: true,
      })
      await sleep(150)
      snaps.push({ step: 't2-n1-local-x2', nodes: await allNodeStatus(client, f8) })
      await powerCutNode(f8, 'node-1')
      await switchCall(client, f8, '/heal', 'POST', {})

      // Term 3: RESTART node-3 from WAL disk, elect node-3, local-only (t3, x=3), capture pre-crash WAL point, REAL power-cut node-3
      await restartNode(f8, 'node-3')
      await sleep(200)
      await elect(client, f8, 'node-3')
      await switchCall(client, f8, '/drop', 'POST', { match: { type: 'AppendEntries' }, count: -1 })
      await nodeCall(client, f8, 'node-3', '/submit', 'POST', {
        command: { kind: 'set', key: 'x', value: 3, clientId: 'c1', seq: 3, opId: 'w3' }, async: true,
      })
      await sleep(150)
      snaps.push({ step: 't3-n3-local-x3', nodes: await allNodeStatus(client, f8) })
      let n3PreCrashPoint = null
      if (mode === 'figure8') {
        // Seal node-3 cleanly before capturing its Term-3 WAL point so receipts match exact byte-for-byte!
        await sleep(100)
        await nodeCall(client, f8, 'node-3', '/arm', 'POST', { epoch: 1 })
        await sleep(80)
        await nodeCall(client, f8, 'node-3', '/seal', 'POST', { epoch: 1 })
        const rawN3 = await client.machine.capture(f8.vms['node-3'], { name: `${runId}-f8-n3-t3` })
        owned.points.push(rawN3.id)
        n3PreCrashPoint = await client.waitForReady(rawN3, deadline())
      }
      await powerCutNode(f8, 'node-3')
      await switchCall(client, f8, '/heal', 'POST', {})

      // Term 4: RESTART node-1 from WAL disk ([t1, t2]), win election on {n1, n2}, replicate t2 to n2!
      await restartNode(f8, 'node-1')
      await sleep(200)
      await elect(client, f8, 'node-1')
      await sleep(300)
      const n1T4 = (await nodeCall(client, f8, 'node-1', '/status')).data.raft
      snaps.push({ step: 't4-n1-replicated-t2', nodes: await allNodeStatus(client, f8) })
      const acked = n1T4?.ackedOps ?? []
      console.log(`  figure8[${mode}] at term 4: n1.commitIndex=${n1T4?.commitIndex} n1.kv.x=${n1T4?.kv?.x}`)

      if (mode === 'figure8') {
        // Capture live state of {switch, node-1, node-2} at epoch 1 (epoch 2 on node-1/switch since node-3 already used 1)
        const f8Epoch = 2
        await switchCall(client, f8, '/arm', 'POST', { epoch: f8Epoch })
        for (const nid of ['node-1', 'node-2']) {
          await nodeCall(client, f8, nid, '/arm', 'POST', { epoch: f8Epoch })
        }
        await sleep(100)
        const nRecs = {}
        for (const nid of ['node-1', 'node-2']) {
          nRecs[nid] = (await nodeCall(client, f8, nid, '/seal', 'POST', { epoch: f8Epoch })).data.receipt
        }
        await sleep(100)
        const swRec = (await switchCall(client, f8, '/seal', 'POST', { epoch: f8Epoch })).data
        const f8Cut = { epoch: f8Epoch, killedNodes: ['node-3'], nodeReceipts: nRecs, switchReceipt: swRec, heldFrames: swRec.heldFrames ?? [] }
        const pts1 = { 'node-3': n3PreCrashPoint }
        const liveRoles = ['switch', 'node-1', 'node-2']
        const created1 = await Promise.all(
          liveRoles.map(role => client.machine.capture(f8.vms[role], { name: `${runId}-f8-cp1-${role}` }))
        )
        for (let i = 0; i < liveRoles.length; i++) {
          owned.points.push(created1[i].id)
          pts1[liveRoles[i]] = await client.waitForReady(created1[i], deadline())
        }
        await switchCall(client, f8, '/resume', 'POST', {})
        await connectAll(client, f8, true)

        // Branch A (counterfactual fix!): commit a term-4 noop on source -> survives!
        await nodeCall(client, f8, 'node-1', '/noop', 'POST', {})
        await sleep(200)
        const f8NoopFinal = await allNodeStatus(client, f8)
        universes.push({
          name: 'figure8:counterfactual-t4-noop', mode: 'safe', scenario: 'raft-figure-8-mitigated',
          depth: 1, cut: f8Cut,
          snapshots: [...snaps, { step: 't4-noop-committed', nodes: f8NoopFinal }],
          finalNodes: f8NoopFinal, ackedOps: acked, history: [],
          trace: (await switchCall(client, f8, '/trace')).data.trace,
        })

        // Branch B (from cp1 + n3PreCrashPoint!): crash node-1, resume node-3 (WAL [t1, t3]) -> TERM 5 OVERWRITES COMMITTED x=2 WITH x=3!
        const f8Crash = await createCluster('f8-crash', mode, pts1, ['node-3'])
        await powerCutNode(f8Crash, 'node-1')
        f8Crash.killed.delete('node-3')
        const rConn = await nodeCall(client, f8Crash, 'node-3', '/resume', 'POST', { addr: `${f8Crash.switchIp}:8001` })
        if (rConn.code !== 200) throw new Error(`f8-crash node-3 resume failed: ${JSON.stringify(rConn)}`)
        const endC = Date.now() + 8000
        while (Date.now() < endC) {
          const stC = await switchCall(client, f8Crash, '/status')
          if (stC.data?.switch?.links?.['node-3']?.connected) break
          await sleep(120)
        }
        await sleep(200)
        await elect(client, f8Crash, 'node-3')
        await nodeCall(client, f8Crash, 'node-3', '/noop', 'POST', {})
        await sleep(250)
        const f8CrashFinal = await allNodeStatus(client, f8Crash)
        const crashSnaps = [...snaps, { step: 't5-n3-overwrote', nodes: f8CrashFinal }]
        universes.push({
          name: 'figure8:power-cut-overwrite', mode: 'figure8', scenario: 'raft-figure-8-crash-recovery',
          depth: 1, cut: f8Cut, restoreMs: f8Crash.createMs,
          snapshots: crashSnaps, finalNodes: f8CrashFinal, ackedOps: acked, history: [],
          trace: (await switchCall(client, f8Crash, '/trace')).data.trace,
        })

        // Branch C (depth-2 recursive fork!): fork f8Crash2 from same cp1, crash node-1, let node-3 win term 5,
        // capture mid-recovery BEFORE noop commits, then double-crash node-3 and verify recovery!
        const f8D2 = await createCluster('f8-d2', mode, pts1, ['node-3'])
        await powerCutNode(f8D2, 'node-1')
        f8D2.killed.delete('node-3')
        await nodeCall(client, f8D2, 'node-3', '/resume', 'POST', { addr: `${f8D2.switchIp}:8001` })
        await sleep(250)
        await elect(client, f8D2, 'node-3')
        const d2Snaps = [...snaps, { step: 'd2-t5-n3-elected', nodes: await allNodeStatus(client, f8D2) }]
        // Capture node-2 + node-3 + switch at depth-2 (epoch 3!)
        await switchCall(client, f8D2, '/arm', 'POST', { epoch: 3 })
        for (const nid of ['node-2', 'node-3']) await nodeCall(client, f8D2, nid, '/arm', 'POST', { epoch: 3 })
        await sleep(80)
        const d2NRecs = {}
        for (const nid of ['node-2', 'node-3']) d2NRecs[nid] = (await nodeCall(client, f8D2, nid, '/seal', 'POST', { epoch: 3 })).data.receipt
        await sleep(80)
        const d2SwRec = (await switchCall(client, f8D2, '/seal', 'POST', { epoch: 3 })).data
        const d2Cut = { epoch: 3, depth: 2, killedNodes: ['node-1'], nodeReceipts: d2NRecs, switchReceipt: d2SwRec, heldFrames: d2SwRec.heldFrames ?? [] }
        await switchCall(client, f8D2, '/resume', 'POST', {})
        await connectAll(client, f8D2, true)
        await nodeCall(client, f8D2, 'node-3', '/noop', 'POST', {})
        await sleep(200)
        // Double crash: power-cut node-3 too, then restart from WAL disk!
        await powerCutNode(f8D2, 'node-3')
        await restartNode(f8D2, 'node-3')
        await sleep(200)
        const d2Final = await allNodeStatus(client, f8D2)
        d2Snaps.push({ step: 'd2-double-crash-recovered', nodes: d2Final })
        universes.push({
          name: 'figure8:depth2-crash-recovery', mode: 'figure8', scenario: 'depth2-crash-during-recovery',
          depth: 2, cut: d2Cut, restoreMs: f8D2.createMs,
          snapshots: d2Snaps, finalNodes: d2Final, ackedOps: acked, history: [],
          trace: (await switchCall(client, f8D2, '/trace')).data.trace,
        })

        await destroyAll([f8D2, f8Crash, f8])
        await destroyPoints(pts1)
      } else {
        // Mode SAFE: same crash & restart -> n1 never committed t2 in term 4, so 0 violations!
        await powerCutNode(f8, 'node-1')
        await restartNode(f8, 'node-3')
        await sleep(200)
        await elect(client, f8, 'node-3')
        await nodeCall(client, f8, 'node-3', '/noop', 'POST', {})
        await sleep(250)
        const safeFinal = await allNodeStatus(client, f8)
        snaps.push({ step: 't5-n3-safe-commit', nodes: safeFinal })
        universes.push({
          name: 'figure8:safe-mode-immune', mode: 'safe', scenario: 'raft-figure-8-crash-recovery',
          depth: 1, snapshots: snaps, finalNodes: safeFinal, ackedOps: acked, history: [],
          trace: (await switchCall(client, f8, '/trace')).data.trace,
        })
        await destroyAll([f8])
      }
    }

    report = {
      project: 'Raftiverse',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      image: IMAGE,
      date: new Date().toISOString(),
      runId,
      peakLiveVMs: Math.max(...telemetry.map(t => t.machines)),
      parallelStorm6x4VMs: { branches: 6, vms: 24, totalMs: stormMs },
      telemetry,
      cuts,
      universes,
    }
  } finally {
    // Guaranteed reverse-dependency cleanup of any remaining owned resources
    for (const id of [...owned.machines]) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
      } catch (e) { cleanupErrors.push(`final vm ${id}: ${e.message}`) }
    }
    for (const id of [...owned.disks]) {
      try { await client.disk.remove(id) } catch (e) { cleanupErrors.push(`final disk ${id}: ${e.message}`) }
    }
    for (const id of [...owned.networks]) {
      try { await client.network.remove(id) } catch (e) { cleanupErrors.push(`final net ${id}: ${e.message}`) }
    }
    for (const id of [...owned.points]) {
      try { await client.point.remove(id) } catch (e) { cleanupErrors.push(`final point ${id}: ${e.message}`) }
    }
    const after = await inventorySnapshot(client)
    recordMem('after-cleanup', after)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, diff, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | peakVMs=${report.peakLiveVMs} | cleanupMatch=${diff.match} | poolAfter=${after.cluster.totals.poolUsed} | errors=${cleanupErrors.length}`)
    } else {
      console.error('FAILED before report', { cleanupErrors, cleanupMatch: diff.match })
    }
    await client.close?.()
  }
}

main().catch(err => {
  console.error(err)
  process.exit(1)
})
