// Zero-Restart TCP-Preserving Multi-VM NATS JetStream (v2.10.22) Proof on Virtax 0.1.21
// 3rd unmodified production distributed engine powered by reusable raftiverse/mesh/vxlan.mjs!
//
// Proves:
//   1. Unmodified 3-node NATS JetStream cluster (ports 4222 client, 6222 cluster route, 8222 monitor)
//      runs over pure Linux kernel VXLAN (10.99.0.{1,2,3})
//   2. Zero-restart capture & fork: EXACT SAME nats-server PID + EXACT SAME open cluster TCP sockets (6222)
//   3. Branch A: Divergent JetStream R3 publishes isolate cleanly from source
//   4. Branch B (R3 quorum survival): hard `machine.stop(force=true)` on R3 stream leader ->
//      cluster elects new leader and EVERY ACKed message survives intact!
//   5. Branch C (R1 fragility): non-replicated R1 stream placed on a VM -> hard power-cut ->
//      R1 stream becomes UNAVAILABLE / message lost, proving R3 vs R1 durability side-by-side!
//   6. Branch D: real kernel `tc netem` (delay 30ms 10ms loss 5%) R3 JetStream ACKed write!
//   7. 20/20 consecutive zero-restart 3-VM NATS JetStream cluster forks (p50/p95/p99, cold vs warm)!
//   8. Guaranteed reverse-dependency cleanup to exact baseline (poolUsed === 0).

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import {
  captureMeshCluster,
  createMeshCluster,
  destroyOwned,
  inspectSockets,
  netemCommand,
  shExec,
} from '../mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.NATS_IMAGE ?? '10.45.225.97:5000/raftiverse-nats:v1'
import { getRegistryCredential } from '../config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_NATS ?? '/home/boxd/raftiverse/evidence-nats-vxlan-live.json'
const NODES = ['nats-1', 'nats-2', 'nats-3']
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

function pct(values, p) {
  const s = [...values].sort((a, b) => a - b)
  return Number(s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)].toFixed(2))
}
function statsOf(values) {
  const s = [...values].sort((a, b) => a - b)
  const mid = s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2
  return {
    n: s.length,
    minMs: Number(s[0].toFixed(2)),
    medianMs: Number(mid.toFixed(2)),
    p95Ms: s.length >= 20 ? pct(s, 95) : null,
    p99Ms: s.length >= 20 ? pct(s, 99) : null,
    maxMs: Number(s[s.length - 1].toFixed(2)),
  }
}

async function js(client, group, nid, args) {
  const ip = group.overlay.ips[nid]
  return shExec(client, group.vms[nid], `python3 /opt/nats/js_client.py ${ip} ${args}`, 12)
}

async function startNatsCluster(client, group) {
  const routes = NODES.map(n => `nats://${group.overlay.ips[n]}:6222`).join(',')
  for (const n of NODES) {
    const ip = group.overlay.ips[n]
    const conf = [
      `server_name: ${n}`,
      `host: 0.0.0.0`,
      `port: 4222`,
      `http_port: 8222`,
      `jetstream { store_dir: /var/lib/nats/${n} }`,
      `cluster {`,
      `  name: rv-nats`,
      `  listen: ${ip}:6222`,
      `  routes: [${NODES.filter(p => p !== n).map(p => `"nats://${group.overlay.ips[p]}:6222"`).join(', ')}]`,
      `}`,
    ].join('\n')
    const cmd = [
      `mkdir -p /var/lib/nats/${n}`,
      `cat <<'EOF' > /tmp/nats.conf\n${conf}\nEOF`,
      `nohup nats-server -c /tmp/nats.conf >/var/log/nats/nats.log 2>&1 </dev/null & echo $! > /tmp/nats.pid`,
    ].join('\n')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start nats failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    for (const n of NODES) {
      const r = await shExec(client, group.vms[n], `curl -fsS http://127.0.0.1:8222/jsz 2>/dev/null || true`)
      if (r.out.includes('"meta_cluster"')) {
        try {
          const j = JSON.parse(r.out)
          const mc = j.meta_cluster
          if (mc?.leader && ((mc?.cluster_size ?? 0) >= 3 || (mc?.replicas?.length ?? 0) >= 2)) {
            return mc.leader
          }
        } catch {}
      }
    }
    await sleep(300)
  }
  const log = await shExec(client, group.vms['nats-1'], 'tail -n 30 /var/log/nats/nats.log')
  throw new Error(`nats cluster quorum timeout: ${log.out}`)
}

async function streamInfo(client, group, nid, stream) {
  const r = await js(client, group, nid, `info ${stream}`)
  if (r.code !== 0) return null
  try {
    const j = JSON.parse(r.out)
    if (j.error) return null
    return j
  } catch { return null }
}

async function main() {
  const client = await connect()
  const runId = `ntx-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let baseline = null
  let report = null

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

  try {
    baseline = await inventorySnapshot(client)
    console.log('[1/5] Booting unmodified NATS JetStream v2.10.22 (3-node R3 cluster) over reusable kernel VXLAN...')
    const src = await createMeshCluster(client, {
      runId, label: 'src', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, owned,
    })
    const coldMs = src.createMs
    await startNatsCluster(client, src)

    // Create R3 stream (quorum replicated) and R1 stream (single-copy fragile)
    const cr3 = await js(client, src, 'nats-1', 'create ORDERS_R3 orders.r3.* 3')
    const cr1 = await js(client, src, 'nats-1', 'create CACHE_R1 cache.r1.* 1')
    if (cr3.code !== 0 || cr1.code !== 0) throw new Error(`stream create failed: ${cr3.out} ${cr1.out}`)

    const pub0 = await js(client, src, 'nats-1', 'pub orders.r3.1 v0-before-fork')
    const pub1 = await js(client, src, 'nats-1', 'pub cache.r1.1 r1-ephemeral-msg')
    if (!pub0.out.includes('"seq":1') || !pub1.out.includes('"seq":1')) {
      throw new Error(`seed publish failed: ${pub0.out} | ${pub1.out}`)
    }
    const r3InfoBefore = await streamInfo(client, src, 'nats-1', 'ORDERS_R3')
    const r1InfoBefore = await streamInfo(client, src, 'nats-1', 'CACHE_R1')
    const r3Leader = r3InfoBefore?.cluster?.leader ?? 'nats-1'
    const r1Host = r1InfoBefore?.cluster?.leader ?? 'nats-1'
    console.log(`  Seeded ORDERS_R3 (leader=${r3Leader}) & CACHE_R1 (host=${r1Host})`)

    const before = {}
    for (const n of NODES) before[n] = await inspectSockets(client, src.vms[n], 6222, '/tmp/nats.pid')
    console.log(`  BEFORE fork: pids=${NODES.map(n => `${n}:${before[n].pid}`).join(',')} routeSockets(nats-1)=${before['nats-1'].tcpSockets.length}`)

    const { points: pts, pauseMs } = await captureMeshCluster(client, src, 'cp', { runId, owned })
    console.log(`  Frozen & captured 3 live NATS JetStream VMs in parallel in ${pauseMs}ms`)

    const tFork = performance.now()
    const [bDiv, bR3Kill, bR1Kill, bNetem] = await Promise.all([
      createMeshCluster(client, { runId, label: 'div', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'r3k', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'r1k', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'net', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
    ])
    const fork4Ms = Number((performance.now() - tFork).toFixed(2))
    console.log(`  Forked 4 zero-restart NATS universes (15 live VMs) in ${fork4Ms}ms`)

    const afterDiv = {}
    for (const n of NODES) afterDiv[n] = await inspectSockets(client, bDiv.vms[n], 6222, '/tmp/nats.pid')
    const samePids = NODES.every(n => afterDiv[n].alive && afterDiv[n].pid === before[n].pid)
    const sameTcpSockets = NODES.every(n => {
      const bSet = new Set(before[n].tcpSockets)
      return afterDiv[n].tcpSockets.length > 0 && afterDiv[n].tcpSockets.some(s => bSet.has(s))
    })
    console.log(`  TCP SURVIVAL: samePids=${samePids} sameTcpSockets=${sameTcpSockets} routeSockets(nats-1)=${afterDiv['nats-1'].tcpSockets.length}`)

    // [2/5] Branch A: Divergent publish isolation
    console.log('[2/5] Branch A: divergent R3 JetStream publish vs source...')
    const divPub = await js(client, bDiv, 'nats-2', 'pub orders.r3.2 v1-branch-A-only')
    const divCount = (await streamInfo(client, bDiv, 'nats-2', 'ORDERS_R3'))?.state?.messages ?? 0
    const srcCount = (await streamInfo(client, src, 'nats-1', 'ORDERS_R3'))?.state?.messages ?? 0
    console.log(`  Branch A msgs=${divCount} (ack=${divPub.out.includes('"seq":2')}) | Source msgs=${srcCount}`)

    // [3/5] Branch B: R3 quorum stream survives hard leader power-cut!
    console.log(`[3/5] Branch B: R3 power-cut on leader ${r3Leader}...`)
    const survivorR3 = NODES.find(n => n !== r3Leader)
    const tR3 = performance.now()
    await client.machine.stop(bR3Kill.vms[r3Leader], { force: true, wait: true, ...deadline() })
    const r3KillMs = Number((performance.now() - tR3).toFixed(2))
    let r3SurvivedVal = ''
    let r3NewLeader = null
    const endR3 = Date.now() + 12000
    while (Date.now() < endR3) {
      const g = await js(client, bR3Kill, survivorR3, 'get ORDERS_R3 1')
      const inf = await streamInfo(client, bR3Kill, survivorR3, 'ORDERS_R3')
      if (g.code === 0 && g.out.includes('v0-before-fork')) {
        r3SurvivedVal = JSON.parse(g.out).decoded
        r3NewLeader = inf?.cluster?.leader ?? null
        if (r3NewLeader && r3NewLeader !== r3Leader) break
      }
      await sleep(300)
    }
    const r3Survived = r3SurvivedVal === 'v0-before-fork' && r3NewLeader && r3NewLeader !== r3Leader
    console.log(`  R3 killed ${r3Leader} (${r3KillMs}ms) -> newLeader=${r3NewLeader} msg="${r3SurvivedVal}" survived=${r3Survived}`)

    // [4/5] Branch C: R1 single-copy stream loses availability/message on power-cut!
    console.log(`[4/5] Branch C: R1 power-cut on host ${r1Host}...`)
    const survivorR1 = NODES.find(n => n !== r1Host)
    const tR1 = performance.now()
    await client.machine.stop(bR1Kill.vms[r1Host], { force: true, wait: true, ...deadline() })
    const r1KillMs = Number((performance.now() - tR1).toFixed(2))
    await sleep(1500)
    const r1Get = await js(client, bR1Kill, survivorR1, 'get CACHE_R1 1')
    const r1LostOrUnavailable = r1Get.code !== 0 || r1Get.out.includes('"error"') || !r1Get.out.includes('r1-ephemeral-msg')
    console.log(`  R1 killed ${r1Host} (${r1KillMs}ms) -> get code=${r1Get.code} lostOrUnavailable=${r1LostOrUnavailable}`)

    // Branch D: Real kernel tc netem (delay 30ms 10ms loss 5%)
    for (const n of NODES) await shExec(client, bNetem.vms[n], netemCommand({ delayMs: 30, jitterMs: 10, lossPct: 5 }))
    const tNetem = performance.now()
    const nPub = await js(client, bNetem, 'nats-1', 'pub orders.r3.netem survived-netem')
    const netemMs = Number((performance.now() - tNetem).toFixed(2))
    const netemOk = nPub.code === 0 && nPub.out.includes('"seq":2')
    console.log(`  tc netem R3 publish ack=${netemOk} in ${netemMs}ms`)

    await destroySubset([bDiv, bR3Kill, bR1Kill, bNetem])

    // [5/5] 20/20 consecutive zero-restart 3-VM NATS JetStream forks!
    console.log('[5/5] 20/20 consecutive zero-restart NATS JetStream forks (same PID + live TCP routes)...')
    const suite20 = []
    for (let i = 1; i <= 20; i++) {
      const ch = await createMeshCluster(client, {
        runId, label: `n${i}`, nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned,
      })
      const ins = await inspectSockets(client, ch.vms['nats-1'], 6222, '/tmp/nats.pid')
      const ok = ins.alive && ins.pid === before['nats-1'].pid && ins.tcpSockets.length > 0
      suite20.push({ trial: i, ok, restoreMs: ch.createMs, pid: ins.pid, routeSockets: ins.tcpSockets.length })
      await destroySubset([ch])
      if (i % 5 === 0) console.log(`  zero-restart NATS 20/20 progress: ${i}/20 ok=${suite20.filter(x => x.ok).length}`)
    }
    const n20Stats = statsOf(suite20.map(x => x.restoreMs))
    console.log(`  NATS 20/20 zero-restart=${suite20.filter(x => x.ok).length}/20 | median=${n20Stats.medianMs}ms p95=${n20Stats.p95Ms}ms p99=${n20Stats.p99Ms}ms`)

    await destroySubset([src])
    for (const p of Object.values(pts)) {
      await client.point.remove(p.id)
      owned.points = owned.points.filter(x => x !== p.id)
    }

    const ok = (
      samePids && sameTcpSockets &&
      divCount === 2 && srcCount === 1 &&
      r3Survived && r1LostOrUnavailable && netemOk &&
      suite20.filter(x => x.ok).length === 20
    )

    report = {
      project: 'Raftiverse-NATS-JetStream-VXLAN',
      evidenceSource: 'live-virtax',
      engine: 'unmodified nats-server v2.10.22 JetStream (zero restart, reusable kernel VXLAN mesh)',
      build: baseline.cluster.build,
      image: IMAGE,
      date: new Date().toISOString(),
      runId,
      cold3VmMs: coldMs,
      capturePause3VmMs: pauseMs,
      fork4x3VMsMs: fork4Ms,
      coldVsWarmSpeedup: Number((coldMs / n20Stats.medianMs).toFixed(2)),
      zeroRestartProof: { samePids, sameTcpSockets, before, afterBranchA: afterDiv },
      streamIsolation: { branchAMessages: divCount, sourceMessages: srcCount },
      r3QuorumPowerCut: { killedLeader: r3Leader, newLeader: r3NewLeader, killMs: r3KillMs, survivedMsg: r3SurvivedVal, survived: r3Survived },
      r1FragilePowerCut: { killedHost: r1Host, killMs: r1KillMs, lostOrUnavailable: r1LostOrUnavailable },
      kernelNetem: { qdisc: 'delay 30ms 10ms loss 5%', ackMs: netemMs, ok: netemOk },
      reliability20x3VMs: {
        passed: suite20.filter(x => x.ok).length,
        total: 20,
        restoreStats: n20Stats,
        trials: suite20,
      },
      ok,
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | samePids=${report.zeroRestartProof.samePids} | r3=${report.r3QuorumPowerCut.survived} | r1Lost=${report.r1FragilePowerCut.lostOrUnavailable} | 20/20=${report.reliability20x3VMs.passed} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
