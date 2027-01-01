// Zero-Restart TCP-Preserving Multi-VM Redis 7 Replication & Split-Brain Proof on Virtax 0.1.21
// Powered by the reusable raftiverse/mesh/vxlan.mjs library (ZERO Redis code changes!).
//
// Proves:
//   1. Unmodified redis-server 7 primary + 2 replicas run over pure Linux kernel VXLAN (10.99.0.{1,2,3}:6379)
//   2. Live SUBSCRIBE pub/sub client socket + replication TCP sockets survive Virtax fork with ZERO RESTART
//      (samePids=true, sameTcpSockets=true, Branch A pub/sub receives live message, source untouched)
//   3. Branch B (async-data-loss): real kernel iptables partitions old primary redis-1 -> client writes
//      CRITICAL=lost-on-failover and receives OK -> redis-2 promoted -> heal & re-attach redis-1 ->
//      unmodified Redis 7 SILENTLY TRUNCATES its ACKed write!
//   4. Branch C (wait-mitigation): exact same partition with Redis `WAIT 1 800` -> returns 0 replicas ACKed,
//      exposing lack of quorum durability BEFORE the client commits to success!
//   5. Branch D (power-cut-primary): real machine.stop(force=true) on redis-1 -> promote redis-2 -> survives!
//   6. Branch E (tc-netem): real kernel tc netem (delay 40ms 10ms loss 5%) -> replication converges!
//   7. 20/20 consecutive zero-restart 3-VM Redis cluster forks (p50/p95/p99, cold vs warm)!
//   8. Guaranteed reverse-dependency cleanup to exact baseline (poolUsed === 0).

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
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
} from '../mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.REDIS_IMAGE ?? '10.45.225.97:5000/raftiverse-redis:v1'
import { getRegistryCredential } from '../config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_REDIS ?? '/home/boxd/raftiverse/evidence-redis-vxlan-live.json'
const NODES = ['redis-1', 'redis-2', 'redis-3']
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

async function rcli(client, group, nid, args) {
  const ip = group.overlay.ips[nid]
  return shExec(client, group.vms[nid], `redis-cli -h ${ip} -p 6379 --raw ${args}`, 10)
}

async function mustRcli(client, group, nid, args) {
  const r = await rcli(client, group, nid, args)
  if (r.code !== 0 || r.out.startsWith('ERR ') || r.err.includes('Could not connect')) {
    throw new Error(`rcli ${group.label}/${nid} "${args}" failed: code=${r.code} out=${r.out} err=${r.err}`)
  }
  return r.out
}

async function mustExec(client, vm, cmd, label) {
  const r = await shExec(client, vm, cmd)
  if (r.code !== 0) throw new Error(`${label} failed (code=${r.code}): out=${r.out} err=${r.err}`)
  return r
}

async function waitForKey(client, group, nid, key, expected, timeoutMs = 8000) {
  const end = Date.now() + timeoutMs
  let last = ''
  while (Date.now() < end) {
    const r = await rcli(client, group, nid, `GET ${key}`)
    last = r.code === 0 ? r.out : `(code=${r.code} err=${r.err})`
    if (last === expected) return last
    await sleep(150)
  }
  return last
}

async function waitForReplicaOnline(client, group, nid, timeoutMs = 10000) {
  const end = Date.now() + timeoutMs
  let last = ''
  while (Date.now() < end) {
    const r = await rcli(client, group, nid, 'INFO replication')
    last = r.out
    if (r.code === 0 && r.out.includes('role:slave') && r.out.includes('master_link_status:up') && !r.out.includes('master_sync_in_progress:1')) {
      return r.out
    }
    await sleep(150)
  }
  throw new Error(`${group.label}/${nid} replica link not up: ${last}`)
}

async function startRedisCluster(client, group) {
  const primaryIp = group.overlay.ips['redis-1']
  for (const nid of NODES) {
    const ip = group.overlay.ips[nid]
    const rep = nid === 'redis-1' ? '' : `--replicaof ${primaryIp} 6379`
    const cmd = [
      `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
      `--dir /var/lib/redis --appendonly no --save ""`,
      `--repl-diskless-sync yes --repl-diskless-sync-delay 0`,
      `--pidfile /tmp/redis.pid --loglevel notice`,
      rep,
      `>/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
    ].join(' ')
    const r = await shExec(client, group.vms[nid], cmd)
    if (r.code !== 0) throw new Error(`start redis failed on ${nid}: ${r.err}`)
  }
  const end = Date.now() + 20000
  while (Date.now() < end) {
    const info = await rcli(client, group, 'redis-1', 'INFO replication')
    const onlineCount = (info.out.match(/state=online/g) || []).length
    if (info.code === 0 && info.out.includes('connected_slaves:2') && onlineCount === 2) return
    await sleep(250)
  }
  const dbg = await rcli(client, group, 'redis-1', 'INFO replication')
  throw new Error(`${group.label} redis replicas did not come online: ${dbg.out}`)
}

async function main() {
  const client = await connect()
  const runId = `rdx-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  let baseline = null
  let report = null
  let cleanupErrors = []

  async function destroySubset(groups) {
    const sub = {
      machines: groups.flatMap(g => Object.values(g.vmIds)),
      disks: groups.flatMap(g => Object.values(g.disks)),
      networks: groups.map(g => g.network),
      points: [],
    }
    const errs = await destroyOwned(client, sub)
    cleanupErrors.push(...errs)
    const ms = new Set(sub.machines), ds = new Set(sub.disks), ns = new Set(sub.networks)
    owned.machines = owned.machines.filter(x => !ms.has(x))
    owned.disks = owned.disks.filter(x => !ds.has(x))
    owned.networks = owned.networks.filter(x => !ns.has(x))
  }

  try {
    baseline = await inventorySnapshot(client)
    console.log('[1/5] Booting unmodified Redis 7 (1 primary + 2 replicas) over reusable kernel VXLAN mesh...')
    const src = await createMeshCluster(client, {
      runId, label: 'src', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, owned,
    })
    const coldMs = src.createMs
    await startRedisCluster(client, src)
    await mustRcli(client, src, 'redis-1', 'SET order v0-initial')
    const srcInitVal = await waitForKey(client, src, 'redis-3', 'order', 'v0-initial', 5000)
    console.log(`  Initial replication verified: src redis-3 GET order="${srcInitVal}"`)

    // Live SUBSCRIBE client holding an open streaming TCP socket to redis-1 BEFORE capture!
    await mustExec(client, src.vms['redis-2'],
      `nohup sh -c 'redis-cli -h ${src.overlay.ips['redis-1']} -p 6379 SUBSCRIBE events > /tmp/sub.log 2>&1' </dev/null & echo $! > /tmp/sub.pid`, 'start subscribe')
    await sleep(300)

    const before = {}
    for (const n of NODES) before[n] = await inspectSockets(client, src.vms[n], 6379, '/tmp/redis.pid')
    console.log(`  BEFORE fork: pids=${NODES.map(n => `${n}:${before[n].pid}`).join(',')} sockets(redis-1)=${before['redis-1'].tcpSockets.length}`)

    // Freeze VXLAN traffic & capture all 3 live Redis VMs in parallel!
    const { points: pts, pauseMs } = await captureMeshCluster(client, src, 'cp', { runId, owned })
    console.log(`  Frozen & captured 3 live Redis VMs in parallel in ${pauseMs}ms (zero TCP close!)`)

    // Fork 5 independent zero-restart Redis universes in parallel (18 live VMs total!)
    const tFork = performance.now()
    const [bDiv, bLoss, bWait, bKill, bNetem] = await Promise.all([
      createMeshCluster(client, { runId, label: 'div', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'loss', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'wait', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'kill', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
      createMeshCluster(client, { runId, label: 'netem', nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned }),
    ])
    const fork5Ms = Number((performance.now() - tFork).toFixed(2))
    console.log(`  Forked 5 zero-restart Redis universes (18 live VMs) in ${fork5Ms}ms`)

    const afterDiv = {}
    for (const n of NODES) afterDiv[n] = await inspectSockets(client, bDiv.vms[n], 6379, '/tmp/redis.pid')
    const samePids = NODES.every(n => afterDiv[n].alive && afterDiv[n].pid === before[n].pid)
    const sameTcpSockets = NODES.every(n => {
      const bSet = new Set(before[n].tcpSockets)
      return afterDiv[n].tcpSockets.length > 0 && afterDiv[n].tcpSockets.some(s => bSet.has(s))
    })
    console.log(`  TCP SURVIVAL: samePids=${samePids} sameTcpSockets=${sameTcpSockets} sockets(redis-1)=${afterDiv['redis-1'].tcpSockets.join(',')}`)

    // [2/5] Branch A: Divergent write + live pre-fork SUBSCRIBE continuity!
    console.log('[2/5] Branch A: divergent write + live pre-fork SUBSCRIBE continuity...')
    await mustRcli(client, bDiv, 'redis-1', 'SET order branch-A-diverged')
    await mustRcli(client, bDiv, 'redis-1', 'PUBLISH events hello-from-branch-A')
    const divVal = await waitForKey(client, bDiv, 'redis-3', 'order', 'branch-A-diverged', 5000)
    const srcVal = await waitForKey(client, src, 'redis-3', 'order', 'v0-initial', 5000)
    await sleep(200)
    const divSub = (await shExec(client, bDiv.vms['redis-2'], 'cat /tmp/sub.log')).out
    const srcSub = (await shExec(client, src.vms['redis-2'], 'cat /tmp/sub.log')).out
    console.log(`  Branch A replica GET=${divVal} subCaught=${divSub.includes('hello-from-branch-A')} | Source GET=${srcVal} subClean=${!srcSub.includes('hello-from-branch-A')}`)

    // [3/5] Branch B: REAL Redis async-replication ACKNOWLEDGED WRITE LOSS on failover!
    console.log('[3/5] Branch B: REAL Redis async-replication acknowledged write loss...')
    await mustExec(client, bLoss.vms['redis-1'], freezeCommand(), 'bLoss freeze redis-1')
    const iptLoss = (await shExec(client, bLoss.vms['redis-1'], 'iptables -S')).out.replace(/\n/g, ' | ')
    console.log(`  bLoss redis-1 iptables: ${iptLoss}`)
    const lostAck = await mustRcli(client, bLoss, 'redis-1', 'SET critical lost-on-failover')
    const beforeDemote = await mustRcli(client, bLoss, 'redis-1', 'GET critical')
    // Promote redis-2, re-point redis-3, write new value on new primary
    await mustRcli(client, bLoss, 'redis-2', 'REPLICAOF NO ONE')
    await mustRcli(client, bLoss, 'redis-3', `REPLICAOF ${bLoss.overlay.ips['redis-2']} 6379`)
    await mustRcli(client, bLoss, 'redis-2', 'SET critical new-primary-wins')
    const r2Val = await mustRcli(client, bLoss, 'redis-2', 'GET critical')
    // Heal old primary & re-attach as replica of new primary redis-2 -> TRUNCATES ACKED WRITE!
    await mustExec(client, bLoss.vms['redis-1'], unfreezeCommand(), 'bLoss unfreeze redis-1')
    await mustRcli(client, bLoss, 'redis-1', `REPLICAOF ${bLoss.overlay.ips['redis-2']} 6379`)
    await waitForReplicaOnline(client, bLoss, 'redis-1', 10000)
    const afterRejoin = await waitForKey(client, bLoss, 'redis-1', 'critical', 'new-primary-wins', 5000)
    const dataLossCaught = (lostAck === 'OK' && beforeDemote === 'lost-on-failover' && afterRejoin === 'new-primary-wins')
    console.log(`  DATA LOSS: writeAck="${lostAck}" before="${beforeDemote}" newPrimary="${r2Val}" afterRejoin="${afterRejoin}" caught=${dataLossCaught}`)

    // [4/5] Branch C: Counterfactual WAIT 1 800 mitigation!
    // NOTE: In Redis, WAIT tracks the last write offset *per client connection*!
    // Sending SET and WAIT on separate redis-cli connections silently returns the old replica count (2).
    // Sending both on the SAME TCP connection exposes the partition immediately (returns 0).
    console.log('[4/5] Branch C: counterfactual WAIT 1 800 prevents silent ACKed write loss...')
    await mustExec(client, bWait.vms['redis-1'], freezeCommand(), 'bWait freeze redis-1')
    const waitIp = bWait.overlay.ips['redis-1']
    const separateWaitOut = (await mustExec(client, bWait.vms['redis-1'],
      `redis-cli -h ${waitIp} -p 6379 --raw SET critical separate-conn-write >/dev/null && redis-cli -h ${waitIp} -p 6379 --raw WAIT 1 800`,
      'bWait separate-conn WAIT')).out.trim()
    const sameConnRes = await mustExec(client, bWait.vms['redis-1'],
      `printf 'SET critical protected-write\\nWAIT 1 800\\n' | redis-cli -h ${waitIp} -p 6379 --raw`,
      'bWait same-conn SET+WAIT')
    const sameConnLines = sameConnRes.out.split('\n').map(s => s.trim()).filter(Boolean)
    const waitReplicas = sameConnLines[sameConnLines.length - 1] ?? ''
    await mustExec(client, bWait.vms['redis-1'], unfreezeCommand(), 'bWait unfreeze redis-1')
    const waitProtected = waitReplicas === '0'
    console.log(`  WAIT 1 800 same-conn="${waitReplicas}" (protected=${waitProtected}) | separate-conn footgun="${separateWaitOut}"`)

    // Branch D: REAL machine.stop(force=true) power-cut on primary!
    const tKill = performance.now()
    await client.machine.stop(bKill.vms['redis-1'], { force: true, wait: true, ...deadline() })
    const killMs = Number((performance.now() - tKill).toFixed(2))
    await mustRcli(client, bKill, 'redis-2', 'REPLICAOF NO ONE')
    await mustRcli(client, bKill, 'redis-3', `REPLICAOF ${bKill.overlay.ips['redis-2']} 6379`)
    await waitForReplicaOnline(client, bKill, 'redis-3', 10000)
    await mustRcli(client, bKill, 'redis-2', 'SET survived power-cut-ok')
    const killVal = await waitForKey(client, bKill, 'redis-3', 'survived', 'power-cut-ok', 5000)
    console.log(`  Power-cut redis-1 (${killMs}ms) -> promoted redis-2 -> replica GET=${killVal}`)

    // Branch E: Real kernel tc netem (delay 40ms 10ms loss 5%) replication convergence!
    for (const n of NODES) await mustExec(client, bNetem.vms[n], netemCommand({ delayMs: 40, jitterMs: 10, lossPct: 5 }), `netem ${n}`)
    const tNetem = performance.now()
    await mustRcli(client, bNetem, 'redis-1', 'SET netem_k converged-under-loss')
    const netemVal = await waitForKey(client, bNetem, 'redis-3', 'netem_k', 'converged-under-loss', 8000)
    const netemMs = Number((performance.now() - tNetem).toFixed(2))
    console.log(`  tc netem replica converged in ${netemMs}ms: ${netemVal}`)

    await destroySubset([bDiv, bLoss, bWait, bKill, bNetem])

    // [5/5] 20/20 CONSECUTIVE ZERO-RESTART REDIS 7 3-VM CLUSTER FORKS!
    console.log('[5/5] 20/20 consecutive zero-restart Redis 7 forks (same PID + live TCP!)...')
    const suite20 = []
    for (let i = 1; i <= 20; i++) {
      const ch = await createMeshCluster(client, {
        runId, label: `z${i}`, nodeNames: NODES, image: IMAGE, regCred: REG_CRED, points: pts, owned,
      })
      const ins = await inspectSockets(client, ch.vms['redis-1'], 6379, '/tmp/redis.pid')
      const ok = ins.alive && ins.pid === before['redis-1'].pid && ins.tcpSockets.length > 0
      suite20.push({ trial: i, ok, restoreMs: ch.createMs, pid: ins.pid, sockets: ins.tcpSockets.length })
      await destroySubset([ch])
      if (i % 5 === 0) console.log(`  zero-restart Redis 20/20 progress: ${i}/20 ok=${suite20.filter(x => x.ok).length}`)
    }
    const r20Stats = statsOf(suite20.map(x => x.restoreMs))
    console.log(`  Redis 20/20 zero-restart=${suite20.filter(x => x.ok).length}/20 | median=${r20Stats.medianMs}ms p95=${r20Stats.p95Ms}ms p99=${r20Stats.p99Ms}ms`)

    await destroySubset([src])
    for (const p of Object.values(pts)) {
      await client.point.remove(p.id)
      owned.points = owned.points.filter(x => x !== p.id)
    }

    const ok = (
      samePids && sameTcpSockets &&
      divVal === 'branch-A-diverged' && srcVal === 'v0-initial' &&
      divSub.includes('hello-from-branch-A') && !srcSub.includes('hello-from-branch-A') &&
      dataLossCaught && waitProtected &&
      killVal === 'power-cut-ok' && netemVal === 'converged-under-loss' &&
      suite20.filter(x => x.ok).length === 20
    )

    report = {
      project: 'Raftiverse-Redis-VXLAN',
      evidenceSource: 'live-virtax',
      engine: 'unmodified redis-server 7 (zero restart, reusable kernel VXLAN mesh + tc netem + iptables)',
      build: baseline.cluster.build,
      image: IMAGE,
      date: new Date().toISOString(),
      runId,
      cold3VmMs: coldMs,
      capturePause3VmMs: pauseMs,
      fork5x3VMsMs: fork5Ms,
      coldVsWarmSpeedup: Number((coldMs / r20Stats.medianMs).toFixed(2)),
      zeroRestartProof: { samePids, sameTcpSockets, before, afterBranchA: afterDiv },
      pubsubContinuity: {
        branchAReceived: divSub.includes('hello-from-branch-A'),
        sourceClean: !srcSub.includes('hello-from-branch-A'),
        branchAReplicaValue: divVal,
        sourceValue: srcVal,
      },
      asyncDataLossBug: {
        writeAckedByPartitionedPrimary: lostAck,
        valueBeforeDemote: beforeDemote,
        valueAfterRejoin: afterRejoin,
        dataLossCaught,
      },
      waitMitigation: {
        command: 'SET + WAIT 1 800 (same TCP connection)',
        replicasAckedUnderPartition: Number(waitReplicas),
        separateConnectionFootgunReturned: Number(separateWaitOut),
        protected: waitProtected,
      },
      powerCutPrimary: { killMs, promotedValue: killVal },
      kernelNetem: { qdisc: 'delay 40ms 10ms loss 5%', convergedMs: netemMs, value: netemVal },
      reliability20x3VMs: {
        passed: suite20.filter(x => x.ok).length,
        total: 20,
        restoreStats: r20Stats,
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
      console.log(`WROTE ${OUT} | ok=${report.ok} | samePids=${report.zeroRestartProof.samePids} | dataLoss=${report.asyncDataLossBug.dataLossCaught} | wait=${report.waitMitigation.protected} | 20/20=${report.reliability20x3VMs.passed} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    } else {
      console.error('REDIS VXLAN FAILED before report', { cleanupErrors, cleanupMatch: diff.match })
    }
    await client.close?.()
  }
}

main().catch(err => {
  console.error(err)
  process.exit(1)
})
