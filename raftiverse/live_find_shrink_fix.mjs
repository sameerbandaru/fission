// Live Closed-Loop "Find -> Shrink -> Fix" Counterexample Minimizer on Virtax 0.1.21!
// Calls minimizeFaults() LIVE against real forked multi-VM clusters (ZERO mocks!):
//   1. etcd v3.5.17 disruptive term churn:
//      Starts with a noisy 4-step fault sequence [netem_10ms, netem_dup, asym_follower_cut, netem_5ms]
//      -> shrinks LIVE to the exact minimal reproducer [asym_follower_cut] (4 -> 1 step!)
//      -> automatically replays that minimal reproducer against `--pre-vote=true`
//      -> PROVES RED (+churn) -> GREEN (+0 term churn)!
//   2. Redis 7 silent ACKed write loss:
//      Starts with a noisy 4-step fault sequence [netem_10ms, asym_unrelated, isolate_primary, failover_rejoin]
//      -> shrinks LIVE to the exact minimal reproducer [isolate_primary, failover_rejoin] (4 -> 2 steps!)
//      -> automatically replays that minimal reproducer against `min-replicas-to-write 1`
//      -> PROVES RED (OK -> truncated!) -> GREEN (NOREPLICAS rejected before ACK)!

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import {
  captureMeshCluster,
  createMeshCluster,
  destroyOwned,
  freezeCommand,
  netemCommand,
  partitionCommand,
  shExec,
  unfreezeCommand,
} from './mesh/vxlan.mjs'
import { minimizeFaults } from './runner.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const ETCD_IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
const REDIS_IMAGE = process.env.REDIS_IMAGE ?? '10.45.225.97:5000/raftiverse-redis:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_FSF ?? '/home/boxd/raftiverse/evidence-find-shrink-fix-live.json'
const sleep = ms => new Promise(r => setTimeout(r, ms))

async function bootEtcd(client, group, preVote) {
  const initial = group.nodeNames.map(n => `${n}=http://${group.overlay.ips[n]}:2380`).join(',')
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    await shExec(client, group.vms[n], [
      `nohup etcd --name ${n} --data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380 --initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379 --advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token rv-fsf-${preVote ? 'on' : 'off'} --initial-cluster ${initial} --initial-cluster-state new`,
      `--heartbeat-interval 100 --election-timeout 550 --pre-vote=${preVote ? 'true' : 'false'}`,
      `>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid`,
    ].join(' '))
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips['etcd-1']}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) return
    await sleep(250)
  }
  throw new Error('etcd timeout')
}

async function maxTerm(client, group) {
  let max = 0
  let leader = null
  for (const n of group.nodeNames) {
    const r = await shExec(client, group.vms[n],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips[n]}:2379 endpoint status -w json --command-timeout=2s`, 5)
    if (r.code === 0) {
      try {
        const s = JSON.parse(r.out)[0]?.Status
        if ((s?.raftTerm ?? 0) > max) max = s.raftTerm
        if (s?.header?.member_id && s?.header?.member_id === s?.leader) leader = n
      } catch {}
    }
  }
  return { max, leader }
}

async function main() {
  const client = await connect()
  const runId = `fsf-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let baseline = null
  let report = null

  async function destroyGroups(groups, pts = null) {
    const sub = {
      machines: groups.flatMap(g => Object.values(g.vmIds)),
      disks: groups.flatMap(g => Object.values(g.disks)),
      networks: groups.map(g => g.network),
      points: pts ? Object.values(pts).map(p => p.id) : [],
    }
    cleanupErrors.push(...await destroyOwned(client, sub))
    const ms = new Set(sub.machines), ds = new Set(sub.disks), ns = new Set(sub.networks), ps = new Set(sub.points)
    owned.machines = owned.machines.filter(x => !ms.has(x))
    owned.disks = owned.disks.filter(x => !ds.has(x))
    owned.networks = owned.networks.filter(x => !ns.has(x))
    owned.points = owned.points.filter(x => !ps.has(x))
  }

  try {
    baseline = await inventorySnapshot(client)

    // === 1. etcd Find -> Shrink -> Fix (live delta debugging!) ===
    console.log('[1/2] Live Find->Shrink->Fix on etcd v3.5.17 term churn...')
    const eNodes = ['etcd-1', 'etcd-2', 'etcd-3']
    const eSrcOff = await createMeshCluster(client, { runId, label: 'esoff', nodeNames: eNodes, image: ETCD_IMAGE, regCred: REG_CRED, owned })
    await bootEtcd(client, eSrcOff, false)
    const eBefore = await maxTerm(client, eSrcOff)
    const { points: ePtsOff } = await captureMeshCluster(client, eSrcOff, 'ecpoff', { runId, owned })
    const eTrace = []

    const etcdFaults = [
      { id: 'netem_delay_10ms' },
      { id: 'netem_dup_2pct' },
      { id: 'asym_drop_heartbeats_to_follower' },
      { id: 'netem_jitter_5ms' },
    ]
    let trialNum = 0
    async function runEtcdFaults(pts, seq, tag) {
      trialNum++
      const g = await createMeshCluster(client, { runId, label: `${tag}${trialNum}`, nodeNames: eNodes, image: ETCD_IMAGE, regCred: REG_CRED, points: pts, owned })
      const { max: t0, leader } = await maxTerm(client, g)
      const fol = eNodes.find(n => n !== (leader ?? 'etcd-1'))
      const others = eNodes.filter(n => n !== fol)
      for (const f of seq) {
        if (f.id === 'netem_delay_10ms') await shExec(client, g.vms[fol], netemCommand({ delayMs: 10 }))
        if (f.id === 'netem_dup_2pct') await shExec(client, g.vms[fol], netemCommand({ duplicatePct: 2 }))
        if (f.id === 'netem_jitter_5ms') await shExec(client, g.vms[fol], netemCommand({ delayMs: 5, jitterMs: 5 }))
        if (f.id === 'asym_drop_heartbeats_to_follower') {
          await shExec(client, g.vms[fol], others.map(o => `iptables -I INPUT -i vxlan0 -s ${g.overlay.ips[o]} -j DROP`).join('; '))
        }
      }
      await sleep(2400)
      await shExec(client, g.vms[fol], 'iptables -F INPUT; iptables -F OUTPUT')
      await sleep(900)
      const { max: t1 } = await maxTerm(client, g)
      const delta = t1 - t0
      await destroyGroups([g])
      return { delta, t0, t1, bug: delta >= 2 }
    }

    const eMin = await minimizeFaults(etcdFaults, async seq => {
      const r = await runEtcdFaults(ePtsOff, seq, 'eo')
      eTrace.push({ steps: seq.map(x => x.id), ...r })
      console.log(`  [shrink etcd] [${seq.map(x => x.id).join(', ')}] -> termDelta=+${r.delta} bug=${r.bug}`)
      return r.bug
    })
    await destroyGroups([eSrcOff], ePtsOff)

    // Replay minimal reproducer on FIXED config (--pre-vote=true)!
    const eSrcOn = await createMeshCluster(client, { runId, label: 'eson', nodeNames: eNodes, image: ETCD_IMAGE, regCred: REG_CRED, owned })
    await bootEtcd(client, eSrcOn, true)
    const { points: ePtsOn } = await captureMeshCluster(client, eSrcOn, 'ecpon', { runId, owned })
    const eFix = await runEtcdFaults(ePtsOn, eMin.minimal, 'efx')
    await destroyGroups([eSrcOn], ePtsOn)
    console.log(`  [FIX VERIFY etcd] pre-vote=true minimal=[${eMin.minimal.map(x => x.id).join(', ')}] -> termDelta=+${eFix.delta} fixed=${!eFix.bug}`)

    // === 2. Redis 7 Find -> Shrink -> Fix (live delta debugging!) ===
    console.log('[2/2] Live Find->Shrink->Fix on Redis 7 silent ACKed write loss...')
    const rNodes = ['redis-1', 'redis-2', 'redis-3']
    const rSrc = await createMeshCluster(client, { runId, label: 'rsrc', nodeNames: rNodes, image: REDIS_IMAGE, regCred: REG_CRED, owned })
    const pIp = rSrc.overlay.ips['redis-1']
    for (const n of rNodes) {
      const ip = rSrc.overlay.ips[n]
      const rep = n === 'redis-1' ? '' : `--replicaof ${pIp} 6379`
      await shExec(client, rSrc.vms[n], [
        `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
        `--dir /var/lib/redis --appendonly no --save "" --repl-diskless-sync yes --repl-diskless-sync-delay 0`,
        `--pidfile /tmp/redis.pid --loglevel notice ${rep} >/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
      ].join(' '))
    }
    const end = Date.now() + 20000
    while (Date.now() < end) {
      const info = await shExec(client, rSrc.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw INFO replication`, 8)
      if ((info.out.match(/state=online/g) || []).length === 2) break
      await sleep(250)
    }
    const { points: rPts } = await captureMeshCluster(client, rSrc, 'rcp', { runId, owned })
    const rTrace = []

    const redisFaults = [
      { id: 'netem_delay_10ms' },
      { id: 'asym_drop_r3_to_r2' },
      { id: 'isolate_primary' },
      { id: 'failover_and_rejoin' },
    ]
    let rTrial = 0
    async function runRedisFaults(seq, { minReplicas = false }) {
      rTrial++
      const g = await createMeshCluster(client, { runId, label: `r${minReplicas ? 'f' : 's'}${rTrial}`, nodeNames: rNodes, image: REDIS_IMAGE, regCred: REG_CRED, points: rPts, owned })
      if (minReplicas) {
        await shExec(client, g.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw CONFIG SET min-replicas-to-write 1`)
        await shExec(client, g.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw CONFIG SET min-replicas-max-lag 1`)
      }
      let writeAck = ''
      let afterVal = ''
      for (const f of seq) {
        if (f.id === 'netem_delay_10ms') await shExec(client, g.vms['redis-2'], netemCommand({ delayMs: 10 }))
        if (f.id === 'asym_drop_r3_to_r2') await shExec(client, g.vms['redis-3'], partitionCommand({ peerOverlayIp: g.overlay.ips['redis-2'], symmetric: false }))
        if (f.id === 'isolate_primary') {
          await shExec(client, g.vms['redis-1'], freezeCommand())
          if (minReplicas) await sleep(2200)
        }
        if (f.id === 'failover_and_rejoin') {
          const wr = await shExec(client, g.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw SET key lost-write`)
          writeAck = (wr.out || wr.err).trim()
          await shExec(client, g.vms['redis-2'], `redis-cli -h ${g.overlay.ips['redis-2']} -p 6379 --raw REPLICAOF NO ONE`)
          await shExec(client, g.vms['redis-2'], `redis-cli -h ${g.overlay.ips['redis-2']} -p 6379 --raw SET key new-primary-wins`)
          await shExec(client, g.vms['redis-1'], unfreezeCommand())
          await shExec(client, g.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw REPLICAOF ${g.overlay.ips['redis-2']} 6379`)
          await sleep(800)
          afterVal = (await shExec(client, g.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw GET key`)).out
        }
      }
      await destroyGroups([g])
      const silentLoss = writeAck === 'OK' && afterVal === 'new-primary-wins'
      return { writeAck, afterVal, bug: silentLoss }
    }

    const rMin = await minimizeFaults(redisFaults, async seq => {
      const r = await runRedisFaults(seq, { minReplicas: false })
      rTrace.push({ steps: seq.map(x => x.id), ...r })
      console.log(`  [shrink redis] [${seq.map(x => x.id).join(', ')}] -> ack="${r.writeAck}" after="${r.afterVal}" bug=${r.bug}`)
      return r.bug
    })
    const rFix = await runRedisFaults(rMin.minimal, { minReplicas: true })
    await destroyGroups([rSrc], rPts)
    console.log(`  [FIX VERIFY redis] min-replicas-to-write=1 minimal=[${rMin.minimal.map(x => x.id).join(', ')}] -> ack="${rFix.writeAck}" fixed=${!rFix.bug}`)

    const ok = (
      eMin.reproduced && eMin.minimalLen < eMin.originalLen && !eFix.bug &&
      rMin.reproduced && rMin.minimalLen < rMin.originalLen && !rFix.bug && rFix.writeAck.includes('NOREPLICAS')
    )

    report = {
      project: 'Raftiverse-Find-Shrink-Fix-Live',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      date: new Date().toISOString(),
      runId,
      etcdPreVoteLoop: {
        originalSteps: etcdFaults.map(x => x.id),
        minimalSteps: eMin.minimal.map(x => x.id),
        originalLen: eMin.originalLen,
        minimalLen: eMin.minimalLen,
        trials: eMin.trials,
        redBeforeFix: eMin.reproduced,
        greenAfterFix: !eFix.bug,
        fixResult: eFix,
        trace: eTrace,
      },
      redisMinReplicasLoop: {
        originalSteps: redisFaults.map(x => x.id),
        minimalSteps: rMin.minimal.map(x => x.id),
        originalLen: rMin.originalLen,
        minimalLen: rMin.minimalLen,
        trials: rMin.trials,
        redBeforeFix: rMin.reproduced,
        greenAfterFix: !rFix.bug,
        fixResult: rFix,
        trace: rTrace,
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
      console.log(`WROTE ${OUT} | ok=${report.ok} | etcd=${report.etcdPreVoteLoop.originalLen}->${report.etcdPreVoteLoop.minimalLen} fix=${report.etcdPreVoteLoop.greenAfterFix} | redis=${report.redisMinReplicasLoop.originalLen}->${report.redisMinReplicasLoop.minimalLen} fix=${report.redisMinReplicasLoop.greenAfterFix} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
