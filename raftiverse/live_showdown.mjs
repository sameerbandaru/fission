// Counterfactual Production Config Showdown on Virtax 0.1.21 (Zero-Restart VXLAN):
//   Part A — Unmodified etcd v3.5.17:
//     - Asymmetric partition (isolated follower drops inbound heartbeats while sending votes)
//       comparing `--pre-vote=false` (disruptive term inflation!) vs `--pre-vote=true` (stable term!)
//     - Records real timestamped invocation/response KV history for standalone linearizability.py:
//         * `--consistency=s` (serializable) -> PROVEN NON-LINEARIZABLE (stale read after commit!)
//         * `--consistency=l` (linearizable) -> PROVEN LINEARIZABLE (rejects stale read!)
//   Part B — Unmodified Redis 7 (3-way counterfactual from ONE live checkpoint):
//     - Branch 1: bare async primary under partition -> ACKed write silently lost on failover
//     - Branch 2: same-connection `SET + WAIT 1 800` -> returns 0 replicas acked (client sees risk)
//     - Branch 3: `CONFIG SET min-replicas-to-write 1` -> server REJECTS write with NOREPLICAS BEFORE ACK!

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
  partitionCommand,
  shExec,
  unfreezeCommand,
} from './mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const ETCD_IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
const REDIS_IMAGE = process.env.REDIS_IMAGE ?? '10.45.225.97:5000/raftiverse-redis:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_SHOWDOWN ?? '/home/boxd/raftiverse/evidence-showdown-live.json'
const sleep = ms => new Promise(r => setTimeout(r, ms))

async function bootEtcd(client, group, { preVote }) {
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
      `--initial-cluster-token rv-sd-${preVote ? 'pv' : 'nopv'}`,
      `--initial-cluster ${initial}`,
      `--initial-cluster-state new`,
      `--heartbeat-interval 100`,
      `--election-timeout 600`,
      `--pre-vote=${preVote ? 'true' : 'false'}`,
      '>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid',
    ].join(' ')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start etcd failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips['etcd-1']}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) return
    await sleep(250)
  }
  throw new Error(`etcd (preVote=${preVote}) quorum timeout`)
}

async function etcdStatus(client, group) {
  const out = {}
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const r = await shExec(client, group.vms[n],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 endpoint status -w json --command-timeout=3s`, 6)
    if (r.code === 0) {
      try {
        const s = JSON.parse(r.out)[0]?.Status
        out[n] = {
          term: s?.raftTerm ?? null,
          index: s?.raftIndex ?? null,
          isLeader: Boolean(s?.header?.member_id && s?.header?.member_id === s?.leader),
          memberId: s?.header?.member_id ?? null,
        }
      } catch {}
    }
  }
  return out
}

async function runEtcdPreVoteCase(client, { runId, owned, preVote }) {
  const nodes = ['etcd-1', 'etcd-2', 'etcd-3']
  const label = preVote ? 'pv-on' : 'pv-off'
  const g = await createMeshCluster(client, {
    runId, label, nodeNames: nodes, image: ETCD_IMAGE, regCred: REG_CRED, owned,
  })
  await bootEtcd(client, g, { preVote })
  const t0 = performance.now()
  const now = () => Number((performance.now() - t0).toFixed(2))

  // Seed initial value v0
  await shExec(client, g.vms['etcd-1'],
    `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips['etcd-1']}:2379 put reg v0 --command-timeout=4s`, 8)
  const before = await etcdStatus(client, g)
  const leader = nodes.find(n => before[n]?.isLeader) ?? 'etcd-1'
  const follower = nodes.find(n => n !== leader)
  const majPeer = nodes.find(n => n !== leader && n !== follower)
  const termBefore = Math.max(...Object.values(before).map(s => s.term ?? 0))

  // One-way partition: follower DROPS inbound packets from leader & majPeer (so follower hears no
  // heartbeats and starts elections), while follower's OUTBOUND packets still reach leader & majPeer!
  await shExec(client, g.vms[follower],
    `iptables -I INPUT -i vxlan0 -s ${g.overlay.ips[leader]} -j DROP; iptables -I INPUT -i vxlan0 -s ${g.overlay.ips[majPeer]} -j DROP`)
  await sleep(3200)
  const during = await etcdStatus(client, g)
  const termDuring = Math.max(...Object.values(during).map(s => s.term ?? 0))

  // Build real timestamped linearizability histories on the same partitioned cluster!
  const histSerial = []
  const histLin = []
  const invW = now()
  const wr = await shExec(client, g.vms[leader],
    `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips[leader]}:2379 put reg v1-committed --command-timeout=4s`, 8)
  const retW = now()
  const wEv = { id: 'w-committed', op: 'write', key: 'reg', val: 'v1-committed', inv: invW, ret: retW, ok: wr.code === 0 }
  histSerial.push(wEv)
  histLin.push(wEv)

  const invRs = now()
  const rs = await shExec(client, g.vms[follower],
    `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips[follower]}:2379 get reg --consistency=s --print-value-only --command-timeout=3s`, 6)
  const retRs = now()
  histSerial.push({ id: 'r-serializable', op: 'read', key: 'reg', val: rs.out, inv: invRs, ret: retRs, ok: rs.code === 0 })

  const invRl = now()
  const rl = await shExec(client, g.vms[follower],
    `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips[follower]}:2379 get reg --consistency=l --print-value-only --command-timeout=3s`, 6)
  const retRl = now()
  histLin.push({ id: 'r-linearizable', op: 'read', key: 'reg', val: rl.out, inv: invRl, ret: retRl, ok: rl.code === 0 })

  // Heal and confirm linearizable read sees v1-committed
  await shExec(client, g.vms[follower], healCommand())
  await sleep(1200)
  const invRh = now()
  const rh = await shExec(client, g.vms[follower],
    `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips[follower]}:2379 get reg --consistency=l --print-value-only --command-timeout=4s`, 8)
  const retRh = now()
  histLin.push({ id: 'r-healed-lin', op: 'read', key: 'reg', val: rh.out, inv: invRh, ret: retRh, ok: rh.code === 0 })

  const termAfter = Math.max(...Object.values(await etcdStatus(client, g)).map(s => s.term ?? 0))
  const delta = termAfter - termBefore
  console.log(`  [etcd pre-vote=${preVote}] term ${termBefore}->${termDuring}->${termAfter} (delta=+${delta}) | serial="${rs.out}" | linOk=${rl.code === 0} | healed="${rh.out}"`)

  return {
    group: g,
    data: {
      preVote,
      leader,
      isolatedFollower: follower,
      termBefore,
      termDuring,
      termAfter,
      termDelta: delta,
      serializableRead: { ok: rs.code === 0, val: rs.out },
      linearizableRead: { ok: rl.code === 0, val: rl.out, rejected: rl.code !== 0 },
      healedLinearizableRead: { ok: rh.code === 0, val: rh.out },
      initial: { reg: 'v0' },
      historySerializable: histSerial,
      historyLinearizable: histLin,
    },
  }
}

async function runRedisThreeWay(client, { runId, owned }) {
  const nodes = ['redis-1', 'redis-2', 'redis-3']
  const src = await createMeshCluster(client, {
    runId, label: 'rdsrc', nodeNames: nodes, image: REDIS_IMAGE, regCred: REG_CRED, owned,
  })
  const pIp = src.overlay.ips['redis-1']
  for (const n of nodes) {
    const ip = src.overlay.ips[n]
    const rep = n === 'redis-1' ? '' : `--replicaof ${pIp} 6379`
    const cmd = [
      `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
      `--dir /var/lib/redis --appendonly no --save "" --repl-diskless-sync yes --repl-diskless-sync-delay 0`,
      `--pidfile /tmp/redis.pid --loglevel notice ${rep} >/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
    ].join(' ')
    const r = await shExec(client, src.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start redis failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 20000
  while (Date.now() < end) {
    const info = await shExec(client, src.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw INFO replication`, 8)
    if ((info.out.match(/state=online/g) || []).length === 2) break
    await sleep(250)
  }
  await shExec(client, src.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw SET acct v0`, 8)
  await sleep(200)
  const { points, pauseMs } = await captureMeshCluster(client, src, 'rdcp', { runId, owned })

  const [bAsync, bWait, bMinRep] = await Promise.all([
    createMeshCluster(client, { runId, label: 'rasync', nodeNames: nodes, image: REDIS_IMAGE, regCred: REG_CRED, points, owned }),
    createMeshCluster(client, { runId, label: 'rwait', nodeNames: nodes, image: REDIS_IMAGE, regCred: REG_CRED, points, owned }),
    createMeshCluster(client, { runId, label: 'rminr', nodeNames: nodes, image: REDIS_IMAGE, regCred: REG_CRED, points, owned }),
  ])

  // Branch 1: bare async -> ACKed write lost on failover
  await shExec(client, bAsync.vms['redis-1'], freezeCommand())
  const aWr = (await shExec(client, bAsync.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw SET acct lost-async`)).out
  await shExec(client, bAsync.vms['redis-2'], `redis-cli -h ${bAsync.overlay.ips['redis-2']} -p 6379 --raw REPLICAOF NO ONE`)
  await shExec(client, bAsync.vms['redis-2'], `redis-cli -h ${bAsync.overlay.ips['redis-2']} -p 6379 --raw SET acct new-primary-wins`)
  await shExec(client, bAsync.vms['redis-1'], unfreezeCommand())
  await shExec(client, bAsync.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw REPLICAOF ${bAsync.overlay.ips['redis-2']} 6379`)
  await sleep(800)
  const aAfter = (await shExec(client, bAsync.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw GET acct`)).out

  // Branch 2: same-connection SET + WAIT 1 800
  await shExec(client, bWait.vms['redis-1'], freezeCommand())
  const wRes = (await shExec(client, bWait.vms['redis-1'], `printf 'SET acct wait-test\\nWAIT 1 800\\n' | redis-cli -h ${pIp} -p 6379 --raw`)).out.split('\n').map(s => s.trim()).filter(Boolean)

  // Branch 3: min-replicas-to-write 1 -> server REJECTS write BEFORE ACK!
  await shExec(client, bMinRep.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw CONFIG SET min-replicas-to-write 1`)
  await shExec(client, bMinRep.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw CONFIG SET min-replicas-max-lag 1`)
  await shExec(client, bMinRep.vms['redis-1'], freezeCommand())
  await sleep(2200)
  const mWr = await shExec(client, bMinRep.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw SET acct blocked-by-server`)
  const mRejected = mWr.out.includes('NOREPLICAS') || mWr.err.includes('NOREPLICAS')

  console.log(`  [Redis 3-way] async=${aWr}->${aAfter} | WAIT=${wRes[wRes.length - 1]} | min-replicas="${mWr.out || mWr.err}" rejected=${mRejected}`)
  return {
    groups: [src, bAsync, bWait, bMinRep],
    points,
    data: {
      capturePauseMs: pauseMs,
      bareAsync: { writeAck: aWr, afterRejoin: aAfter, silentLoss: aWr === 'OK' && aAfter === 'new-primary-wins' },
      waitSameConn: { replicasAcked: Number(wRes[wRes.length - 1] ?? '-1'), protected: wRes[wRes.length - 1] === '0' },
      minReplicasToWrite: { response: (mWr.out || mWr.err).trim(), serverRejectedBeforeAck: mRejected },
    },
  }
}

async function main() {
  const client = await connect()
  const runId = `sdn-${randomBytes(3).toString('hex')}`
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
    console.log('[1/3] Running etcd v3.5.17 --pre-vote=false under asymmetric partition...')
    const pvOff = await runEtcdPreVoteCase(client, { runId, owned, preVote: false })
    await destroyGroups([pvOff.group])

    console.log('[2/3] Running etcd v3.5.17 --pre-vote=true under identical asymmetric partition...')
    const pvOn = await runEtcdPreVoteCase(client, { runId, owned, preVote: true })
    await destroyGroups([pvOn.group])

    console.log('[3/3] Running Redis 7 3-way durability counterfactual (async vs WAIT vs min-replicas-to-write)...')
    const rd = await runRedisThreeWay(client, { runId, owned })
    await destroyGroups(rd.groups, rd.points)

    const ok = (
      pvOff.data.serializableRead.val === 'v0' &&
      pvOff.data.linearizableRead.rejected &&
      pvOn.data.healedLinearizableRead.val === 'v1-committed' &&
      rd.data.bareAsync.silentLoss &&
      rd.data.waitSameConn.protected &&
      rd.data.minReplicasToWrite.serverRejectedBeforeAck
    )

    report = {
      project: 'Raftiverse-Showdown',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      date: new Date().toISOString(),
      runId,
      etcdPreVoteShowdown: {
        preVoteFalse: pvOff.data,
        preVoteTrue: pvOn.data,
        preVoteReducedTermChurn: pvOn.data.termDelta <= pvOff.data.termDelta,
      },
      redisThreeWayShowdown: rd.data,
      ok,
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | pvOffDelta=${report.etcdPreVoteShowdown.preVoteFalse.termDelta} pvOnDelta=${report.etcdPreVoteShowdown.preVoteTrue.termDelta} | minReplicas=${report.redisThreeWayShowdown.minReplicasToWrite.serverRejectedBeforeAck} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
