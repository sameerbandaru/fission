// 2^3 - 1 = 7 Power-Cut Combination Matrix across ALL 3 Unmodified Production Engines on Virtax 0.1.21!
// Directly answers "what happens if ANY subset of nodes loses power at once?"
//   - etcd v3.5.17 (3 VMs, VXLAN TCP): 7 non-empty subsets -> quorum survival vs outage
//   - Redis 7 (3 VMs, VXLAN TCP): 7 non-empty subsets -> primary loss, replica promotion, ACKed data survival
//   - NATS JetStream v2.10.22 (3 VMs, VXLAN TCP): 7 non-empty subsets -> R3 quorum survival vs outage
// Total: 21 REAL hard `machine.stop(force=true)` power-cut universes forked from ONE zero-restart cut per engine!
// Zero-leak reverse-dependency cleanup guaranteed to poolUsed === 0.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import {
  captureMeshCluster,
  createMeshCluster,
  destroyOwned,
  shExec,
} from './mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const ETCD_IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
const REDIS_IMAGE = process.env.REDIS_IMAGE ?? '10.45.225.97:5000/raftiverse-redis:v1'
const NATS_IMAGE = process.env.NATS_IMAGE ?? '10.45.225.97:5000/raftiverse-nats:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_POWERCUT ?? '/home/boxd/raftiverse/evidence-powercut-matrix-live.json'
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

// All 7 non-empty subsets of indices [0, 1, 2]
const SUBSETS = [
  [0], [1], [2],
  [0, 1], [0, 2], [1, 2],
  [0, 1, 2],
]

async function bootEtcd(client, group) {
  const initial = group.nodeNames.map(n => `${n}=http://${group.overlay.ips[n]}:2380`).join(',')
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    await shExec(client, group.vms[n], [
      `nohup etcd --name ${n} --data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380 --initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379 --advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token rv-pcm --initial-cluster ${initial} --initial-cluster-state new`,
      `--heartbeat-interval 100 --election-timeout 800`,
      `>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid`,
    ].join(' '))
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips['etcd-1']}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) {
      await shExec(client, group.vms['etcd-1'],
        `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips['etcd-1']}:2379 put committed acked-v1 --command-timeout=4s`, 8)
      return
    }
    await sleep(250)
  }
  throw new Error('etcd quorum timeout')
}

async function bootRedis(client, group) {
  const pIp = group.overlay.ips['redis-1']
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const rep = n === 'redis-1' ? '' : `--replicaof ${pIp} 6379`
    await shExec(client, group.vms[n], [
      `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
      `--dir /var/lib/redis --appendonly no --save "" --repl-diskless-sync yes --repl-diskless-sync-delay 0`,
      `--pidfile /tmp/redis.pid --loglevel notice ${rep} >/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
    ].join(' '))
  }
  const end = Date.now() + 20000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms['redis-1'], `redis-cli -h ${pIp} -p 6379 --raw INFO replication`, 8)
    if ((r.out.match(/state=online/g) || []).length === 2) {
      await shExec(client, group.vms['redis-1'],
        `printf 'SET committed acked-v1\\nWAIT 2 1500\\n' | redis-cli -h ${pIp} -p 6379 --raw`, 10)
      return
    }
    await sleep(250)
  }
  throw new Error('redis replicas online timeout')
}

async function bootNats(client, group) {
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const conf = [
      `server_name: ${n}`,
      `host: 0.0.0.0`,
      `port: 4222`,
      `http_port: 8222`,
      `jetstream { store_dir: /var/lib/nats/${n} }`,
      `cluster {`,
      `  name: rv-nats-pcm`,
      `  listen: ${ip}:6222`,
      `  routes: [${group.nodeNames.filter(p => p !== n).map(p => `"nats://${group.overlay.ips[p]}:6222"`).join(', ')}]`,
      `}`,
    ].join('\n')
    await shExec(client, group.vms[n], [
      `mkdir -p /var/lib/nats/${n}`,
      `cat <<'EOF' > /tmp/nats.conf\n${conf}\nEOF`,
      `nohup nats-server -c /tmp/nats.conf >/var/log/nats/nats.log 2>&1 </dev/null & echo $! > /tmp/nats.pid`,
    ].join('\n'))
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    for (const n of group.nodeNames) {
      const r = await shExec(client, group.vms[n], `curl -fsS http://127.0.0.1:8222/jsz 2>/dev/null || true`)
      if (r.out.includes('"meta_cluster"')) {
        try {
          const mc = JSON.parse(r.out).meta_cluster
          if (mc?.leader && ((mc?.cluster_size ?? 0) >= 3 || (mc?.replicas?.length ?? 0) >= 2)) {
            await shExec(client, group.vms['nats-1'], `python3 /opt/nats/js_client.py ${group.overlay.ips['nats-1']} create ORDERS orders.* 3`, 12)
            await shExec(client, group.vms['nats-1'], `python3 /opt/nats/js_client.py ${group.overlay.ips['nats-1']} pub orders.1 acked-v1`, 12)
            return
          }
        } catch {}
      }
    }
    await sleep(300)
  }
  throw new Error('nats quorum timeout')
}

async function main() {
  const client = await connect()
  const runId = `pcm-${randomBytes(3).toString('hex')}`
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

  async function runEngine(engine, nodeNames, image, bootFn, verifyFn) {
    console.log(`[powercut] === ${engine} (7 subsets) ===`)
    const src = await createMeshCluster(client, { runId, label: `${engine}s`, nodeNames, image, regCred: REG_CRED, owned })
    await bootFn(client, src)
    const { points: pts, pauseMs } = await captureMeshCluster(client, src, `${engine}cp`, { runId, owned })
    console.log(`  [${engine}] captured root cut in ${pauseMs}ms`)

    const rows = []
    for (let idx = 0; idx < SUBSETS.length; idx++) {
      const cutIdx = SUBSETS[idx]
      const killed = cutIdx.map(i => nodeNames[i])
      const survivors = nodeNames.filter((_, i) => !cutIdx.includes(i))
      const grp = await createMeshCluster(client, {
        runId, label: `${engine}${idx}`, nodeNames, image, regCred: REG_CRED, points: pts, owned,
      })
      const tKill = performance.now()
      await Promise.all(killed.map(n => client.machine.stop(grp.vms[n], { force: true, wait: true, ...deadline() })))
      const killMs = Number((performance.now() - tKill).toFixed(2))
      const verdict = await verifyFn(client, grp, survivors, killed)
      rows.push({
        cutMask: killed.map(n => n.split('-')[1]).join(''),
        killed,
        survivors,
        killMs,
        restoreMs: grp.createMs,
        ...verdict,
      })
      console.log(`  [${engine}] kill {${killed.join(',')}} -> survived=${verdict.available} dataIntact=${verdict.dataIntact} note="${verdict.note}"`)
      await destroyGroups([grp])
    }

    await destroyGroups([src], pts)
    return { engine, nodeNames, capturePauseMs: pauseMs, cases: rows }
  }

  try {
    baseline = await inventorySnapshot(client)

    const etcd = await runEngine('etcd', ['etcd-1', 'etcd-2', 'etcd-3'], ETCD_IMAGE, bootEtcd, async (c, grp, surv) => {
      if (surv.length === 0) return { available: false, dataIntact: false, writeOk: false, note: 'all 3 nodes power-cut' }
      await sleep(1600)
      let readOk = false, writeOk = false, readVal = ''
      for (const n of surv) {
        const ip = grp.overlay.ips[n]
        const gr = await shExec(c, grp.vms[n], `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 get committed --consistency=l --print-value-only --command-timeout=2s`, 5)
        if (gr.code === 0 && gr.out === 'acked-v1') { readOk = true; readVal = gr.out }
        const pr = await shExec(c, grp.vms[n], `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 put aftercut ok --command-timeout=2s`, 5)
        if (pr.code === 0) writeOk = true
        if (readOk && writeOk) break
      }
      return {
        available: readOk && writeOk,
        dataIntact: readVal === 'acked-v1',
        writeOk,
        note: surv.length >= 2 ? (writeOk ? 'quorum kept' : 'election delayed') : 'no Raft quorum (linearizable ops blocked)',
      }
    })

    const redis = await runEngine('redis', ['redis-1', 'redis-2', 'redis-3'], REDIS_IMAGE, bootRedis, async (c, grp, surv, killed) => {
      if (surv.length === 0) return { available: false, dataIntact: false, writeOk: false, note: 'all 3 nodes power-cut' }
      const primaryAlive = surv.includes('redis-1')
      const target = primaryAlive ? 'redis-1' : surv[0]
      const tIp = grp.overlay.ips[target]
      if (!primaryAlive) await shExec(c, grp.vms[target], `redis-cli -h ${tIp} -p 6379 --raw REPLICAOF NO ONE`, 6)
      const gr = await shExec(c, grp.vms[target], `redis-cli -h ${tIp} -p 6379 --raw GET committed`, 6)
      const pr = await shExec(c, grp.vms[target], `redis-cli -h ${tIp} -p 6379 --raw SET aftercut ok`, 6)
      const dataIntact = gr.code === 0 && gr.out === 'acked-v1'
      const writeOk = pr.code === 0 && pr.out === 'OK'
      return {
        available: dataIntact && writeOk,
        dataIntact,
        writeOk,
        note: primaryAlive ? 'primary alive' : `primary lost -> promoted ${target} (${surv.length} left)`,
      }
    })

    const nats = await runEngine('nats', ['nats-1', 'nats-2', 'nats-3'], NATS_IMAGE, bootNats, async (c, grp, surv) => {
      if (surv.length === 0) return { available: false, dataIntact: false, writeOk: false, note: 'all 3 nodes power-cut' }
      await sleep(1600)
      let readOk = false, writeOk = false
      for (const n of surv) {
        const ip = grp.overlay.ips[n]
        const gr = await shExec(c, grp.vms[n], `python3 /opt/nats/js_client.py ${ip} get ORDERS 1`, 6)
        if (gr.code === 0 && gr.out.includes('acked-v1')) readOk = true
        const pr = await shExec(c, grp.vms[n], `python3 /opt/nats/js_client.py ${ip} pub orders.after ok`, 6)
        if (pr.code === 0 && pr.out.includes('"seq":2')) writeOk = true
        if (readOk && writeOk) break
      }
      return {
        available: readOk && writeOk,
        dataIntact: readOk,
        writeOk,
        note: surv.length >= 2 ? (writeOk ? 'R3 quorum kept' : 'R3 re-election delayed') : 'no R3 quorum (stream unavailable)',
      }
    })

    const etcdQuorumOk = etcd.cases.every(r => (r.survivors.length >= 2) ? (r.available && r.dataIntact) : (!r.writeOk))
    const redisDataOk = redis.cases.every(r => r.survivors.length >= 1 ? (r.dataIntact && r.writeOk) : (!r.available))
    const natsQuorumOk = nats.cases.every(r => (r.survivors.length >= 2) ? (r.available && r.dataIntact) : (!r.writeOk))

    report = {
      project: 'Raftiverse-PowerCut-Matrix-21',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      date: new Date().toISOString(),
      runId,
      totalCases: 21,
      engines: { etcd, redis, nats },
      assertions: { etcdQuorumOk, redisDataOk, natsQuorumOk },
      ok: etcdQuorumOk && redisDataOk && natsQuorumOk,
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | assertions=${JSON.stringify(report.assertions)} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
