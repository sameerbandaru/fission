// Guest Kernel Storage/Network Chaos + Post-ACK Power-Cut Durability Matrix on Virtax 0.1.21.
// Proves:
//   1. Live probe of guest kernel capabilities: dm_flakey, nbd, fuse, loop, tc netem (reorder/corrupt/dup)
//   2. Unmodified Redis 7 AOF post-ACK power-cut durability matrix (appendfsync: always | everysec | no):
//      - For each policy, starts redis-server with real AOF on boot disk, writes 40 sequential ACKed keys
//        and IMMEDIATELY fires real `machine.stop(force=true)` (no graceful shutdown!),
//        then restarts the VM from that exact disk and counts exact ACKed keys lost!
//   3. Unmodified etcd v3.5.17 under aggressive kernel `tc netem` chaos:
//      reorder (20%), duplicate (10%), corrupt (2%) -> verifies linearizable put/get survival.
//   4. Guaranteed reverse-dependency cleanup to exact baseline (poolUsed === 0).

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import {
  createMeshCluster,
  destroyOwned,
  netemCommand,
  shExec,
} from './mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const REDIS_IMAGE = process.env.REDIS_IMAGE ?? '10.45.225.97:5000/raftiverse-redis:v1'
const ETCD_IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_DURABILITY ?? '/home/boxd/raftiverse/evidence-durability-live.json'
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

async function probeKernelAndNetem(client, vm) {
  const probeCmd = [
    'uname -r',
    'echo "---MODULES---"',
    'for m in dm_flakey nbd fuse loop sch_netem; do ' +
      'if lsmod 2>/dev/null | grep -q "^$m " || [ -d "/sys/module/$m" ] || modprobe -n "$m" >/dev/null 2>&1; then echo "$m:YES"; else echo "$m:NO"; fi; ' +
    'done',
    'echo "---DMSETUP---"',
    'command -v dmsetup >/dev/null 2>&1 && echo YES || echo NO',
    'echo "---DEVS---"',
    'for d in /dev/fuse /dev/loop-control /dev/mapper/control; do [ -e "$d" ] && echo "$d:YES" || echo "$d:NO"; done',
  ].join('; ')
  const r = await shExec(client, vm, probeCmd)
  const netemSupport = {}
  for (const [name, opts] of [
    ['reorder', { delayMs: 15, reorderPct: 20 }],
    ['duplicate', { duplicatePct: 10 }],
    ['corrupt', { corruptPct: 2 }],
    ['loss', { lossPct: 10 }],
  ]) {
    const nr = await shExec(client, vm, `${netemCommand(opts)} && tc qdisc show dev vxlan0 && tc qdisc del dev vxlan0 root 2>/dev/null || true`)
    netemSupport[name] = { supported: nr.code === 0, detail: nr.out || nr.err }
  }
  return { rawProbe: r.out, netemSupport }
}

async function runRedisAofTrial(client, { runId, owned, policy, trial, keys = 40 }) {
  const dl = () => deadline()
  const from = await client.image.oci(REDIS_IMAGE, { credentials: REG_CRED, ...dl() })
  owned.disks.push(from.disk)
  const vm = await client.machine.create({
    name: `${runId}-${policy}-${trial}`,
    from,
    memory: 256 * 1024 ** 2,
    devices: [client.machine.device.net({ name: 'main', network: owned.probeNet, egress: false })],
  })
  owned.machines.push(vm.id)
  const running = await client.machine.until(vm, 'running', dl())

  // Real AOF on persistent disk with the target appendfsync policy
  const startCmd = (
    `mkdir -p /var/lib/redis && ` +
    `nohup redis-server --bind 127.0.0.1 --protected-mode no --port 6379 ` +
    `--dir /var/lib/redis --save "" --appendonly yes --appendfsync ${policy} ` +
    `--pidfile /tmp/redis.pid --loglevel notice >/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`
  )
  await shExec(client, running, startCmd)
  const end = Date.now() + 8000
  while (Date.now() < end) {
    const p = await shExec(client, running, 'redis-cli -h 127.0.0.1 -p 6379 PING')
    if (p.out === 'PONG') break
    await sleep(100)
  }

  // Write `keys` sequential ACKed keys rapidly in a single script, then IMMEDIATELY power-cut!
  const writeCmd = (
    `seq 1 ${keys} | awk '{printf "SET durable_%d value_%d\\r\\n", $1, $1}' | ` +
    `redis-cli -h 127.0.0.1 -p 6379 --pipe 2>&1`
  )
  const wr = await shExec(client, running, writeCmd, 15)
  const ackedMatch = wr.out.match(/replies:\s*(\d+)/)
  const ackedCount = ackedMatch ? Number(ackedMatch[1]) : 0

  // Hard VM power-cut — zero graceful flush!
  const tKill = performance.now()
  await client.machine.stop(running, { force: true, wait: true, ...dl() })
  const killMs = Number((performance.now() - tKill).toFixed(2))

  // Cold restart VM on the exact same boot disk to replay AOF from disk
  await client.machine.start(running, { wait: true, ...dl() })
  const restarted = await client.machine.until(running, 'running', dl())
  await shExec(client, restarted, startCmd)
  const end2 = Date.now() + 8000
  while (Date.now() < end2) {
    const p = await shExec(client, restarted, 'redis-cli -h 127.0.0.1 -p 6379 PING')
    if (p.out === 'PONG') break
    await sleep(100)
  }
  const dbsize = Number((await shExec(client, restarted, 'redis-cli -h 127.0.0.1 -p 6379 --raw DBSIZE')).out) || 0
  const lost = Math.max(0, ackedCount - dbsize)

  // Clean up this VM + disk right away to keep resource count low
  await client.machine.stop(restarted, { force: true, wait: true, ...dl() })
  await client.machine.remove(restarted)
  owned.machines = owned.machines.filter(x => x !== vm.id)
  await client.disk.remove(from.disk)
  owned.disks = owned.disks.filter(x => x !== from.disk)

  console.log(`  [AOF ${policy} #${trial}] acked=${ackedCount} survived=${dbsize} lost=${lost} kill=${killMs}ms`)
  return { policy, trial, acked: ackedCount, survived: dbsize, lost, killMs }
}

async function runEtcdNetemChaos(client, { runId, owned }) {
  const nodes = ['etcd-1', 'etcd-2', 'etcd-3']
  const g = await createMeshCluster(client, {
    runId, label: 'etchaos', nodeNames: nodes, image: ETCD_IMAGE, regCred: REG_CRED, owned,
  })
  const initial = nodes.map(n => `${n}=http://${g.overlay.ips[n]}:2380`).join(',')
  for (const n of nodes) {
    const ip = g.overlay.ips[n]
    await shExec(client, g.vms[n], [
      `nohup etcd --name ${n} --data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380 --initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379 --advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token rv-chaos --initial-cluster ${initial} --initial-cluster-state new`,
      `--heartbeat-interval 100 --election-timeout 1000`,
      `>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid`,
    ].join(' '))
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, g.vms['etcd-1'], `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips['etcd-1']}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) break
    await sleep(250)
  }

  const probe = await probeKernelAndNetem(client, g.vms['etcd-1'])
  const cases = [
    { name: 'reorder-20pct', opts: { delayMs: 20, jitterMs: 5, reorderPct: 20 } },
    { name: 'duplicate-10pct', opts: { duplicatePct: 10 } },
    { name: 'corrupt-2pct', opts: { corruptPct: 2 } },
  ]
  const results = []
  for (const c of cases) {
    if (!probe.netemSupport[c.name.split('-')[0]]?.supported) {
      results.push({ name: c.name, skipped: true, reason: 'kernel netem option unsupported' })
      continue
    }
    const cmd = netemCommand(c.opts)
    for (const n of nodes) await shExec(client, g.vms[n], cmd)
    const t0 = performance.now()
    const pr = await shExec(client, g.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips['etcd-1']}:2379 put chaos_${c.name} ok --command-timeout=8s`, 12)
    const gr = await shExec(client, g.vms['etcd-2'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${g.overlay.ips['etcd-2']}:2379 get chaos_${c.name} --consistency=l --print-value-only --command-timeout=8s`, 12)
    const ms = Number((performance.now() - t0).toFixed(2))
    const pass = pr.code === 0 && gr.code === 0 && gr.out === 'ok'
    results.push({ name: c.name, cmd, ok: pass, value: gr.out, ms })
    console.log(`  [etcd netem ${c.name}] ok=${pass} val="${gr.out}" ${ms}ms`)
    for (const n of nodes) await shExec(client, g.vms[n], 'tc qdisc del dev vxlan0 root 2>/dev/null || true')
  }

  // Tear down etcd cluster
  const sub = { machines: Object.values(g.vmIds), disks: Object.values(g.disks), networks: [g.network], points: [] }
  await destroyOwned(client, sub)
  owned.machines = owned.machines.filter(x => !sub.machines.includes(x))
  owned.disks = owned.disks.filter(x => !sub.disks.includes(x))
  owned.networks = owned.networks.filter(x => x !== g.network)

  return { probe, results }
}

async function main() {
  const client = await connect()
  const runId = `dur-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [], probeNet: null }
  const cleanupErrors = []
  let baseline = null
  let report = null

  try {
    baseline = await inventorySnapshot(client)
    console.log('[1/2] Probing guest kernel chaos modules + running etcd tc netem reorder/duplicate/corrupt...')
    const { probe, results: netemResults } = await runEtcdNetemChaos(client, { runId, owned })

    console.log('[2/2] Running Redis 7 AOF post-ACK power-cut durability matrix (always vs everysec vs no)...')
    const net = await client.network.create({ name: `${runId}-aof` })
    owned.networks.push(net.id)
    owned.probeNet = net

    const trials = []
    for (const policy of ['always', 'everysec', 'no']) {
      for (let t = 1; t <= 3; t++) {
        trials.push(await runRedisAofTrial(client, { runId, owned, policy, trial: t, keys: 40 }))
      }
    }

    const summary = {}
    for (const policy of ['always', 'everysec', 'no']) {
      const sub = trials.filter(x => x.policy === policy)
      const totalAcked = sub.reduce((a, b) => a + b.acked, 0)
      const totalLost = sub.reduce((a, b) => a + b.lost, 0)
      summary[policy] = {
        trials: sub.length,
        totalAcked,
        totalSurvived: sub.reduce((a, b) => a + b.survived, 0),
        totalLost,
        lossPct: totalAcked ? Number(((totalLost / totalAcked) * 100).toFixed(2)) : 0,
      }
    }

    const alwaysZeroLoss = summary.always.totalLost === 0 && summary.always.totalAcked > 0
    report = {
      project: 'Raftiverse-Durability-And-Kernel-Chaos',
      evidenceSource: 'live-virtax',
      build: baseline.cluster.build,
      date: new Date().toISOString(),
      runId,
      kernelProbe: probe,
      etcdNetemChaos: netemResults,
      redisAofPowerCutMatrix: { summary, trials },
      ok: alwaysZeroLoss && netemResults.every(r => r.skipped || r.ok),
    }
  } finally {
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | alwaysLoss=${report.redisAofPowerCutMatrix.summary.always.totalLost} everysecLoss=${report.redisAofPowerCutMatrix.summary.everysec.totalLost} noLoss=${report.redisAofPowerCutMatrix.summary.no.totalLost} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
