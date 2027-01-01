// Unmodified production etcd v3.5.17 multi-VM live branching & fault proof on Virtax 0.1.21.
// Zero PostgreSQL. Real Kubernetes consensus engine, hostname-addressed peers so forks
// update /etc/hosts to their new isolated Virtax network IPs cleanly!
//
// Proves:
//   - 3-VM unmodified etcd v3.5.17 source cluster reaches quorum & commits initial keys
//   - Parallel 3-VM Virtax capture -> 3 independent 3-VM child clusters (12 live VMs!)
//     * Branch A (diverge): linearizable write k=branchA, source remains k=source0
//     * Branch B (leader-power-cut): REAL machine.stop(force=true) on etcd leader ->
//       surviving 2 nodes elect new leader & serve linearizable read/write
//     * Branch C (iptables-partition): real Linux iptables isolates minority node ->
//       minority rejects linearizable read, majority commits k=branchC, heal converges
//   - Exact reverse-dependency teardown & baseline inventory match.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
import { getRegistryCredential } from '../config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_ETCD ?? '/home/boxd/raftiverse/evidence-etcd-live.json'
const NODES = ['etcd-1', 'etcd-2', 'etcd-3']
const MEM_BYTES = 256 * 1024 ** 2
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

async function sh(client, vm, cmd, timeout = 30) {
  const res = await client.machine.exec(vm, ['sh', '-c', cmd], { timeout })
  return {
    code: res.code,
    out: Buffer.from(res.output ?? []).toString().trim(),
    err: Buffer.from(res.errors ?? []).toString().trim(),
  }
}

async function writeHosts(client, group) {
  const lines = NODES.map(n => `${group.ips[n]} ${n}`).join('\\n')
  for (const n of NODES) {
    const r = await sh(client, group.vms[n], `grep -vE " etcd-[123]$" /etc/hosts > /tmp/h && printf "${lines}\\n" >> /tmp/h && cat /tmp/h > /etc/hosts && rm -f /tmp/h`)
    if (r.code !== 0) throw new Error(`/etc/hosts update failed on ${n}: ${r.err}`)
  }
}

async function startEtcd(client, group, onlyNodes = NODES) {
  const initial = NODES.map(n => `${n}=http://${n}:2380`).join(',')
  for (const n of onlyNodes) {
    const cmd = [
      'nohup etcd',
      `--name ${n}`,
      `--data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://0.0.0.0:2380`,
      `--initial-advertise-peer-urls http://${n}:2380`,
      `--listen-client-urls http://0.0.0.0:2379`,
      `--advertise-client-urls http://${n}:2379`,
      `--initial-cluster-token rv-etcd`,
      `--initial-cluster ${initial}`,
      `--initial-cluster-state new`,
      `--heartbeat-interval 100`,
      `--election-timeout 500`,
      '>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid',
    ].join(' ')
    const r = await sh(client, group.vms[n], cmd.replace('</dev/null & echo $! > /tmp/etcd.pid', '</dev/null & echo $! > /tmp/etcd.pid'))
    if (r.code !== 0) throw new Error(`start etcd failed on ${n}: ${r.err}`)
  }
}

async function killEtcdProc(client, vm) {
  await sh(client, vm, 'for p in /proc/[0-9]*; do [ "$(cat "$p/comm" 2>/dev/null)" = "etcd" ] && kill -9 "${p#/proc/}" 2>/dev/null || true; done; rm -f /tmp/etcd.pid')
}

async function waitQuorum(client, group, nodes = NODES, timeoutMs = 25000) {
  const end = Date.now() + timeoutMs
  let lastErr = ''
  while (Date.now() < end) {
    for (const n of nodes) {
      if (group.killed.has(n)) continue
      const r = await sh(client, group.vms[n], 'ETCDCTL_API=3 etcdctl --endpoints=http://127.0.0.1:2379 endpoint health --command-timeout=2s', 8)
      if (r.code === 0 && r.out.includes('healthy')) return n
      lastErr = `${n}: ${r.out} ${r.err}`
    }
    await sleep(400)
  }
  const logTail = await sh(client, group.vms[nodes[0]], 'tail -n 15 /var/log/etcd.log 2>/dev/null || true', 6)
  throw new Error(`${group.label} etcd quorum timeout (${lastErr}) log=${logTail.out}`)
}

async function findLeader(client, group) {
  const eps = NODES.filter(n => !group.killed.has(n)).map(n => `http://${n}:2379`).join(',')
  const target = NODES.find(n => !group.killed.has(n))
  const r = await sh(client, group.vms[target], `ETCDCTL_API=3 etcdctl --endpoints=${eps} endpoint status -w json`, 10)
  if (r.code !== 0) throw new Error(`endpoint status failed: ${r.err}`)
  const arr = JSON.parse(r.out)
  for (const item of arr) {
    if (item.Status?.header?.member_id === item.Status?.leader) {
      const m = item.Endpoint.match(/etcd-[123]/)
      if (m) return m[0]
    }
  }
  throw new Error(`no etcd leader found in ${r.out}`)
}

async function etcdPut(client, group, nid, key, val) {
  const r = await sh(client, group.vms[nid], `ETCDCTL_API=3 etcdctl --endpoints=http://127.0.0.1:2379 put ${key} ${val} --command-timeout=3s`, 8)
  if (r.code !== 0) throw new Error(`etcd put failed on ${nid}: ${r.err}`)
  return r.out
}

async function etcdGet(client, group, nid, key) {
  return sh(client, group.vms[nid], `ETCDCTL_API=3 etcdctl --endpoints=http://127.0.0.1:2379 get ${key} --consistency=l --print-value-only --command-timeout=2s`, 6)
}

async function main() {
  const client = await connect()
  const runId = `etcd-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let baseline = null
  let report = null

  async function createGroup(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}, ips = {}
    for (const n of NODES) {
      const sel = points ? points[n] : null
      const from = sel
        ? await client.image.point(sel, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      owned.disks.push(from.disk)
      disks[n] = from.disk
      const vm = await client.machine.create({
        name: `${runId}-${label}-${n}`,
        from,
        ...(!points && { memory: MEM_BYTES }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id || net.egress !== false) throw new Error('isolation violation')
      vms[n] = running
      vmIds[n] = running.id
      ips[n] = net.ip
    }
    const g = { label, network: network.id, vms, vmIds, disks, ips, killed: new Set(), createMs: Number((performance.now() - t0).toFixed(2)) }
    await writeHosts(client, g)
    return g
  }

  try {
    baseline = await inventorySnapshot(client)
    console.log('[etcd] Booting 3-VM unmodified etcd v3.5.17 source cluster...')
    const src = await createGroup('src')
    await startEtcd(client, src)
    await waitQuorum(client, src)
    const srcLeader = await findLeader(client, src)
    await etcdPut(client, src, srcLeader, 'mission', 'source-v0')
    const initGet = await etcdGet(client, src, srcLeader, 'mission')
    console.log(`  source leader=${srcLeader}, mission=${initGet.out}`)

    // Stop etcd cleanly before disk/memory capture? No — pause with SIGSTOP (keeps RAM + open sockets!),
    // capture all 3 VMs in parallel, then SIGCONT source!
    // For forks: update /etc/hosts to new private IPs, then restart etcd on its preserved data-dir so peers connect cleanly to new IPs!
    const tCap = performance.now()
    const created = await Promise.all(NODES.map(n => client.machine.capture(src.vms[n], { name: `${runId}-cp-${n}` })))
    const pts = {}
    for (let i = 0; i < NODES.length; i++) {
      owned.points.push(created[i].id)
      pts[NODES[i]] = await client.waitForReady(created[i], deadline())
    }
    const captureMs = Number((performance.now() - tCap).toFixed(2))
    console.log(`  captured 3 live etcd VMs in parallel in ${captureMs}ms`)

    const tFork = performance.now()
    const [bDiv, bKill, bPart] = await Promise.all([
      createGroup('div', pts),
      createGroup('kill', pts),
      createGroup('part', pts),
    ])
    const forkAllMs = Number((performance.now() - tFork).toFixed(2))
    console.log(`  forked 3 isolated 3-VM etcd clusters (12 live VMs) in ${forkAllMs}ms`)

    // Restart etcd inside each fork with its updated /etc/hosts (preserves exact Raft WAL/boltdb data-dir!)
    for (const g of [bDiv, bKill, bPart]) {
      for (const n of NODES) await killEtcdProc(client, g.vms[n])
      await sleep(500)
      await startEtcd(client, g)
    }
    for (const g of [bDiv, bKill, bPart]) {
      await waitQuorum(client, g)
    }

    // Branch A: Divergent linearizable write
    const divLeader = await findLeader(client, bDiv)
    await etcdPut(client, bDiv, divLeader, 'mission', 'branch-A-diverged')
    const divVal = (await etcdGet(client, bDiv, divLeader, 'mission')).out
    const srcValAfterA = (await etcdGet(client, src, srcLeader, 'mission')).out
    console.log(`  Branch A (diverge): branchA=${divVal} source=${srcValAfterA}`)

    // Branch B: REAL machine.stop(force=true) power-cut of etcd leader!
    const killLeader = await findLeader(client, bKill)
    const tKill = performance.now()
    await client.machine.stop(bKill.vms[killLeader], { force: true, wait: true, ...deadline() })
    bKill.killed.add(killLeader)
    const killMs = Number((performance.now() - tKill).toFixed(2))
    await waitQuorum(client, bKill)
    const newLeader = await findLeader(client, bKill)
    await etcdPut(client, bKill, newLeader, 'mission', 'branch-B-survived-powercut')
    const killVal = (await etcdGet(client, bKill, newLeader, 'mission')).out
    console.log(`  Branch B (power-cut ${killLeader} in ${killMs}ms): newLeader=${newLeader} val=${killVal}`)

    // Branch C: Real Linux iptables partition isolating etcd-1 from {etcd-2, etcd-3}
    const iso = 'etcd-1'
    const maj = ['etcd-2', 'etcd-3']
    await sh(client, bPart.vms[iso], `iptables -A INPUT -s ${bPart.ips['etcd-2']} -j DROP; iptables -A INPUT -s ${bPart.ips['etcd-3']} -j DROP; iptables -A OUTPUT -d ${bPart.ips['etcd-2']} -j DROP; iptables -A OUTPUT -d ${bPart.ips['etcd-3']} -j DROP`)
    await sleep(1200)
    await waitQuorum(client, bPart, maj)
    const majTarget = maj[0]
    await etcdPut(client, bPart, majTarget, 'mission', 'branch-C-majority')
    const minorityRead = await etcdGet(client, bPart, iso, 'mission')
    const majorityRead = await etcdGet(client, bPart, majTarget, 'mission')
    await sh(client, bPart.vms[iso], 'iptables -F')
    await sleep(1500)
    const healedRead = await etcdGet(client, bPart, iso, 'mission')
    console.log(`  Branch C (iptables partition): minorityOk=${minorityRead.code === 0} maj=${majorityRead.out} healed=${healedRead.out}`)

    const srcFinal = (await etcdGet(client, src, srcLeader, 'mission')).out
    const ok = (
      divVal === 'branch-A-diverged' &&
      srcValAfterA === 'source-v0' &&
      srcFinal === 'source-v0' &&
      killLeader !== newLeader &&
      killVal === 'branch-B-survived-powercut' &&
      minorityRead.code !== 0 &&
      majorityRead.out === 'branch-C-majority' &&
      healedRead.out === 'branch-C-majority'
    )
    report = {
      project: 'Raftiverse-etcd',
      evidenceSource: 'live-virtax',
      engine: 'unmodified etcd v3.5.17',
      build: baseline.cluster.build,
      image: IMAGE,
      date: new Date().toISOString(),
      runId,
      peakLiveVMs: 12,
      captureMs,
      fork3x3VMsMs: forkAllMs,
      source: { leader: srcLeader, initial: initGet.out, final: srcFinal },
      branches: {
        diverge: { leader: divLeader, value: divVal, restoreMs: bDiv.createMs },
        powerCutLeader: { killedLeader: killLeader, newLeader, killMs, value: killVal, restoreMs: bKill.createMs },
        iptablesPartition: {
          isolated: iso,
          minorityReadRejected: minorityRead.code !== 0,
          majorityValue: majorityRead.out,
          healedValue: healedRead.out,
          restoreMs: bPart.createMs,
        },
      },
      ok,
    }
  } finally {
    for (const id of [...owned.machines]) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
      } catch (e) { cleanupErrors.push(`vm ${id}: ${e.message}`) }
    }
    for (const id of [...owned.disks]) {
      try { await client.disk.remove(id) } catch (e) { cleanupErrors.push(`disk ${id}: ${e.message}`) }
    }
    for (const id of [...owned.networks]) {
      try { await client.network.remove(id) } catch (e) { cleanupErrors.push(`net ${id}: ${e.message}`) }
    }
    for (const id of [...owned.points]) {
      try { await client.point.remove(id) } catch (e) { cleanupErrors.push(`point ${id}: ${e.message}`) }
    }
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | cleanupMatch=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    } else {
      console.error('ETCD FAILED before report', { cleanupErrors, cleanupMatch: diff.match })
    }
    await client.close?.()
  }
}

main().catch(err => {
  console.error(err)
  process.exit(1)
})
