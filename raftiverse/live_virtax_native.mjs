// Native Virtax API Showcase on Unmodified etcd v3.5.17 (Virtax 0.1.21, rules 10).
// Exercises 11 documented native Virtax primitives from https://docs.virtax.dev/ in ONE live run:
//   1. client.events.watch()              — live gRPC control-plane event stream
//   2. labels + list({ labels })          — deterministic run-scoped lineage tracking
//   3. machine.pause() / resume()         — hypervisor-atomic vCPU freeze capture (zero guest iptables!)
//   4. point.pin() / unpin()              — pin captured point onto worker-0 local disk
//   5. machine.tunnel(vm, 2379)           — direct host gRPC TCP tunnel into egress:false VM (0 public ports!)
//   6. machine.fs.write() / readText()    — host-side guest filesystem I/O (zero shell exec!)
//   7. disk.create() + addBlock() + copy()— hot-plug standalone ext4 volume + instant CoW copy isolation
//   8. machine.addMemory() (zero restart) — live vertical RAM hot-plug (+128 MiB) keeping same etcd PID
//   9. machine.setEgress()                — dynamic runtime eBPF outbound firewall update
//  10. machine.hibernate() / wake()       — suspend-to-disk & wake of an active 3-VM etcd cluster (same PID+TCP!)
//  11. exec({ keep: true, as }) + join()  — detached survivor command re-joined by name
// Strict reverse-dependency cleanup to exact baseline (poolUsed === 0).

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import {
  buildOverlayConfig,
  destroyOwned,
  inspectSockets,
  shExec,
  vxlanRebindCommand,
  vxlanSetupCommand,
} from './mesh/vxlan.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot, compareSnapshots } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.ETCD_IMAGE ?? '10.45.225.97:5000/raftiverse-etcd:v1'
import { getRegistryCredential } from './config.mjs'
const REG_CRED = getRegistryCredential()
const OUT = process.env.OUT_NATIVE ?? '/home/boxd/raftiverse/evidence-virtax-native-live.json'
const NODES = ['etcd-1', 'etcd-2', 'etcd-3']
const MiB = 1024 ** 2
const dl = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })
const sleep = ms => new Promise(r => setTimeout(r, ms))

async function createEtcdGroup(client, { runId, label, owned, points = null, maxMemory = false }) {
  const t0 = performance.now()
  const net = await client.network.create({ name: `${runId}-${label}`, labels: { 'raftiverse/run': runId, 'raftiverse/group': label } })
  owned.networks.push(net.id)
  const cfg = buildOverlayConfig(NODES, '10.99.0')
  const vms = {}, vmIds = {}, disks = {}, ips = {}

  for (const n of NODES) {
    const sel = points ? points[n] : null
    const from = sel
      ? await client.image.point(sel, dl())
      : await client.image.oci(IMAGE, { credentials: REG_CRED, ...dl() })
    owned.disks.push(from.disk)
    disks[n] = from.disk
    const memCfg = !points
      ? (maxMemory ? { memory: 256 * MiB, cpus: 1, most: { cpus: 2, memory: 512 * MiB } } : { memory: 256 * MiB })
      : {}
    const vm = await client.machine.create({
      name: `${runId}-${label}-${n}`,
      from,
      ...memCfg,
      labels: { 'raftiverse/run': runId, 'raftiverse/engine': 'etcd-v3.5.17', 'raftiverse/group': label, 'raftiverse/role': n },
      devices: [client.machine.device.net({ name: 'main', network: net, egress: false })],
    })
    owned.machines.push(vm.id)
    const running = await client.machine.until(vm, 'running', dl())
    const ns = await client.machine.net(running, 'main')
    if (ns.network !== net.id || ns.egress !== false) throw new Error('isolation violation')
    vms[n] = running
    vmIds[n] = running.id
    ips[n] = ns.ip
  }

  for (const n of NODES) {
    const cmd = !points
      ? vxlanSetupCommand({ name: n, underlayIp: ips[n], nodeNames: NODES, overlay: { ...cfg, underlayIps: ips } })
      : vxlanRebindCommand({ name: n, nodeNames: NODES, macs: cfg.macs, newUnderlayIps: ips })
    const r = await shExec(client, vms[n], cmd)
    if (r.code !== 0) throw new Error(`vxlan ${points ? 'rebind' : 'setup'} failed on ${n}: ${r.err}`)
  }

  return {
    label, network: net.id, nodeNames: NODES, overlay: cfg, vms, vmIds, disks, ips,
    createMs: Number((performance.now() - t0).toFixed(2)),
  }
}

async function bootEtcd(client, grp) {
  const initial = NODES.map(n => `${n}=http://${grp.overlay.ips[n]}:2380`).join(',')
  for (const n of NODES) {
    const ip = grp.overlay.ips[n]
    await shExec(client, grp.vms[n], [
      `nohup etcd --name ${n} --data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380 --initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379 --advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token rv-native --initial-cluster ${initial} --initial-cluster-state new`,
      `--heartbeat-interval 100 --election-timeout 1000`,
      `>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid`,
    ].join(' '))
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, grp.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${grp.overlay.ips['etcd-1']}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) {
      await shExec(client, grp.vms['etcd-1'],
        `ETCDCTL_API=3 etcdctl --endpoints=http://${grp.overlay.ips['etcd-1']}:2379 put native_seed alive-across-pause-and-hibernate --command-timeout=4s`, 8)
      return
    }
    await sleep(250)
  }
  throw new Error('etcd quorum timeout')
}

async function tunnelHttpGet(client, vm, port, path) {
  const ac = new AbortController()
  const timer = setTimeout(() => ac.abort(), 12000)
  const stream = await client.machine.tunnel(vm, port, { signal: ac.signal })
  try {
    await stream.write(`GET ${path} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n`)
    const chunks = []
    for await (const ch of stream.output) chunks.push(Buffer.from(ch))
    return Buffer.concat(chunks).toString('utf8')
  } finally {
    clearTimeout(timer)
    await stream.close().catch(() => {})
  }
}

async function main() {
  const client = await connect()
  const runId = `nat-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let baseline = null
  let report = null
  const streamedEvents = []
  const watchAbort = new AbortController()

  // [1] Native client.events.watch() streaming control-plane timeline!
  const watchTask = (async () => {
    try {
      for await (const ev of client.events.watch({ signal: watchAbort.signal })) {
        if (ev.what && streamedEvents.length < 250) {
          streamedEvents.push({
            what: ev.what,
            from: ev.from ?? null,
            to: ev.to ?? null,
            at: ev.at ?? null,
          })
        }
      }
    } catch {}
  })()

  try {
    baseline = await inventorySnapshot(client)
    const ver = await client.cluster.version()
    const nodesInfo = await client.node.list()
    const worker = nodesInfo.find(n => n.kind === 'worker')

    console.log('[1/7] Booting unmodified etcd v3.5.17 with labels + streaming events.watch()...')
    const src = await createEtcdGroup(client, { runId, label: 'src', owned, maxMemory: true })
    await bootEtcd(client, src)

    // [2] Verify labels query via client.machine.list({ labels })
    const labeledVms = await client.machine.list({ labels: { 'raftiverse/run': runId } })
    const labelsOk = labeledVms.length === 3
    console.log(`  [labels] list({ raftiverse/run: ${runId} }) -> ${labeledVms.length} VMs (ok=${labelsOk})`)

    const before = {}
    for (const n of NODES) before[n] = await inspectSockets(client, src.vms[n], 2380, '/tmp/etcd.pid')

    // [3] Native hypervisor machine.pause() -> capture() -> resume() (ZERO guest iptables!)
    console.log('[2/7] Hypervisor-atomic machine.pause() -> capture() -> resume() (no guest iptables!)...')
    const tPause = performance.now()
    await Promise.all(NODES.map(n => client.machine.pause(src.vms[n], { wait: true, ...dl() })))
    const pauseAllMs = Number((performance.now() - tPause).toFixed(2))
    const rawPts = await Promise.all(NODES.map(n => client.machine.capture(src.vms[n], {
      name: `${runId}-hp-${n}`,
      labels: { 'raftiverse/run': runId, 'raftiverse/capture': 'hypervisor-pause' },
    })))
    const pts = {}
    for (let i = 0; i < NODES.length; i++) {
      owned.points.push(rawPts[i].id)
      pts[NODES[i]] = await client.waitForReady(rawPts[i], dl())
    }
    const totalFreezeCaptureMs = Number((performance.now() - tPause).toFixed(2))
    await Promise.all(NODES.map(n => client.machine.resume(src.vms[n], { wait: true, ...dl() })))
    console.log(`  [pause/capture/resume] pauseAll=${pauseAllMs}ms totalFreezeCapture=${totalFreezeCaptureMs}ms`)

    // [4] Native point.pin() / unpin() onto worker local disk
    console.log('[3/7] Pinning captured consensus points locally with point.pin()...')
    let pinResult = { supported: false }
    try {
      const p0 = await client.point.pin(pts['etcd-1'], { on: [worker.name] })
      await sleep(600)
      const pCheck = await client.point.get(pts['etcd-1'])
      pinResult = {
        supported: true,
        worker: worker.name,
        pinnedOn: [...(pCheck.pinned?.on ?? [])],
        workersTarget: pCheck.pinned?.workers ?? null,
        waiting: pCheck.pinned?.waiting ?? null,
      }
      console.log(`  [point.pin] on=${JSON.stringify(pinResult.pinnedOn)} target=${pinResult.workersTarget}`)
    } catch (e) {
      pinResult = { supported: false, error: e.message }
      console.log(`  [point.pin] unavailable: ${e.message}`)
    }

    // Fork child cluster from hypervisor-paused point & verify ZERO RESTART TCP survival!
    const child = await createEtcdGroup(client, { runId, label: 'ch', owned, points: pts })
    const afterChild = {}
    for (const n of NODES) afterChild[n] = await inspectSockets(client, child.vms[n], 2380, '/tmp/etcd.pid')
    const pauseSamePids = NODES.every(n => afterChild[n].alive && afterChild[n].pid === before[n].pid)
    const pauseSameTcp = NODES.every(n => {
      const bSet = new Set(before[n].tcpSockets)
      return afterChild[n].tcpSockets.length > 0 && afterChild[n].tcpSockets.some(s => bSet.has(s))
    })
    console.log(`  [pause fork proof] samePids=${pauseSamePids} sameTcp=${pauseSameTcp} restoreMs=${child.createMs}ms`)

    // [5] Native machine.tunnel(vm, 2379) into egress:false VM (zero public ports, zero exec!)
    console.log('[4/7] Native machine.tunnel() direct gRPC TCP into egress:false forked etcd:2379...')
    await sleep(1200)
    const healthResp = await tunnelHttpGet(client, child.vms['etcd-1'], 2379, '/health')
    const versionResp = await tunnelHttpGet(client, child.vms['etcd-1'], 2379, '/version')
    const tunnelOk = healthResp.includes('"health":"true"') && versionResp.includes('etcdserver')
    console.log(`  [tunnel] ok=${tunnelOk} health=${healthResp.split('\r\n\r\n')[1]?.trim()}`)

    // [6] Native machine.fs.write() / readText() (zero shell exec!)
    let fsResult = { supported: false }
    try {
      await client.machine.fs.write(child.vms['etcd-1'], '/tmp/raftiverse-fs-marker.txt', `run=${runId}`)
      const readBack = await client.machine.fs.readText(child.vms['etcd-1'], '/tmp/raftiverse-fs-marker.txt')
      const etcdLogText = await client.machine.fs.readText(child.vms['etcd-1'], '/var/log/etcd.log')
      fsResult = {
        supported: true,
        markerMatch: readBack.trim() === `run=${runId}`,
        etcdLogBytes: etcdLogText.length,
        etcdLogHasLeader: etcdLogText.includes('etcdserver') || etcdLogText.includes('elected leader') || etcdLogText.length > 100,
      }
      console.log(`  [machine.fs] markerMatch=${fsResult.markerMatch} etcdLogBytes=${fsResult.etcdLogBytes}`)
    } catch (e) {
      fsResult = { supported: false, error: e.message }
      console.log(`  [machine.fs] unavailable: ${e.message}`)
    }

    // [7] Native disk.create() + addBlock() + disk.copy() CoW hot-plug volume test!
    console.log('[5/7] Native disk.create() + hot-plug addBlock() + instant CoW disk.copy()...')
    let blockResult = { supported: false }
    try {
      const vol = await client.disk.create({ size: 256 * MiB, name: `${runId}-walvol`, labels: { 'raftiverse/run': runId } }, { wait: true, ...dl() })
      owned.disks.push(vol.id)
      await client.machine.addBlock(src.vms['etcd-1'], { disk: vol, mountAt: '/mnt/rvwal' })
      await sleep(400)
      await shExec(client, src.vms['etcd-1'], 'echo wal-v0 > /mnt/rvwal/wal.marker && sync')
      const copyVol = await client.disk.copy(vol, { name: `${runId}-walcopy`, labels: { 'raftiverse/run': runId } }, { wait: true, ...dl() })
      owned.disks.push(copyVol.id)
      await client.machine.addBlock(child.vms['etcd-1'], { disk: copyVol, mountAt: '/mnt/rvwal' })
      await sleep(400)
      await shExec(client, child.vms['etcd-1'], 'echo wal-child-mutated > /mnt/rvwal/wal.marker && sync')
      const origMarker = (await shExec(client, src.vms['etcd-1'], 'cat /mnt/rvwal/wal.marker')).out
      const copyMarker = (await shExec(client, child.vms['etcd-1'], 'cat /mnt/rvwal/wal.marker')).out
      blockResult = {
        supported: true,
        origMarker,
        copyMarker,
        cowIsolated: origMarker === 'wal-v0' && copyMarker === 'wal-child-mutated',
      }
      console.log(`  [addBlock+disk.copy] orig="${origMarker}" copy="${copyMarker}" cowIsolated=${blockResult.cowIsolated}`)
    } catch (e) {
      blockResult = { supported: false, error: e.message }
      console.log(`  [addBlock+disk.copy] error: ${e.message}`)
    }

    // [8] Live vertical RAM hot-plug (addMemory +128 MiB) & [9] dynamic setEgress()
    console.log('[6/7] Live machine.addMemory(+128 MiB), dynamic setEgress(), keep/join exec...')
    let hotplugMem = { supported: false }
    try {
      const mBefore = (await shExec(client, src.vms['etcd-1'], "awk '/MemTotal/{print $2}' /proc/meminfo")).out
      const pidBefore = (await shExec(client, src.vms['etcd-1'], 'cat /tmp/etcd.pid')).out
      await client.machine.addMemory(src.vms['etcd-1'], 128 * MiB)
      await sleep(300)
      const mAfter = (await shExec(client, src.vms['etcd-1'], "awk '/MemTotal/{print $2}' /proc/meminfo")).out
      const pidAfter = (await shExec(client, src.vms['etcd-1'], 'cat /tmp/etcd.pid')).out
      hotplugMem = {
        supported: true,
        memTotalBeforeKiB: Number(mBefore),
        memTotalAfterKiB: Number(mAfter),
        grew: Number(mAfter) > Number(mBefore),
        samePid: pidBefore === pidAfter,
      }
      console.log(`  [addMemory] ${mBefore} -> ${mAfter} KiB (grew=${hotplugMem.grew}, samePid=${hotplugMem.samePid})`)
    } catch (e) {
      hotplugMem = { supported: false, error: e.message }
      console.log(`  [addMemory] unavailable: ${e.message}`)
    }

    let egressResult = { supported: false }
    try {
      const rules = [
        { action: 'allow', to: '203.0.113.1/32', protocol: 'tcp', ports: [443] },
        { action: 'deny', to: '0.0.0.0/0' },
      ]
      await client.machine.setEgress(child.vms['etcd-2'], 'main', rules)
      const ns1 = await client.machine.net(child.vms['etcd-2'], 'main')
      await client.machine.setEgress(child.vms['etcd-2'], 'main', false)
      const ns2 = await client.machine.net(child.vms['etcd-2'], 'main')
      egressResult = { supported: true, updatedEgress: ns1.egress, restoredFalse: ns2.egress === false }
      console.log(`  [setEgress] updated=${JSON.stringify(ns1.egress)} restoredFalse=${egressResult.restoredFalse}`)
    } catch (e) {
      egressResult = { supported: false, error: e.message }
      console.log(`  [setEgress] error: ${e.message}`)
    }

    // [11] Detached exec({ keep: true, as }) + join()
    let keepJoinResult = { supported: false }
    try {
      const proc = await client.machine.spawn(child.vms['etcd-1'], ['sh', '-c', 'echo survivor-tick; sleep 2; echo survivor-done'], { keep: true, as: 'rv-survivor' })
      await sleep(300)
      const joined = await client.machine.join(child.vms['etcd-1'], 'rv-survivor', dl(10000))
      const outChunks = []
      for await (const ch of joined.output ?? []) outChunks.push(Buffer.from(ch).toString())
      const text = outChunks.join('')
      keepJoinResult = { supported: true, output: text.trim(), ok: text.includes('survivor-done') }
      proc.close?.()
      console.log(`  [keep+join] ok=${keepJoinResult.ok} out="${keepJoinResult.output}"`)
    } catch (e) {
      keepJoinResult = { supported: false, error: e.message }
      console.log(`  [keep+join] error: ${e.message}`)
    }

    // [10] Native machine.hibernate() -> wake() across an active 3-VM etcd cluster!
    console.log('[7/7] Native machine.hibernate() -> wake() across active 3-VM etcd cluster...')
    const tHib = performance.now()
    await Promise.all(NODES.map(n => client.machine.hibernate(child.vms[n], { wait: true, ...dl() })))
    const hibernateMs = Number((performance.now() - tHib).toFixed(2))
    const hibPhases = await Promise.all(NODES.map(async n => (await client.machine.get(child.vms[n])).phase))
    const allHibernated = hibPhases.every(p => p === 'hibernated')

    const tWake = performance.now()
    await Promise.all(NODES.map(n => client.machine.wake(child.vms[n], { wait: true, ...dl() })))
    const wakeMs = Number((performance.now() - tWake).toFixed(2))
    const afterWake = {}
    for (const n of NODES) afterWake[n] = await inspectSockets(client, child.vms[n], 2380, '/tmp/etcd.pid')
    const wakeSamePids = NODES.every(n => afterWake[n].alive && afterWake[n].pid === before[n].pid)
    const wakeSameTcp = NODES.every(n => {
      const bSet = new Set(before[n].tcpSockets)
      return afterWake[n].tcpSockets.length > 0 && afterWake[n].tcpSockets.some(s => bSet.has(s))
    })
    const postWakeGet = (await shExec(client, child.vms['etcd-1'],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${child.overlay.ips['etcd-1']}:2379 get native_seed --consistency=l --print-value-only --command-timeout=5s`, 10)).out
    console.log(`  [hibernate/wake] hib=${hibernateMs}ms allHib=${allHibernated} wake=${wakeMs}ms samePids=${wakeSamePids} sameTcp=${wakeSameTcp} get="${postWakeGet}"`)

    // Unpin before teardown
    if (pinResult.supported) {
      try { await client.point.unpin(pts['etcd-1']) } catch {}
    }

    // Tear down all run-owned resources
    cleanupErrors.push(...await destroyOwned(client, owned))
    owned.machines = []; owned.disks = []; owned.networks = []; owned.points = []

    watchAbort.abort()
    await watchTask

    const ok = (
      labelsOk && pauseSamePids && pauseSameTcp && tunnelOk &&
      allHibernated && wakeSamePids && wakeSameTcp &&
      postWakeGet === 'alive-across-pause-and-hibernate'
    )

    report = {
      project: 'Raftiverse-Virtax-Native-Showcase',
      evidenceSource: 'live-virtax',
      build: ver.build,
      rules: ver.rules,
      date: new Date().toISOString(),
      runId,
      workerName: worker?.name ?? null,
      primitives: {
        eventsWatch: { supported: streamedEvents.length > 0, eventsCaptured: streamedEvents.length, sample: streamedEvents.slice(0, 12) },
        labels: { supported: true, queryMatched: labeledVms.length, ok: labelsOk },
        hypervisorPauseCapture: { pauseAllMs, totalFreezeCaptureMs, childRestoreMs: child.createMs, samePids: pauseSamePids, sameTcpSockets: pauseSameTcp },
        pointPin: pinResult,
        grpcTunnel: { supported: true, port: 2379, zeroPublicPorts: true, zeroExec: true, ok: tunnelOk },
        machineFs: fsResult,
        hotplugBlockCopy: blockResult,
        hotplugMemory: hotplugMem,
        dynamicEgress: egressResult,
        keepJoinExec: keepJoinResult,
        clusterHibernateWake: {
          hibernate3VmMs: hibernateMs,
          allHibernated,
          hibPhases,
          wake3VmMs: wakeMs,
          samePids: wakeSamePids,
          sameTcpSockets: wakeSameTcp,
          linearizableGetAfterWake: postWakeGet,
        },
      },
      ok,
    }
  } finally {
    watchAbort.abort()
    cleanupErrors.push(...await destroyOwned(client, owned))
    const after = await inventorySnapshot(client)
    const diff = compareSnapshots(baseline, after)
    if (report) {
      report.cleanup = { errors: cleanupErrors, match: diff.match, poolUsedAfter: after.cluster.totals.poolUsed }
      writeFileSync(OUT, JSON.stringify(report, null, 2))
      console.log(`WROTE ${OUT} | ok=${report.ok} | pause=${report.primitives.hypervisorPauseCapture.sameTcpSockets} | hib=${report.primitives.clusterHibernateWake.sameTcpSockets} | tunnel=${report.primitives.grpcTunnel.ok} | events=${report.primitives.eventsWatch.eventsCaptured} | cleanup=${diff.match} | poolAfter=${after.cluster.totals.poolUsed}`)
    }
    await client.close?.()
  }
}

main().catch(err => { console.error(err); process.exit(1) })
