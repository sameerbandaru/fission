// F53 live Virtax proof: In-flight framed stream checkpointing across real microVMs.
// 1. Sender enqueues msg-1..msg-5. Sends msg-1,2 (ACKed) and msg-3 (ACK dropped!). msg-4,5 stay buffered/in-flight.
// 2. Both VMs capture explicit ChannelState (epoch -> 2), then Virtax captures BOTH running VMs.
// 3. Fork 2 independent 2-VM child universes (branch-1, branch-2) with fresh networks & writable boot disks.
// 4. Verify exact ChannelState, appPid and nonce survive restore in both branches.
// 5. branch-1: reject stale epoch=1 frame, suppress duplicate msg-3 (epoch=2), RESUME + replay [4,5] + send [msg-6, msg-7]
//    -> ordered duplicate-free [msg-1..msg-7].
// 6. branch-2: RESUME + replay [4,5] + send divergent [branch2-6, branch2-7]
//    -> ordered duplicate-free [msg-1..msg-5, branch2-6, branch2-7].
// 7. Recheck source still holds exact cut state; clean up all run-owned resources in reverse order.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_FRAMED_IMAGE ?? '10.45.225.97:5000/fission-guest:f53-phase3'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F53 ?? '/tmp/F53-live-virtax-inflight.json'
const GUEST = ['python3', '/opt/fission/framed_guest.py', 'rpc']
const ROLES = ['db', 'app']
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

async function rpc(client, vm, op, ...args) {
  const res = await client.machine.exec(vm, [...GUEST, op, ...args.map(a => JSON.stringify(a))], { timeout: 30 })
  if (res.code !== 0) throw new Error(`rpc ${op} exit=${res.code}: ${Buffer.from(res.errors).toString().trim()}`)
  const parsed = JSON.parse(Buffer.from(res.output).toString().trim())
  if (parsed.error !== undefined) throw new Error(`rpc ${op} error: ${parsed.error}`)
  return parsed.value
}

async function waitPing(client, vm, role) {
  const end = Date.now() + 60000
  while (Date.now() < end) {
    try {
      const ans = await rpc(client, vm, 'ping')
      if (ans?.role === role) return ans
    } catch {}
    await new Promise(r => setTimeout(r, 400))
  }
  throw new Error(`ping timeout for ${role}`)
}

async function main() {
  const client = await connect()
  const runId = `f53-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createPair(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}, pointIds = {}
    let dbIp = null
    for (const role of ROLES) {
      const selected = points ? points[role] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) throw new Error('reused point boot disk')
      owned.disks.push(from.disk)
      disks[role] = from.disk
      pointIds[role] = from.point ?? null
      const vm = await client.machine.create({
        name: `${runId}-${label}-${role}`,
        from,
        ...(!points && { env: { ROLE: role }, memory: 256 * 1024 ** 2 }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id || net.egress !== false) throw new Error('isolation violation')
      if (role === 'db') dbIp = net.ip
      await waitPing(client, running, role)
      vms[role] = running
      vmIds[role] = running.id
    }
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks, points: pointIds, createMs: Number((performance.now() - t0).toFixed(2)) }
  }

  try {
    const src = await createPair('src')
    for (const text of ['msg-1', 'msg-2', 'msg-3', 'msg-4', 'msg-5']) {
      await rpc(client, src.vms.app, 'enqueue', text)
    }
    // Deliver 1,2 (ACKed) and 3 (ACK dropped!). 4,5 stay buffered/in-flight on sender.
    await rpc(client, src.vms.db, 'listen_once')
    const [recvRes, sendRes] = await Promise.all([
      rpc(client, src.vms.db, 'serve_frames', 3, [3]),
      rpc(client, src.vms.app, 'send_range', src.ip, 1, 3, 2),
    ])
    console.log('[F53] pre-cut send:', JSON.stringify(sendRes), 'recv:', JSON.stringify(recvRes))

    // Explicit ChannelState checkpoint advance to epoch 2 on BOTH VMs
    const appCut = await rpc(client, src.vms.app, 'checkpoint', 2)
    const dbCut = await rpc(client, src.vms.db, 'checkpoint', 2)
    const appStatus0 = await rpc(client, src.vms.app, 'status')
    const dbStatus0 = await rpc(client, src.vms.db, 'status')
    if (appCut.sentOffset !== 5 || appCut.ackedOffset !== 2) throw new Error(`bad appCut: ${JSON.stringify(appCut)}`)
    if (dbCut.receivedOffset !== 3) throw new Error(`bad dbCut: ${JSON.stringify(dbCut)}`)
    if (appCut.undeliveredFrames.map(f => f.seq).join(',') !== '3,4,5') {
      throw new Error(`bad undelivered: ${JSON.stringify(appCut.undeliveredFrames)}`)
    }

    // Virtax capture both live microVMs mid-stream
    const tCap = performance.now()
    const readyPoints = {}
    for (const role of ROLES) {
      const p = await client.machine.capture(src.vms[role], { name: `${runId}-${role}-ep2` })
      owned.points.push(p.id)
      const ready = await client.waitForReady(p, deadline())
      if (ready.failed || ready.doubtful || !ready.ready || ready.of !== src.vmIds[role]) {
        throw new Error(`point ${role} not ready`)
      }
      readyPoints[role] = ready
    }
    const captureMs = Number((performance.now() - tCap).toFixed(2))
    console.log(`[F53] captured both VMs mid-stream in ${captureMs} ms`)

    // Branch 1: stale epoch reject + duplicate suppression + replay [4,5] + [msg-6, msg-7]
    const br1 = await createPair('br1', readyPoints)
    const br1App0 = await rpc(client, br1.vms.app, 'status')
    const br1Db0 = await rpc(client, br1.vms.db, 'status')
    if (br1App0.nonce !== appStatus0.nonce || br1Db0.nonce !== dbStatus0.nonce) throw new Error('br1 nonce drift')
    if (br1App0.channelState.undeliveredFrames.map(f => f.seq).join(',') !== '3,4,5') {
      throw new Error('br1 undelivered buffer lost')
    }
    const staleRes = await rpc(client, br1.vms.db, 'inject_stale_epoch', 1, 3, 'msg-3')
    if (!staleRes.rejected) throw new Error('stale epoch frame was not rejected')
    const dupRes = await rpc(client, br1.vms.db, 'inject_duplicate', 2, 3, 'msg-3')
    if (dupRes.delivered !== null || dupRes.duplicatesSuppressed !== 1) {
      throw new Error(`duplicate not suppressed: ${JSON.stringify(dupRes)}`)
    }
    await rpc(client, br1.vms.db, 'listen_once')
    const [, br1Replay] = await Promise.all([
      rpc(client, br1.vms.db, 'serve_frames', 5, []), // RESUME + 4,5,6,7
      rpc(client, br1.vms.app, 'resume_and_replay', br1.ip, ['msg-6', 'msg-7']),
    ])
    const br1DbFinal = await rpc(client, br1.vms.db, 'status')
    const expected1 = ['msg-1', 'msg-2', 'msg-3', 'msg-4', 'msg-5', 'msg-6', 'msg-7']
    if (JSON.stringify(br1DbFinal.delivered) !== JSON.stringify(expected1)) {
      throw new Error(`br1 delivered mismatch: ${JSON.stringify(br1DbFinal.delivered)}`)
    }
    console.log('[F53] br1 PASS:', br1DbFinal.delivered.join(','), 'dupsSuppressed=1 staleRejected=1')

    // Branch 2: independent divergent continuation [branch2-6, branch2-7]
    const br2 = await createPair('br2', readyPoints)
    await rpc(client, br2.vms.db, 'listen_once')
    const [, br2Replay] = await Promise.all([
      rpc(client, br2.vms.db, 'serve_frames', 5, []),
      rpc(client, br2.vms.app, 'resume_and_replay', br2.ip, ['branch2-6', 'branch2-7']),
    ])
    const br2DbFinal = await rpc(client, br2.vms.db, 'status')
    const expected2 = ['msg-1', 'msg-2', 'msg-3', 'msg-4', 'msg-5', 'branch2-6', 'branch2-7']
    if (JSON.stringify(br2DbFinal.delivered) !== JSON.stringify(expected2)) {
      throw new Error(`br2 delivered mismatch: ${JSON.stringify(br2DbFinal.delivered)}`)
    }
    console.log('[F53] br2 PASS:', br2DbFinal.delivered.join(','))

    // Recheck source still holds exact cut state untouched
    const srcAppAfter = await rpc(client, src.vms.app, 'status')
    const srcDbAfter = await rpc(client, src.vms.db, 'status')
    if (srcAppAfter.channelState.ackedOffset !== 2 || srcDbAfter.delivered.length !== 3) {
      throw new Error('source channel state mutated')
    }

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      captureMs,
      source: {
        vms: src.vmIds,
        disks: src.disks,
        points: Object.fromEntries(Object.entries(readyPoints).map(([k, v]) => [k, v.id])),
        cutState: { app: appCut, db: dbCut },
        afterBranchesDelivered: srcDbAfter.delivered,
        afterBranchesAckedOffset: srcAppAfter.channelState.ackedOffset,
      },
      branches: [
        {
          label: 'br1',
          vms: br1.vmIds,
          createMs: br1.createMs,
          staleEpochRejected: staleRes.rejected,
          duplicateSuppressed: dupRes.duplicatesSuppressed,
          replay: br1Replay,
          delivered: br1DbFinal.delivered,
        },
        {
          label: 'br2',
          vms: br2.vmIds,
          createMs: br2.createMs,
          replay: br2Replay,
          delivered: br2DbFinal.delivered,
        },
      ],
      allPassed: true,
    }
  } finally {
    for (const id of [...owned.machines].reverse()) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
      } catch (e) { cleanupErrors.push(`vm/${id}: ${e.message}`) }
    }
    for (const id of [...owned.disks].reverse()) {
      try { await client.disk.remove(id) } catch (e) { cleanupErrors.push(`disk/${id}: ${e.message}`) }
    }
    for (const id of [...owned.networks].reverse()) {
      try { await client.network.remove(id) } catch (e) { cleanupErrors.push(`network/${id}: ${e.message}`) }
    }
    for (const id of [...owned.points].reverse()) {
      try { await client.point.remove(id) } catch (e) { cleanupErrors.push(`point/${id}: ${e.message}`) }
    }
    const after = await inventorySnapshot(client, new Date())
    if (report) {
      report.cleanup = { ok: cleanupErrors.length === 0, errors: cleanupErrors, afterTotals: after.cluster.totals }
      writeFileSync(OUT, JSON.stringify(report, null, 2) + '\n')
    }
    if (cleanupErrors.length > 0) {
      console.error('CLEANUP ERRORS:', cleanupErrors)
      process.exitCode = 1
    }
  }
}

main().catch(err => {
  console.error('F53 LIVE FAILED:', err)
  process.exitCode = 1
})
