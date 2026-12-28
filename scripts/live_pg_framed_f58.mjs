// F58 live Virtax proof: Real PostgreSQL wire protocol over FramedChannelEndpoint!
// Runs real psycopg SQL traffic (BEGIN, CREATE TEMP TABLE, UPDATE balance-100) through
// length-prefixed, CRC32-checksummed, monotonically sequenced, ACK-tracked frames across
// two Virtax microVMs. Pauses & advances epoch 1->2, captures BOTH VMs with Virtax, forks
// two child universes (commit -> 900, rollback -> 1000), verifies stale-epoch rejection
// and duplicate-frame suppression BEFORE bytes ever reach PostgreSQL, and rechecks source=1000.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PG_FRAMED_IMAGE ?? '10.45.225.97:5000/fission-guest:f58-phase4'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F58 ?? '/tmp/F58-live-virtax-pg-framed.json'
const GUEST = ['python3', '/opt/fission/pg_framed_guest.py', 'rpc']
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
      if (ans?.role === role) return
    } catch {}
    await new Promise(r => setTimeout(r, 400))
  }
  throw new Error(`ping timeout for ${role}`)
}

async function link(client, group, resume = false) {
  const ticket = randomBytes(32).toString('hex')
  await rpc(client, group.vms.db, 'listen', ticket, resume)
  await rpc(client, group.vms.app, 'join', group.ip, ticket, resume)
  await rpc(client, group.vms.db, 'wait_attached')
}

async function main() {
  const client = await connect()
  const runId = `f58-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createPair(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}
    let dbIp = null
    for (const role of ROLES) {
      const selected = points ? points[role] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) throw new Error('reused point boot disk')
      owned.disks.push(from.disk)
      disks[role] = from.disk
      const vm = await client.machine.create({
        name: `${runId}-${label}-${role}`,
        from,
        ...(!points && { env: { ROLE: role }, memory: 512 * 1024 ** 2 }),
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
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks, createMs: Number((performance.now() - t0).toFixed(2)) }
  }

  try {
    const src = await createPair('src')
    await link(client, src, false)
    const proof0 = await rpc(client, src.vms.app, 'inspect')
    if (proof0.balance !== 900) throw new Error(`initial balance ${proof0.balance} != 900`)
    if ((await rpc(client, src.vms.db, 'balance')) !== 1000) throw new Error('source observer != 1000')

    // Pause both framed PostgreSQL proxies concurrently and advance epoch 1 -> 2
    const [appCut, dbCut] = await Promise.all([
      rpc(client, src.vms.app, 'checkpoint', 2),
      rpc(client, src.vms.db, 'checkpoint', 2),
    ])
    console.log('[F58] cut:', JSON.stringify({ appSent: appCut.sentOffset, appRecv: appCut.receivedOffset, dbSent: dbCut.sentOffset, dbRecv: dbCut.receivedOffset }))
    if (appCut.sentOffset !== dbCut.receivedOffset || appCut.receivedOffset !== dbCut.sentOffset) {
      throw new Error('framed PG offsets non-reciprocal')
    }

    // Capture BOTH VMs in parallel
    const tCap = performance.now()
    const readyPoints = {}
    await Promise.all(ROLES.map(async role => {
      const p = await client.machine.capture(src.vms[role], { name: `${runId}-${role}-ep2` })
      owned.points.push(p.id)
      const ready = await client.waitForReady(p, deadline())
      if (ready.failed || ready.doubtful || !ready.ready) throw new Error(`point ${role} invalid`)
      readyPoints[role] = ready
    }))
    const captureMs = Number((performance.now() - tCap).toFixed(2))

    // Resume source with RESUME handshake
    await link(client, src, true)
    const srcProofAfter = await rpc(client, src.vms.app, 'inspect')
    if (srcProofAfter.xid !== proof0.xid || srcProofAfter.tempUuid !== proof0.tempUuid) {
      throw new Error('source proof drifted after framed cutover')
    }

    // Branch 1: inject stale epoch=1 + duplicate seq=1 BEFORE attaching -> resume -> inspect -> COMMIT (900)
    const br1 = await createPair('br1-commit', readyPoints)
    const stale = await rpc(client, br1.vms.db, 'inject_stale_epoch', 1, 1)
    const dup = await rpc(client, br1.vms.db, 'inject_duplicate', 2, 1, '')
    if (!stale.rejected || dup.delivered !== false || dup.duplicatesSuppressed !== 1) {
      throw new Error(`framed guard failed: stale=${JSON.stringify(stale)} dup=${JSON.stringify(dup)}`)
    }
    await link(client, br1, true)
    const p1 = await rpc(client, br1.vms.app, 'inspect')
    for (const k of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance']) {
      if (p1[k] !== proof0[k]) throw new Error(`br1 proof mismatch ${k}`)
    }
    await rpc(client, br1.vms.app, 'commit')
    const bal1 = await rpc(client, br1.vms.db, 'balance')
    if (bal1 !== 900) throw new Error(`br1 final balance ${bal1} != 900`)
    console.log('[F58] br1 COMMIT PASS balance=900 staleRejected=1 dupSuppressed=1')

    // Branch 2: resume -> inspect -> ROLLBACK (1000)
    const br2 = await createPair('br2-rollback', readyPoints)
    await link(client, br2, true)
    const p2 = await rpc(client, br2.vms.app, 'inspect')
    for (const k of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance']) {
      if (p2[k] !== proof0[k]) throw new Error(`br2 proof mismatch ${k}`)
    }
    await rpc(client, br2.vms.app, 'rollback')
    const bal2 = await rpc(client, br2.vms.db, 'balance')
    if (bal2 !== 1000) throw new Error(`br2 final balance ${bal2} != 1000`)
    console.log('[F58] br2 ROLLBACK PASS balance=1000')

    const srcFinalObs = await rpc(client, src.vms.db, 'balance')
    if (srcFinalObs !== 1000) throw new Error(`source mutated: ${srcFinalObs}`)

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      captureMs,
      source: {
        vms: src.vmIds,
        points: Object.fromEntries(Object.entries(readyPoints).map(([k, v]) => [k, v.id])),
        proof: proof0,
        cutOffsets: { appSent: appCut.sentOffset, appRecv: appCut.receivedOffset, dbSent: dbCut.sentOffset, dbRecv: dbCut.receivedOffset },
        finalObserver: srcFinalObs,
      },
      branches: [
        { label: 'br1-commit', vms: br1.vmIds, createMs: br1.createMs, staleEpochRejected: stale.rejected, duplicateSuppressed: dup.duplicatesSuppressed, proofMatched: true, finalObserver: bal1 },
        { label: 'br2-rollback', vms: br2.vmIds, createMs: br2.createMs, proofMatched: true, finalObserver: bal2 },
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
  console.error('F58 LIVE FAILED:', err)
  process.exitCode = 1
})
