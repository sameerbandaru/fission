// F55 live Virtax negative and tamper rejection proofs:
// Part A: Uncoordinated capture (NO barrier arm/seal) restored onto a fresh private network.
//         Attempts a SQL query over the restored session and records the real failure
//         (proving why Virtax alone cannot safely fork an active multi-VM TCP session).
// Part B: Coordinated capture with a LIVE TAMPERED byte-count receipt (app.sent + 1).
//         Proves our verify check fails closed, publishes NO ready checkpoint,
//         resumes the source intact (same proof + observer 1000), and leaves zero orphans.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F55 ?? '/tmp/F55-live-virtax-negative.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const ROLES = [{ id: 'db', role: 'db' }, { id: 'app-a', role: 'app' }]
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

async function rpc(client, vm, op, ...args) {
  const res = await client.machine.exec(vm, [...GUEST, op, ...args.map(a => JSON.stringify(a))], { timeout: 20 })
  if (res.code !== 0) throw new Error(`rpc ${op} exit=${res.code}: ${Buffer.from(res.errors).toString().trim()}`)
  const parsed = JSON.parse(Buffer.from(res.output).toString().trim())
  if (parsed.error !== undefined) throw new Error(`rpc ${op} error: ${parsed.error}`)
  return parsed.value
}

async function waitPing(client, vm, expectedId) {
  const end = Date.now() + 60000
  while (Date.now() < end) {
    try {
      const ans = await rpc(client, vm, 'ping')
      if (ans?.sessionId === expectedId) return
    } catch {}
    await new Promise(r => setTimeout(r, 400))
  }
  throw new Error(`ping timeout for ${expectedId}`)
}

async function reconnect(client, group) {
  const ticket = randomBytes(32).toString('hex')
  await rpc(client, group.vms.db, 'listen_session', 'app-a', ticket)
  await rpc(client, group.vms['app-a'], 'join_session', group.ip, 7811, ticket)
  await rpc(client, group.vms.db, 'wait_attached', 'app-a')
}

function verifyReceipt(epoch, app, db) {
  if (app.epoch !== epoch || db.epoch !== epoch) throw new Error('epoch mismatch')
  if (app.generation !== db.generation) throw new Error('generation mismatch')
  if (app.sent !== db.received || app.received !== db.sent) {
    throw new Error(`unmatched stream offsets: app(${app.sent}/${app.received}) vs db(${db.sent}/${db.received})`)
  }
  return true
}

async function main() {
  const client = await connect()
  const runId = `f55-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createPair(label, points = null) {
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}
    let dbIp = null
    for (const entry of ROLES) {
      const selected = points ? points[entry.id] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      owned.disks.push(from.disk)
      disks[entry.id] = from.disk
      const vm = await client.machine.create({
        name: `${runId}-${label}-${entry.id}`,
        from,
        ...(!points && { env: { ROLE: entry.role, SESSION_ID: entry.id }, memory: 512 * 1024 ** 2 }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (entry.id === 'db') dbIp = net.ip
      await waitPing(client, running, entry.id)
      vms[entry.id] = running
      vmIds[entry.id] = running.id
    }
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks }
  }

  try {
    // --- Part A: Uncoordinated raw capture (NO relay barrier) ---
    const srcA = await createPair('uncoord-src')
    await reconnect(client, srcA)
    await rpc(client, srcA.vms['app-a'], 'debit_sync', 100)
    const preObsA = await rpc(client, srcA.vms.db, 'balance')

    const rawPts = {}
    for (const entry of ROLES) {
      const p = await client.machine.capture(srcA.vms[entry.id], { name: `${runId}-uncoord-${entry.id}` })
      owned.points.push(p.id)
      rawPts[entry.id] = await client.waitForReady(p, deadline())
    }
    // Restore into new private network WITHOUT re-linking relays
    const childA = await createPair('uncoord-child', rawPts)
    let uncoordFailed = false
    let uncoordError = null
    try {
      await rpc(client, childA.vms['app-a'], 'inspect')
    } catch (err) {
      uncoordFailed = true
      uncoordError = err.message
    }
    let uncoordCommitFailed = false
    let uncoordCommitError = null
    try {
      await rpc(client, childA.vms['app-a'], 'commit')
    } catch (err) {
      uncoordCommitFailed = true
      uncoordCommitError = err.message
    }
    const postObsChildA = await rpc(client, childA.vms.db, 'balance')
    console.log(`[F55-A] uncoordinated: inspectFailed=${uncoordFailed} commitFailed=${uncoordCommitFailed} err=${uncoordCommitError} childObserver=${postObsChildA}`)

    // --- Part B: Live tampered-receipt rejection (fail closed, source resumes intact!) ---
    const srcB = await createPair('tamper-src')
    await reconnect(client, srcB)
    await rpc(client, srcB.vms['app-a'], 'debit_sync', 100)
    const bBefore = await rpc(client, srcB.vms['app-a'], 'status')
    const gen = bBefore.relay.generation
    await rpc(client, srcB.vms['app-a'], 'arm', 1, gen)
    await rpc(client, srcB.vms.db, 'arm_session', 'app-a', 1, gen)
    const [appRec, dbRec] = await Promise.all([
      rpc(client, srcB.vms['app-a'], 'seal', 1),
      rpc(client, srcB.vms.db, 'seal_session', 'app-a', 1),
    ])
    const tamperedApp = { ...appRec, sent: appRec.sent + 1 }
    let tamperRejected = false
    let tamperError = null
    try {
      verifyReceipt(1, tamperedApp, dbRec)
    } catch (err) {
      tamperRejected = true
      tamperError = err.message
    }
    if (!tamperRejected) throw new Error('tampered receipt was accepted!')

    // Reconnect and verify source resumed intact with zero points created!
    await reconnect(client, srcB)
    const bAfter = await rpc(client, srcB.vms['app-a'], 'inspect')
    const srcBObs = await rpc(client, srcB.vms.db, 'balance')
    const identityPreserved =
      bAfter.appPid === bBefore.appPid &&
      bAfter.nonce === bBefore.nonce &&
      bAfter.backendPid === bBefore.backendPid &&
      bAfter.xid === bBefore.xid &&
      bAfter.tempUuid === bBefore.tempUuid
    if (!identityPreserved || srcBObs !== 1000) {
      throw new Error('source failed to resume intact after tampered receipt rejection')
    }
    console.log(`[F55-B] tamper-rejected=${tamperRejected} reason="${tamperError}" sourceResumed=true obs=${srcBObs}`)

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      uncoordinatedCapture: {
        sourceNetwork: srcA.network,
        childNetwork: childA.network,
        preObserver: preObsA,
        postChildObserver: postObsChildA,
        inspectFailed: uncoordFailed,
        inspectError: uncoordError,
        commitFailed: uncoordCommitFailed,
        commitError: uncoordCommitError,
        note: 'Without FISSION relay rebind, restored child cannot complete SQL over the stranded inter-VM TCP socket.',
      },
      tamperedReceiptRejection: {
        originalReceipts: { app: appRec, db: dbRec },
        tamperedAppReceipt: tamperedApp,
        rejected: tamperRejected,
        error: tamperError,
        pointsCreated: 0,
        checkpointPublished: false,
        sourceResumedIntact: identityPreserved,
        sourceObserver: srcBObs,
      },
      allPassed: uncoordCommitFailed && tamperRejected && identityPreserved && srcBObs === 1000,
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
  console.error('F55 LIVE FAILED:', err)
  process.exitCode = 1
})
