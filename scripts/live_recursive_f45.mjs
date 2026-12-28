// F45 live Virtax recursive branching proof (depth 2, active lock contention preserved across generations!):
//   source (3 VMs, debit 100 + blocked 300)
//     -> cp-1 (epoch 1, 3 points)
//       -> universe-A (3 VMs, generation 2, still blocked!)
//         -> cp-2 (epoch 2, 3 NEW points captured from restored universe-A!)
//           -> universe-A1 (a-commit-b-commit -> 600)
//           -> universe-A2 (cancel-b-a-commit -> 900)
// Verifies source AND universe-A both remain blocked at 1000 with edgeCount === 1,
// then removes every exact run-owned resource in reverse dependency order.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT_F45 = process.env.OUT_F45 ?? '/tmp/F45-live-virtax-recursive.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const ROLES = [
  { id: 'db', role: 'db' },
  { id: 'app-a', role: 'app' },
  { id: 'app-b', role: 'app' },
]

const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

async function rpc(client, vm, op, ...args) {
  const res = await client.machine.exec(vm, [...GUEST, op, ...args.map(a => JSON.stringify(a))], { timeout: 30 })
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
    await new Promise(r => setTimeout(r, 500))
  }
  throw new Error(`ping timeout for ${expectedId}`)
}

async function waitWaitEdge(client, dbVm, aPid, bPid) {
  const end = Date.now() + 15000
  while (Date.now() < end) {
    try {
      return await rpc(client, dbVm, 'require_wait_edge', aPid, bPid)
    } catch {
      await new Promise(r => setTimeout(r, 150))
    }
  }
  throw new Error(`wait edge timeout ${aPid}->${bPid}`)
}

async function reconnect(client, group) {
  for (const sid of ['app-a', 'app-b']) {
    const ticket = randomBytes(32).toString('hex')
    await rpc(client, group.vms.db, 'listen_session', sid, ticket)
    await rpc(client, group.vms[sid], 'join_session', group.ip, 7811, ticket)
    await rpc(client, group.vms.db, 'wait_attached', sid)
  }
}

async function sealAndCapture(client, owned, group, runId, label, epoch) {
  const appRecs = {}
  const dbRecs = {}
  for (const sid of ['app-a', 'app-b']) {
    const gen = (await rpc(client, group.vms[sid], 'status')).relay.generation
    const dbGen = (await rpc(client, group.vms.db, 'status', sid)).generation
    if (gen !== dbGen) throw new Error(`${label}/${sid} gen mismatch ${gen} != ${dbGen}`)
    await rpc(client, group.vms[sid], 'arm', epoch, gen)
    await rpc(client, group.vms.db, 'arm_session', sid, epoch, gen)
  }
  await Promise.all(['app-a', 'app-b'].flatMap(sid => [
    rpc(client, group.vms[sid], 'seal', epoch).then(r => { appRecs[sid] = r }),
    rpc(client, group.vms.db, 'seal_session', sid, epoch).then(r => { dbRecs[sid] = r }),
  ]))
  const receipts = {}
  for (const sid of ['app-a', 'app-b']) {
    const a = appRecs[sid], d = dbRecs[sid]
    if (a.epoch !== epoch || d.epoch !== epoch || a.generation !== d.generation || a.sent !== d.received || a.received !== d.sent) {
      throw new Error(`${label}/${sid} non-reciprocal receipts`)
    }
    receipts[sid] = { epoch, generation: a.generation, appToDb: a.sent, dbToApp: a.received }
  }
  const readyPoints = {}
  for (const entry of ROLES) {
    const p = await client.machine.capture(group.vms[entry.id], { name: `${runId}-${label}-${entry.id}-ep${epoch}` })
    owned.points.push(p.id)
    const ready = await client.waitForReady(p, deadline())
    if (ready.failed || ready.doubtful || !ready.ready || ready.of !== group.vmIds[entry.id]) {
      throw new Error(`${label}/${entry.id} point invalid`)
    }
    readyPoints[entry.id] = ready
  }
  await reconnect(client, group)
  return { receipts, readyPoints }
}

async function main() {
  const client = await connect()
  const runId = `f45-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createUniverse(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, disks = {}, pointIds = {}
    let dbIp = null
    for (const entry of ROLES) {
      const selected = points ? points[entry.id] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) throw new Error('reused point boot disk')
      owned.disks.push(from.disk)
      disks[entry.id] = from.disk
      pointIds[entry.id] = from.point ?? null
      const vm = await client.machine.create({
        name: `${runId}-${label}-${entry.id}`,
        from,
        ...(!points && { env: { ROLE: entry.role, SESSION_ID: entry.id }, memory: 512 * 1024 ** 2 }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id || net.egress !== false) throw new Error('isolation violation')
      if (entry.id === 'db') dbIp = net.ip
      await waitPing(client, running, entry.id)
      vms[entry.id] = running
    }
    return {
      label,
      network: network.id,
      ip: dbIp,
      vms,
      vmIds: Object.fromEntries(Object.entries(vms).map(([k, v]) => [k, v.id])),
      disks,
      points: pointIds,
      createMs: Number((performance.now() - t0).toFixed(2)),
    }
  }

  try {
    // Depth 0: source
    const source = await createUniverse('src')
    await reconnect(client, source)
    await rpc(client, source.vms['app-a'], 'debit_sync', 100)
    const a0 = await rpc(client, source.vms['app-a'], 'status')
    const b0 = await rpc(client, source.vms['app-b'], 'status')
    await rpc(client, source.vms['app-b'], 'debit_async', 300)
    await waitWaitEdge(client, source.vms.db, a0.backendPid, b0.backendPid)

    // Capture cp-1 (epoch 1)
    const cp1 = await sealAndCapture(client, owned, source, runId, 'cp1', 1)
    console.log('[F45] cp-1 captured epoch=1', JSON.stringify(cp1.receipts))

    // Depth 1: universe-A (still blocked!)
    const envA = await createUniverse('envA', cp1.readyPoints)
    await reconnect(client, envA)
    const a1 = await rpc(client, envA.vms['app-a'], 'status')
    const b1 = await rpc(client, envA.vms['app-b'], 'status')
    for (const f of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']) {
      if (a1[f] !== a0[f] || b1[f] !== b0[f]) throw new Error(`envA ${f} drift`)
    }
    if (b1.queryState !== 'running') throw new Error('envA app-b not blocked')

    // Capture cp-2 (epoch 2) directly from RESTORED universe-A!
    const cp2 = await sealAndCapture(client, owned, envA, runId, 'cp2', 2)
    console.log('[F45] cp-2 captured from universe-A epoch=2', JSON.stringify(cp2.receipts))

    // Depth 2: grandchild A1 (commit+commit -> 600) and grandchild A2 (cancel-B+commit -> 900)
    const envA1 = await createUniverse('envA1', cp2.readyPoints)
    await reconnect(client, envA1)
    const aA1 = await rpc(client, envA1.vms['app-a'], 'status')
    const bA1 = await rpc(client, envA1.vms['app-b'], 'status')
    for (const f of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']) {
      if (aA1[f] !== a0[f] || bA1[f] !== b0[f]) throw new Error(`envA1 ${f} drift`)
    }
    await rpc(client, envA1.vms['app-a'], 'commit')
    const bA1Out = await rpc(client, envA1.vms['app-b'], 'wait_query', 10)
    if (bA1Out.state !== 'done' || bA1Out.result !== 600) throw new Error('envA1 B mismatch')
    await rpc(client, envA1.vms['app-b'], 'commit')
    const balA1 = await rpc(client, envA1.vms.db, 'balance')
    console.log('[F45] universe-A1 PASS balance=', balA1)

    const envA2 = await createUniverse('envA2', cp2.readyPoints)
    await reconnect(client, envA2)
    const aA2 = await rpc(client, envA2.vms['app-a'], 'status')
    const bA2 = await rpc(client, envA2.vms['app-b'], 'status')
    for (const f of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']) {
      if (aA2[f] !== a0[f] || bA2[f] !== b0[f]) throw new Error(`envA2 ${f} drift`)
    }
    await rpc(client, envA2.vms.db, 'cancel_backend', b0.backendPid)
    const bA2Out = await rpc(client, envA2.vms['app-b'], 'wait_query', 10)
    if (bA2Out.state !== 'cancelled') throw new Error('envA2 B not cancelled')
    await rpc(client, envA2.vms['app-a'], 'commit')
    const balA2 = await rpc(client, envA2.vms.db, 'balance')
    console.log('[F45] universe-A2 PASS balance=', balA2)

    // Verify BOTH source (depth 0) AND universe-A (depth 1) remained untouched & locked!
    const srcObs = await rpc(client, source.vms.db, 'balance')
    const envAObs = await rpc(client, envA.vms.db, 'balance')
    const srcEdges = (await rpc(client, source.vms.db, 'lock_graph', [a0.backendPid, b0.backendPid])).summary.edgeCount
    const envAEdges = (await rpc(client, envA.vms.db, 'lock_graph', [a0.backendPid, b0.backendPid])).summary.edgeCount
    if (srcObs !== 1000 || envAObs !== 1000 || srcEdges !== 1 || envAEdges !== 1) {
      throw new Error(`ancestor mutated: src=${srcObs}/${srcEdges} envA=${envAObs}/${envAEdges}`)
    }

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      maxDepth: 2,
      maxSimultaneousVms: 12,
      identitiesPreservedAcrossAllGenerations: true,
      lineage: {
        source: { vms: source.vmIds, observer: srcObs, edgeCount: srcEdges },
        cp1: { epoch: 1, points: Object.fromEntries(Object.entries(cp1.readyPoints).map(([k, v]) => [k, v.id])), receipts: cp1.receipts },
        universeA: { vms: envA.vmIds, createMs: envA.createMs, observer: envAObs, edgeCount: envAEdges },
        cp2: { epoch: 2, points: Object.fromEntries(Object.entries(cp2.readyPoints).map(([k, v]) => [k, v.id])), receipts: cp2.receipts },
        universeA1: { vms: envA1.vmIds, createMs: envA1.createMs, ending: 'a-commit-b-commit', finalBalance: balA1 },
        universeA2: { vms: envA2.vmIds, createMs: envA2.createMs, ending: 'cancel-b-a-commit', finalBalance: balA2 },
      },
      allPassed: true,
    }
  } finally {
    for (const id of [...owned.machines].reverse()) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
      } catch (err) {
        cleanupErrors.push(`vm/${id}: ${err.message}`)
      }
    }
    for (const id of [...owned.disks].reverse()) {
      try { await client.disk.remove(id) } catch (err) { cleanupErrors.push(`disk/${id}: ${err.message}`) }
    }
    for (const id of [...owned.networks].reverse()) {
      try { await client.network.remove(id) } catch (err) { cleanupErrors.push(`network/${id}: ${err.message}`) }
    }
    for (const id of [...owned.points].reverse()) {
      try { await client.point.remove(id) } catch (err) { cleanupErrors.push(`point/${id}: ${err.message}`) }
    }
    const after = await inventorySnapshot(client, new Date())
    if (report) {
      report.cleanup = { ok: cleanupErrors.length === 0, errors: cleanupErrors, afterTotals: after.cluster.totals }
      writeFileSync(OUT_F45, JSON.stringify(report, null, 2) + '\n')
    }
    if (cleanupErrors.length > 0) {
      console.error('CLEANUP ERRORS:', cleanupErrors)
      process.exitCode = 1
    }
  }
}

main().catch(err => {
  console.error('F45 LIVE FAILED:', err)
  process.exitCode = 1
})
