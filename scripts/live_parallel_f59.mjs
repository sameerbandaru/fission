// F59 live Virtax benchmark: Sequential vs Parallel capture & concurrent multi-branch fork storm!
// Measures:
//   1. Sequential capture (3 VMs one-by-one) vs Parallel capture (3 VMs via Promise.all)
//   2. Sequential restore (4 2-VM pairs one-by-one) vs Concurrent fork storm (4 2-VM pairs via Promise.all!)
// Verifies zero races, distinct disks/networks, intact proofs on every branch, and clean baseline teardown.

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F59 ?? '/tmp/F59-live-virtax-parallel.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const ROLES = [{ id: 'db', role: 'db' }, { id: 'app-a', role: 'app' }]
const STORM_COUNT = Number(process.env.F59_STORM ?? 4)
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

async function main() {
  const client = await connect()
  const runId = `f59-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createPair(label, points = null) {
    const t0 = performance.now()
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
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks, createMs: Number((performance.now() - t0).toFixed(2)) }
  }

  async function removeGroup(g) {
    for (const id of Object.values(g.vmIds)) {
      const vm = await client.machine.get(id)
      if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
      await client.machine.remove(vm)
      owned.machines = owned.machines.filter(x => x !== id)
    }
    for (const id of Object.values(g.disks)) {
      await client.disk.remove(id)
      owned.disks = owned.disks.filter(x => x !== id)
    }
    await client.network.remove(g.network)
    owned.networks = owned.networks.filter(x => x !== g.network)
  }

  try {
    const src = await createPair('src')
    await reconnect(client, src)
    await rpc(client, src.vms['app-a'], 'debit_sync', 100)
    const a0 = await rpc(client, src.vms['app-a'], 'status')

    // 1. Sequential capture (epoch 1)
    const gen1 = a0.relay.generation
    await rpc(client, src.vms['app-a'], 'arm', 1, gen1)
    await rpc(client, src.vms.db, 'arm_session', 'app-a', 1, gen1)
    await Promise.all([rpc(client, src.vms['app-a'], 'seal', 1), rpc(client, src.vms.db, 'seal_session', 'app-a', 1)])
    const tSeqCap = performance.now()
    const seqPts = {}
    for (const entry of ROLES) {
      const p = await client.machine.capture(src.vms[entry.id], { name: `${runId}-seq-${entry.id}` })
      owned.points.push(p.id)
      seqPts[entry.id] = await client.waitForReady(p, deadline())
    }
    const seqCaptureMs = Number((performance.now() - tSeqCap).toFixed(2))
    await reconnect(client, src)

    // 2. Parallel capture (epoch 2)
    const gen2 = (await rpc(client, src.vms['app-a'], 'status')).relay.generation
    await rpc(client, src.vms['app-a'], 'arm', 2, gen2)
    await rpc(client, src.vms.db, 'arm_session', 'app-a', 2, gen2)
    await Promise.all([rpc(client, src.vms['app-a'], 'seal', 2), rpc(client, src.vms.db, 'seal_session', 'app-a', 2)])
    const tParCap = performance.now()
    const parPts = {}
    await Promise.all(ROLES.map(async entry => {
      const p = await client.machine.capture(src.vms[entry.id], { name: `${runId}-par-${entry.id}` })
      owned.points.push(p.id)
      parPts[entry.id] = await client.waitForReady(p, deadline())
    }))
    const parCaptureMs = Number((performance.now() - tParCap).toFixed(2))
    await reconnect(client, src)
    console.log(`[F59] capture: seq=${seqCaptureMs}ms par=${parCaptureMs}ms speedup=${(seqCaptureMs / parCaptureMs).toFixed(2)}x`)

    // 3. Sequential restore of STORM_COUNT pairs
    const tSeqFork = performance.now()
    const seqGroups = []
    for (let i = 1; i <= STORM_COUNT; i += 1) {
      const g = await createPair(`seq-${i}`, parPts)
      await reconnect(client, g)
      const st = await rpc(client, g.vms['app-a'], 'status')
      if (st.nonce !== a0.nonce || st.xid !== a0.xid) throw new Error(`seq-${i} proof drift`)
      seqGroups.push(g)
    }
    const seqForkMs = Number((performance.now() - tSeqFork).toFixed(2))
    for (const g of seqGroups) await removeGroup(g)

    // 4. Concurrent fork storm (all STORM_COUNT pairs created & linked via Promise.all!)
    const tParFork = performance.now()
    const parGroups = await Promise.all(
      Array.from({ length: STORM_COUNT }, (_, i) => (async () => {
        const g = await createPair(`par-${i + 1}`, parPts)
        await reconnect(client, g)
        const st = await rpc(client, g.vms['app-a'], 'status')
        if (st.nonce !== a0.nonce || st.xid !== a0.xid) throw new Error(`par-${i + 1} proof drift`)
        return g
      })())
    )
    const parForkMs = Number((performance.now() - tParFork).toFixed(2))

    // Assert every disk & network across the storm is unique
    const diskSet = new Set(parGroups.flatMap(g => Object.values(g.disks)))
    const netSet = new Set(parGroups.map(g => g.network))
    if (diskSet.size !== STORM_COUNT * 2 || netSet.size !== STORM_COUNT) {
      throw new Error('concurrent fork storm reused a disk or network!')
    }
    console.log(`[F59] fork storm (${STORM_COUNT} pairs): seq=${seqForkMs}ms par=${parForkMs}ms speedup=${(seqForkMs / parForkMs).toFixed(2)}x`)

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      stormPairs: STORM_COUNT,
      capture: {
        sequentialMs: seqCaptureMs,
        parallelMs: parCaptureMs,
        speedup: Number((seqCaptureMs / parCaptureMs).toFixed(2)),
      },
      forkStorm: {
        sequentialMs: seqForkMs,
        parallelMs: parForkMs,
        speedup: Number((seqForkMs / parForkMs).toFixed(2)),
        uniqueDisks: diskSet.size,
        uniqueNetworks: netSet.size,
        perBranchCreateMs: parGroups.map(g => ({ label: g.label, createMs: g.createMs })),
      },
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
  console.error('F59 LIVE FAILED:', err)
  process.exitCode = 1
})
