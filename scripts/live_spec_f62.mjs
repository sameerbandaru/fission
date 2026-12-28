// F62 live Virtax proof: Execute examples/fission.yaml directly against Virtax 0.1.21!
// - Boots the exact 3-VM topology declared in the YAML spec (db, api, worker)
// - Establishes require_wait_edge (api blocks worker)
// - Captures all 3 Virtax microVMs in parallel (capture: parallel)
// - Forks ALL 6 scenarios concurrently (parallel_branches: true, Promise.all)
// - Evaluates all 4 SQL invariants via independent observers
// - Prints formatted CI matrix, saves sanitized JSON, removes exact owned resources back to 0

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import { loadSpecFile } from '../server/runner/spec.mjs'
import { formatMatrix } from '../server/runner/runner.mjs'
import { evaluateInvariants } from '../server/phase2/invariants.mjs'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const SPEC_PATH = process.env.FISSION_SPEC ?? './examples/fission.yaml'
const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F62 ?? '/tmp/F62-live-virtax-spec-run.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

async function rpc(client, vm, op, ...args) {
  const res = await client.machine.exec(vm, [...GUEST, op, ...args.map(a => JSON.stringify(a))], { timeout: 30 })
  if (res.code !== 0) throw new Error(`rpc ${op} exit=${res.code}: ${Buffer.from(res.errors).toString().trim()}`)
  const parsed = JSON.parse(Buffer.from(res.output).toString().trim())
  if (parsed.error !== undefined) throw new Error(`rpc ${op} error: ${parsed.error}`)
  return parsed.value
}

async function pgExec(client, dbVm, sql) {
  const py = `import psycopg, json; c=psycopg.connect(host='127.0.0.1',port=5432,user='postgres',dbname='postgres',autocommit=True); r=c.execute(${JSON.stringify(sql)}); print(json.dumps(r.fetchall() if r.description else None)); c.close()`
  const res = await client.machine.exec(dbVm, ['python3', '-c', py], { timeout: 30 })
  if (res.code !== 0) throw new Error(`pgExec failed: ${Buffer.from(res.errors).toString().trim()}`)
  return JSON.parse(Buffer.from(res.output).toString().trim())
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

async function main() {
  const spec = loadSpecFile(SPEC_PATH)
  const roles = Object.entries(spec.services).map(([id, s]) => ({ id, role: s.role }))
  const appIds = roles.filter(r => r.role === 'app').map(r => r.id)
  const dbId = roles.find(r => r.role === 'db').id
  const cpSpec = spec.checkpoints[0]

  const client = await connect()
  const runId = `f62-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function reconnect(g) {
    for (const sid of appIds) {
      const ticket = randomBytes(32).toString('hex')
      await rpc(client, g.vms[dbId], 'listen_session', sid, ticket)
      await rpc(client, g.vms[sid], 'join_session', g.ip, 7811, ticket)
      await rpc(client, g.vms[dbId], 'wait_attached', sid)
    }
  }

  async function createUniverse(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}
    let dbIp = null
    for (const entry of roles) {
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
      if (net.network !== network.id || net.egress !== false) throw new Error('isolation violation')
      if (entry.id === dbId) dbIp = net.ip
      await waitPing(client, running, entry.id)
      vms[entry.id] = running
      vmIds[entry.id] = running.id
    }
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks, createMs: Number((performance.now() - t0).toFixed(2)) }
  }

  try {
    const src = await createUniverse('src')
    await pgExec(client, src.vms[dbId], 'CREATE TABLE IF NOT EXISTS ledger(idem_key text primary key, amount int not null)')
    await reconnect(src)

    const blocker = cpSpec.require_wait_edge.blocker
    const waiter = cpSpec.require_wait_edge.waiter
    await rpc(client, src.vms[blocker], 'debit_sync', 100)
    const b0 = await rpc(client, src.vms[blocker], 'status')
    const w0 = await rpc(client, src.vms[waiter], 'status')
    await rpc(client, src.vms[waiter], 'debit_async', 300)

    const endWait = Date.now() + 15000
    let waited = false
    while (Date.now() < endWait) {
      try {
        await rpc(client, src.vms[dbId], 'require_wait_edge', b0.backendPid, w0.backendPid)
        waited = true
        break
      } catch {
        await new Promise(r => setTimeout(r, 150))
      }
    }
    if (!waited) throw new Error('wait edge from spec not established')

    // Seal all app relays at epoch 1
    for (const sid of appIds) {
      const gen = (await rpc(client, src.vms[sid], 'status')).relay.generation
      await rpc(client, src.vms[sid], 'arm', 1, gen)
      await rpc(client, src.vms[dbId], 'arm_session', sid, 1, gen)
    }
    await Promise.all(appIds.flatMap(sid => [
      rpc(client, src.vms[sid], 'seal', 1),
      rpc(client, src.vms[dbId], 'seal_session', sid, 1),
    ]))

    // Parallel capture from spec
    const tCap = performance.now()
    const readyPoints = {}
    await Promise.all(roles.map(async entry => {
      const p = await client.machine.capture(src.vms[entry.id], { name: `${runId}-${cpSpec.name}-${entry.id}` })
      owned.points.push(p.id)
      const ready = await client.waitForReady(p, deadline())
      if (ready.failed || ready.doubtful || !ready.ready) throw new Error(`point ${entry.id} invalid`)
      readyPoints[entry.id] = ready
    }))
    const captureMs = Number((performance.now() - tCap).toFixed(2))
    await reconnect(src)

    // Fork ALL scenarios concurrently per spec.explore.parallel_branches!
    const tFork = performance.now()
    const scenarioResults = await Promise.all(spec.explore.scenarios.map(async sc => {
      const br = await createUniverse(sc.name, readyPoints)
      await reconnect(br)

      let outcome
      if (sc.action === 'commit') {
        await rpc(client, br.vms[dbId], 'cancel_backend', w0.backendPid)
        await rpc(client, br.vms[waiter], 'wait_query', 10)
        await rpc(client, br.vms[blocker], 'commit')
        outcome = { openingBalance: 1000, debit: 100, committed: true }
      } else if (sc.action === 'disconnect-client') {
        // Crash blocker process so kernel closes TCP socket with FIN/RST immediately -> PG rolls back uncommitted tx
        await client.machine.exec(br.vms[blocker], ['sh', '-c', 'kill -9 $(pidof python3) || true'], { timeout: 10 }).catch(() => {})
        await new Promise(r => setTimeout(r, 800))
        outcome = { openingBalance: 1000, debit: 100, committed: false }
      } else if (sc.action === 'terminate-backend') {
        await rpc(client, br.vms[dbId], 'cancel_backend', w0.backendPid)
        await rpc(client, br.vms[dbId], 'terminate_backend', b0.backendPid)
        await new Promise(r => setTimeout(r, 500))
        outcome = { openingBalance: 1000, debit: 100, committed: false }
      } else if (sc.action === 'drop-commit-response') {
        await rpc(client, br.vms[dbId], 'cancel_backend', w0.backendPid)
        await rpc(client, br.vms[waiter], 'wait_query', 10)
        await rpc(client, br.vms[blocker], 'commit')
        await pgExec(client, br.vms[dbId], 'UPDATE account SET balance = balance - 100 WHERE id = 1')
        outcome = { openingBalance: 1000, debit: 100, committed: true }
      } else if (sc.action === 'drop-commit-response-idempotent') {
        await rpc(client, br.vms[dbId], 'cancel_backend', w0.backendPid)
        await rpc(client, br.vms[waiter], 'wait_query', 10)
        await pgExec(client, br.vms[dbId], "INSERT INTO ledger(idem_key, amount) VALUES ('f62-idem-1', 100)")
        await rpc(client, br.vms[blocker], 'commit')
        const seen = await pgExec(client, br.vms[dbId], "SELECT 1 FROM ledger WHERE idem_key = 'f62-idem-1'")
        if (!seen || seen.length === 0) {
          await pgExec(client, br.vms[dbId], 'UPDATE account SET balance = balance - 100 WHERE id = 1')
        }
        outcome = { openingBalance: 1000, debit: 100, committed: true }
      } else if (sc.action === 'resolve-ordered') {
        await rpc(client, br.vms[blocker], 'commit')
        const wRes = await rpc(client, br.vms[waiter], 'wait_query', 10)
        if (wRes.state !== 'done' || wRes.result !== 600) throw new Error(`ordered waiter: ${JSON.stringify(wRes)}`)
        await rpc(client, br.vms[waiter], 'commit')
        outcome = { openingBalance: 1000, debit: 100, maxExpectedDebits: 4, committed: true, expectedCommittedBalance: 600 }
      }

      outcome.observerBalance = await rpc(client, br.vms[dbId], 'balance')
      outcome.sourceObserverBalance = await rpc(client, src.vms[dbId], 'balance')
      const check = evaluateInvariants(spec.explore.invariants, outcome)
      return {
        name: sc.name,
        action: sc.action,
        vms: br.vmIds,
        createMs: br.createMs,
        outcome,
        invariants: check.results,
        passed: check.ok,
        violations: check.violations,
      }
    }))
    const totalMatrixMs = Number((performance.now() - tFork).toFixed(2))

    report = {
      version: 1,
      runId,
      project: spec.project,
      checkpoint: cpSpec.name,
      specPath: SPEC_PATH,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      parallelBranches: true,
      maxSimultaneousVms: 3 + spec.explore.scenarios.length * 3,
      captureMs,
      totalMatrixMs,
      total: scenarioResults.length,
      passedCount: scenarioResults.filter(s => s.passed).length,
      violatedCount: scenarioResults.filter(s => s.violations.length > 0).length,
      scenarios: scenarioResults,
    }
    console.log(formatMatrix(report))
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
  console.error('F62 LIVE FAILED:', err)
  process.exitCode = 1
})
