// F43 & F49 live Virtax runner:
// - Creates 3-VM source universe (db, app-a, app-b) on a private egress-disabled network
// - app-a debits 100 and holds the row lock; app-b blocks attempting to debit 300
// - Verifies PostgreSQL lock graph wait edge (app-a -> app-b) while app-b control stays responsive
// - Seals BOTH relay sessions at epoch 1 and verifies reciprocal byte counts
// - Captures all 3 Virtax machines as independent Points, reconnects source, verifies continuity
// - Branches 3 full 3-VM child universes (up to 12 VMs simultaneously!) and measures real
//   Virtax memoryUsed/poolUsed + Linux /proc/meminfo MemAvailable at every step (F49)
// - Resolves the 3 divergent endings independently: 600, 700, 900
// - Rechecks source universe remains open/locked at 1000 with edgeCount === 1
// - Cleans up ONLY exact run-owned resource IDs in reverse dependency order and checks baseline

import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT_F43 = process.env.OUT_F43 ?? '/tmp/F43-live-virtax-contention.json'
const OUT_F49 = process.env.OUT_F49 ?? '/tmp/F49-live-virtax-cow.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const ROLES = [
  { id: 'db', role: 'db' },
  { id: 'app-a', role: 'app' },
  { id: 'app-b', role: 'app' },
]

const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

function readProcMem() {
  try {
    const raw = readFileSync('/proc/meminfo', 'utf8')
    const kb = key => {
      const m = new RegExp(`^${key}:\\s+(\\d+)\\s+kB$`, 'm').exec(raw)
      return m ? Number(m[1]) * 1024 : null
    }
    return { memTotalBytes: kb('MemTotal'), memAvailableBytes: kb('MemAvailable'), memFreeBytes: kb('MemFree') }
  } catch {
    return { memTotalBytes: null, memAvailableBytes: null, memFreeBytes: null }
  }
}

async function sampleCapacity(client, label, vmCount, pointCount) {
  const { cluster } = await inventorySnapshot(client, new Date())
  const t = cluster.totals
  const proc = readProcMem()
  const snap = {
    label,
    at: new Date().toISOString(),
    vmCount,
    pointCount,
    virtax: {
      machines: t.machines,
      memoryTotalBytes: t.memory,
      memoryUsedBytes: t.memoryUsed,
      poolTotalBytes: t.pool,
      poolUsedBytes: t.poolUsed,
    },
    linuxProc: proc,
  }
  console.log(`[F49] ${label}: vms=${vmCount} points=${pointCount} virtaxMemUsed=${t.memoryUsed} poolUsed=${t.poolUsed} linuxAvail=${proc.memAvailableBytes}`)
  return snap
}

async function rpc(client, vm, op, ...args) {
  const encoded = args.map(a => JSON.stringify(a))
  const res = await client.machine.exec(vm, [...GUEST, op, ...encoded], { timeout: 30 })
  if (res.code !== 0) {
    throw new Error(`rpc ${op} exit=${res.code}: ${Buffer.from(res.errors).toString().trim()}`)
  }
  const line = Buffer.from(res.output).toString().trim()
  const parsed = JSON.parse(line)
  if (parsed.error !== undefined) throw new Error(`rpc ${op} error: ${parsed.error}`)
  return parsed.value
}

async function waitPing(client, vm, expectedId, timeoutMs = 60000) {
  const end = Date.now() + timeoutMs
  let lastErr = null
  while (Date.now() < end) {
    try {
      const ans = await rpc(client, vm, 'ping')
      if (ans && ans.sessionId === expectedId) return ans
    } catch (err) {
      lastErr = err
    }
    await new Promise(r => setTimeout(r, 500))
  }
  throw new Error(`ping timeout for ${expectedId}: ${lastErr?.message ?? 'unknown'}`)
}

function compareLockGraphs(before, after) {
  const mismatches = []
  if (JSON.stringify(before.trackedPids) !== JSON.stringify(after.trackedPids)) {
    mismatches.push('trackedPids changed')
  }
  if (JSON.stringify(before.edges) !== JSON.stringify(after.edges)) {
    mismatches.push(`edges changed: ${JSON.stringify(before.edges)} != ${JSON.stringify(after.edges)}`)
  }
  for (const pid of before.trackedPids) {
    const k = String(pid)
    const b = before.sessions[k]
    const a = after.sessions[k]
    if (!b || !a) {
      mismatches.push(`missing session ${pid}`)
      continue
    }
    for (const field of ['state', 'waitEventType', 'waitEvent', 'backendXid']) {
      if (b[field] !== a[field]) {
        mismatches.push(`pid ${pid} ${field}: ${JSON.stringify(b[field])} != ${JSON.stringify(a[field])}`)
      }
    }
    if (JSON.stringify(b.blockingPids) !== JSON.stringify(a.blockingPids)) {
      mismatches.push(`pid ${pid} blockingPids changed`)
    }
  }
  return { match: mismatches.length === 0, mismatches }
}

function verifyReciprocal(epoch, sessionIds, appRecs, dbRecs) {
  const verified = {}
  for (const sid of sessionIds) {
    const a = appRecs[sid]
    const d = dbRecs[sid]
    if (a.epoch !== epoch || d.epoch !== epoch) throw new Error(`${sid} epoch mismatch`)
    if (a.generation !== d.generation) throw new Error(`${sid} generation mismatch`)
    if (a.sent !== d.received || a.received !== d.sent) {
      throw new Error(`${sid} byte mismatch: app=${a.sent}/${a.received} db=${d.sent}/${d.received}`)
    }
    verified[sid] = { epoch, generation: a.generation, appToDb: a.sent, dbToApp: a.received }
  }
  return verified
}

async function waitWaitEdge(client, dbVm, blockerPid, waiterPid, timeoutMs = 15000) {
  const end = Date.now() + timeoutMs
  let lastErr = null
  while (Date.now() < end) {
    try {
      return await rpc(client, dbVm, 'require_wait_edge', blockerPid, waiterPid)
    } catch (err) {
      lastErr = err
      await new Promise(r => setTimeout(r, 150))
    }
  }
  throw new Error(`wait edge ${blockerPid}->${waiterPid} timeout: ${lastErr?.message}`)
}

async function reconnectUniverse(client, group) {
  const port = 7811
  for (const sid of ['app-a', 'app-b']) {
    const ticket = randomBytes(32).toString('hex')
    await rpc(client, group.vms.db, 'listen_session', sid, ticket)
    await rpc(client, group.vms[sid], 'join_session', group.ip, port, ticket)
    await rpc(client, group.vms.db, 'wait_attached', sid)
  }
}

async function main() {
  const client = await connect()
  const runId = `f43-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const capacitySamples = []
  const cleanupErrors = []
  const startedAt = new Date().toISOString()

  async function createUniverse(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}
    const disks = {}
    const pointIds = {}
    let dbIp = null

    for (const entry of ROLES) {
      const selected = points ? points[entry.id] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) {
        throw new Error(`${label}/${entry.id} reused point boot disk`)
      }
      if (selected && from.point !== selected.id) {
        throw new Error(`${label}/${entry.id} wrong point mapping`)
      }
      owned.disks.push(from.disk)
      disks[entry.id] = from.disk
      pointIds[entry.id] = from.point ?? null

      const vm = await client.machine.create({
        name: `${runId}-${label}-${entry.id}`,
        from,
        ...(!points && {
          env: { ROLE: entry.role, SESSION_ID: entry.id },
          memory: 512 * 1024 ** 2,
        }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id) throw new Error(`${label}/${entry.id} wrong network`)
      if (net.egress !== false) throw new Error(`${label}/${entry.id} egress enabled`)
      if (entry.id === 'db') dbIp = net.ip
      await waitPing(client, running, entry.id)
      vms[entry.id] = running
      console.log(`[${label}] ${entry.id} vm=${running.id} disk=${from.disk} net=${network.id} ip=${net.ip}`)
    }

    const group = {
      label,
      network: network.id,
      ip: dbIp,
      vms,
      vmIds: Object.fromEntries(Object.entries(vms).map(([k, v]) => [k, v.id])),
      disks,
      points: pointIds,
      createMs: Number((performance.now() - t0).toFixed(2)),
    }
    return group
  }

  let report = null
  try {
    capacitySamples.push(await sampleCapacity(client, 'baseline', 0, 0))

    // 1. Provision 3-VM source universe
    const source = await createUniverse('source', null)
    await reconnectUniverse(client, source)
    const initBal = await rpc(client, source.vms.db, 'balance')
    if (initBal !== 1000) throw new Error(`expected initial balance 1000, got ${initBal}`)
    capacitySamples.push(await sampleCapacity(client, 'source-ready', 3, 0))

    // 2. Establish active lock contention: app-a debits 100 (holds lock), app-b blocks debiting 300
    const aDebit = await rpc(client, source.vms['app-a'], 'debit_sync', 100)
    if (aDebit.balance !== 900) throw new Error(`app-a balance ${aDebit.balance} != 900`)
    const aBefore = await rpc(client, source.vms['app-a'], 'status')
    const bBefore = await rpc(client, source.vms['app-b'], 'status')
    if (!aBefore.xid || !bBefore.xid) throw new Error('missing XIDs before contention')

    await rpc(client, source.vms['app-b'], 'debit_async', 300)
    const preGraph = await waitWaitEdge(client, source.vms.db, aBefore.backendPid, bBefore.backendPid)
    const bBlockedStatus = await rpc(client, source.vms['app-b'], 'status')
    if (bBlockedStatus.queryState !== 'running') {
      throw new Error(`expected app-b queryState=running, got ${bBlockedStatus.queryState}`)
    }
    const srcObsPre = await rpc(client, source.vms.db, 'balance')
    if (srcObsPre !== 1000) throw new Error(`source observer pre-capture ${srcObsPre} != 1000`)

    // 3. Coordinated multi-session barrier seal + capture all 3 VMs while blocked!
    const tPause = performance.now()
    const epoch = 1
    const gens = {}
    for (const sid of ['app-a', 'app-b']) {
      const appSt = (await rpc(client, source.vms[sid], 'status')).relay
      const dbSt = await rpc(client, source.vms.db, 'status', sid)
      if (appSt.generation !== dbSt.generation) throw new Error(`${sid} generation mismatch`)
      gens[sid] = appSt.generation
      await rpc(client, source.vms[sid], 'arm', epoch, gens[sid])
      await rpc(client, source.vms.db, 'arm_session', sid, epoch, gens[sid])
    }

    const appRecs = {}
    const dbRecs = {}
    await Promise.all(['app-a', 'app-b'].flatMap(sid => [
      rpc(client, source.vms[sid], 'seal', epoch).then(r => { appRecs[sid] = r }),
      rpc(client, source.vms.db, 'seal_session', sid, epoch).then(r => { dbRecs[sid] = r }),
    ]))
    const receipts = verifyReciprocal(epoch, ['app-a', 'app-b'], appRecs, dbRecs)
    console.log('[source] sealed receipts:', JSON.stringify(receipts))

    const rawPoints = {}
    const readyPoints = {}
    for (const entry of ROLES) {
      const p = await client.machine.capture(source.vms[entry.id], { name: `${runId}-${entry.id}-ep1` })
      owned.points.push(p.id)
      rawPoints[entry.id] = p
      const ready = await client.waitForReady(p, deadline())
      if (ready.failed || ready.doubtful || !ready.ready || ready.of !== source.vmIds[entry.id]) {
        throw new Error(`point ${entry.id} not ready/healthy`)
      }
      readyPoints[entry.id] = ready
      console.log(`[source] captured ${entry.id} point=${ready.id} boot=${ready.disks?.boot}`)
    }

    // Reconnect source and verify lock graph + identities survived capture pause
    await reconnectUniverse(client, source)
    const srcGraphAfterCapture = await rpc(client, source.vms.db, 'lock_graph', [aBefore.backendPid, bBefore.backendPid])
    const srcDiff = compareLockGraphs(preGraph, srcGraphAfterCapture)
    if (!srcDiff.match) throw new Error(`source lock graph drifted after capture: ${srcDiff.mismatches.join('; ')}`)
    const pauseMs = Number((performance.now() - tPause).toFixed(2))
    console.log(`[source] resumed intact in ${pauseMs} ms`)

    capacitySamples.push(await sampleCapacity(client, 'after-capture', 3, 3))

    // 4. Branch THREE full 3-VM universes (9 child VMs + 3 source = 12 VMs live simultaneously!)
    const branches = []
    const endings = ['a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit']
    for (let i = 0; i < endings.length; i += 1) {
      const ending = endings[i]
      const child = await createUniverse(`br-${i + 1}`, readyPoints)
      // Verify boot disks are completely distinct from source and point boot disks
      for (const entry of ROLES) {
        if (child.disks[entry.id] === source.disks[entry.id]) {
          throw new Error(`${ending}/${entry.id} reused source disk`)
        }
        if (child.disks[entry.id] === readyPoints[entry.id].disks?.boot) {
          throw new Error(`${ending}/${entry.id} reused point boot disk`)
        }
      }
      await reconnectUniverse(client, child)
      capacitySamples.push(await sampleCapacity(client, `branch-${i + 1}-restored`, 3 + (i + 1) * 3, 3))

      // Verify full identity + lock graph preservation BEFORE any resolution decision
      const aChild = await rpc(client, child.vms['app-a'], 'status')
      const bChild = await rpc(client, child.vms['app-b'], 'status')
      for (const field of ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']) {
        if (aChild[field] !== aBefore[field]) throw new Error(`${ending} app-a ${field} mismatch`)
        if (bChild[field] !== bBefore[field]) throw new Error(`${ending} app-b ${field} mismatch`)
      }
      if (bChild.queryState !== 'running') {
        throw new Error(`${ending} app-b queryState=${bChild.queryState}, expected running`)
      }
      const childGraph = await rpc(client, child.vms.db, 'lock_graph', [aBefore.backendPid, bBefore.backendPid])
      const graphDiff = compareLockGraphs(preGraph, childGraph)
      if (!graphDiff.match) throw new Error(`${ending} lock graph drifted: ${graphDiff.mismatches.join('; ')}`)
      const preObs = await rpc(client, child.vms.db, 'balance')
      if (preObs !== 1000) throw new Error(`${ending} pre-decision observer=${preObs} != 1000`)

      // Execute divergent ending
      let expectedBalance
      let bOutcome
      if (ending === 'a-commit-b-commit') {
        await rpc(client, child.vms['app-a'], 'commit')
        bOutcome = await rpc(client, child.vms['app-b'], 'wait_query', 10)
        if (bOutcome.state !== 'done' || bOutcome.result !== 600) {
          throw new Error(`${ending} unexpected B outcome: ${JSON.stringify(bOutcome)}`)
        }
        await rpc(client, child.vms['app-b'], 'commit')
        expectedBalance = 600
      } else if (ending === 'a-rollback-b-commit') {
        await rpc(client, child.vms['app-a'], 'rollback')
        bOutcome = await rpc(client, child.vms['app-b'], 'wait_query', 10)
        if (bOutcome.state !== 'done' || bOutcome.result !== 700) {
          throw new Error(`${ending} unexpected B outcome: ${JSON.stringify(bOutcome)}`)
        }
        await rpc(client, child.vms['app-b'], 'commit')
        expectedBalance = 700
      } else {
        const cancelled = await rpc(client, child.vms.db, 'cancel_backend', bBefore.backendPid)
        if (cancelled !== true) throw new Error(`${ending} pg_cancel_backend returned ${cancelled}`)
        bOutcome = await rpc(client, child.vms['app-b'], 'wait_query', 10)
        if (bOutcome.state !== 'cancelled') {
          throw new Error(`${ending} unexpected B outcome: ${JSON.stringify(bOutcome)}`)
        }
        await rpc(client, child.vms['app-a'], 'commit')
        expectedBalance = 900
      }

      const finalBalance = await rpc(client, child.vms.db, 'balance')
      if (finalBalance !== expectedBalance) {
        throw new Error(`${ending} finalBalance=${finalBalance} != ${expectedBalance}`)
      }
      const postGraph = await rpc(client, child.vms.db, 'lock_graph', [aBefore.backendPid, bBefore.backendPid])
      if (postGraph.summary.edgeCount !== 0) {
        throw new Error(`${ending} lock graph not cleared: edgeCount=${postGraph.summary.edgeCount}`)
      }
      console.log(`[${ending}] PASS finalBalance=${finalBalance} bState=${bOutcome.state} edges=0 createMs=${child.createMs}`)

      branches.push({
        ending,
        label: child.label,
        network: child.network,
        vms: child.vmIds,
        disks: child.disks,
        points: child.points,
        createMs: child.createMs,
        identitiesPreserved: true,
        lockGraphPreservedBeforeDecision: true,
        preDecisionObserver: preObs,
        expectedBalance,
        finalBalance,
        appBOutcome: bOutcome.state,
        finalEdgeCount: postGraph.summary.edgeCount,
      })
    }

    // 5. Recheck SOURCE universe STILL open, locked and untouched at 1000!
    const srcFinalObs = await rpc(client, source.vms.db, 'balance')
    const srcFinalGraph = await rpc(client, source.vms.db, 'lock_graph', [aBefore.backendPid, bBefore.backendPid])
    const srcFinalB = await rpc(client, source.vms['app-b'], 'status')
    if (srcFinalObs !== 1000) throw new Error(`source mutated: observer=${srcFinalObs}`)
    if (srcFinalGraph.summary.edgeCount !== 1) throw new Error(`source lock edge lost: ${srcFinalGraph.summary.edgeCount}`)
    if (srcFinalB.queryState !== 'running') throw new Error(`source app-b no longer blocked: ${srcFinalB.queryState}`)

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      startedAt,
      completedAt: new Date().toISOString(),
      maxSimultaneousVms: 12,
      pauseMs,
      source: {
        network: source.network,
        vms: source.vmIds,
        disks: source.disks,
        points: Object.fromEntries(Object.entries(readyPoints).map(([k, v]) => [k, v.id])),
        pointBootDisks: Object.fromEntries(Object.entries(readyPoints).map(([k, v]) => [k, v.disks.boot])),
        createMs: source.createMs,
        receipts,
        appA: { appPid: aBefore.appPid, nonce: aBefore.nonce, backendPid: aBefore.backendPid, xid: aBefore.xid, tempUuid: aBefore.tempUuid },
        appB: { appPid: bBefore.appPid, nonce: bBefore.nonce, backendPid: bBefore.backendPid, xid: bBefore.xid, tempUuid: bBefore.tempUuid },
        preCaptureLockEdge: preGraph.edges,
        postAllBranchesObserver: srcFinalObs,
        postAllBranchesEdgeCount: srcFinalGraph.summary.edgeCount,
        postAllBranchesAppBState: srcFinalB.queryState,
      },
      branches,
      allPassed: true,
    }
  } finally {
    const tClean = performance.now()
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
      try {
        await client.disk.remove(id)
      } catch (err) {
        cleanupErrors.push(`disk/${id}: ${err.message}`)
      }
    }
    for (const id of [...owned.networks].reverse()) {
      try {
        await client.network.remove(id)
      } catch (err) {
        cleanupErrors.push(`network/${id}: ${err.message}`)
      }
    }
    for (const id of [...owned.points].reverse()) {
      try {
        await client.point.remove(id)
      } catch (err) {
        cleanupErrors.push(`point/${id}: ${err.message}`)
      }
    }
    const cleanupMs = Number((performance.now() - tClean).toFixed(2))
    capacitySamples.push(await sampleCapacity(client, 'after-cleanup', 0, 0))

    if (report) {
      report.cleanup = { ok: cleanupErrors.length === 0, errors: cleanupErrors, cleanupMs }
      writeFileSync(OUT_F43, JSON.stringify(report, null, 2) + '\n')
    }

    const base = capacitySamples[0]
    const deltas = capacitySamples.map(s => ({
      label: s.label,
      vmCount: s.vmCount,
      pointCount: s.pointCount,
      virtaxMemoryUsedBytes: s.virtax.memoryUsedBytes,
      virtaxMemoryDeltaBytes: s.virtax.memoryUsedBytes - base.virtax.memoryUsedBytes,
      virtaxPoolUsedBytes: s.virtax.poolUsedBytes,
      virtaxPoolDeltaBytes: s.virtax.poolUsedBytes - base.virtax.poolUsedBytes,
      linuxMemAvailableBytes: s.linuxProc.memAvailableBytes,
      linuxMemConsumedDeltaBytes:
        base.linuxProc.memAvailableBytes !== null && s.linuxProc.memAvailableBytes !== null
          ? base.linuxProc.memAvailableBytes - s.linuxProc.memAvailableBytes
          : null,
    }))
    const f49 = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      logicalPerVmMemoryBytes: 512 * 1024 ** 2,
      cleanupMs,
      samples: capacitySamples,
      deltas,
    }
    writeFileSync(OUT_F49, JSON.stringify(f49, null, 2) + '\n')
    if (cleanupErrors.length > 0) {
      console.error('CLEANUP ERRORS:', cleanupErrors)
      process.exitCode = 1
    }
  }
}

main().catch(err => {
  console.error('F43 LIVE FAILED:', err)
  process.exitCode = 1
})
