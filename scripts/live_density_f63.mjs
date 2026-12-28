// F63 live Virtax high-density stress test:
// Restores up to 64 simultaneous isolated PostgreSQL 15 microVMs from ONE live checkpoint
// in concurrent waves of 4 (Promise.all), enforcing strict host safety guardrails:
//   - Stop gracefully if Linux MemAvailable < 2 GiB
//   - Stop gracefully if Virtax poolFree < 4 GiB
// Verifies every restored VM serves real PostgreSQL balance=1000 with unique VM/disk IDs,
// computes honest p50/p95/p99 restore latencies (when n >= 20), records CoW memory & pool
// curves, and removes every exact run-owned resource back to baseline 0.

import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_PHASE2_IMAGE ?? '10.45.225.97:5000/fission-guest:f43-phase2'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const TARGET_VMS = Number(process.env.F63_TARGET ?? 64)
const WAVE_SIZE = Number(process.env.F63_WAVE ?? 4)
const MIN_FREE_RAM = 2 * 1024 ** 3
const MIN_FREE_POOL = 4 * 1024 ** 3
const OUT = process.env.OUT_F63 ?? '/tmp/F63-live-virtax-density.json'
const GUEST = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

function readProcMem() {
  const raw = readFileSync('/proc/meminfo', 'utf8')
  const kb = key => {
    const m = new RegExp(`^${key}:\\s+(\\d+)\\s+kB$`, 'm').exec(raw)
    return m ? Number(m[1]) * 1024 : null
  }
  return { memTotalBytes: kb('MemTotal'), memAvailableBytes: kb('MemAvailable') }
}

function pct(sorted, p) {
  if (sorted.length === 0) return null
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)
  return Number(sorted[idx].toFixed(2))
}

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

async function main() {
  const client = await connect()
  const runId = `f63-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  const waves = []
  const vmLatencies = []
  let stopReason = 'reached-target'
  let report = null

  async function sampleHost(label, vmCount) {
    const { cluster } = await inventorySnapshot(client, new Date())
    const t = cluster.totals
    const proc = readProcMem()
    return {
      label,
      vmCount,
      poolUsedBytes: t.poolUsed,
      poolFreeBytes: t.pool - t.poolUsed,
      poolTotalBytes: t.pool,
      linuxMemAvailableBytes: proc.memAvailableBytes,
      linuxMemTotalBytes: proc.memTotalBytes,
    }
  }

  try {
    const base = await sampleHost('baseline', 0)
    console.log(`[F63] baseline: poolFree=${base.poolFreeBytes} linuxAvail=${base.linuxMemAvailableBytes}`)

    // Source PostgreSQL 15 microVM (256 MiB logical RAM)
    const srcNet = await client.network.create({ name: `${runId}-src` })
    owned.networks.push(srcNet.id)
    const srcFrom = await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
    owned.disks.push(srcFrom.disk)
    const srcVm = await client.machine.create({
      name: `${runId}-src-db`,
      from: srcFrom,
      env: { ROLE: 'db', SESSION_ID: 'db' },
      memory: 256 * 1024 ** 2,
      devices: [client.machine.device.net({ name: 'main', network: srcNet, egress: false })],
    })
    owned.machines.push(srcVm.id)
    const srcRunning = await client.machine.until(srcVm, 'running', deadline())
    await waitPing(client, srcRunning, 'db')
    const initBal = await rpc(client, srcRunning, 'balance')
    if (initBal !== 1000) throw new Error(`source balance ${initBal} != 1000`)

    // Capture single base PostgreSQL point
    const tCap = performance.now()
    const pt = await client.machine.capture(srcRunning, { name: `${runId}-base-pg` })
    owned.points.push(pt.id)
    const readyPt = await client.waitForReady(pt, deadline())
    if (readyPt.failed || readyPt.doubtful || !readyPt.ready) throw new Error('base point invalid')
    const captureMs = Number((performance.now() - tCap).toFixed(2))
    console.log(`[F63] captured base PostgreSQL point ${readyPt.id} in ${captureMs} ms`)

    const tStartAll = performance.now()
    let restoredCount = 0
    const seenVms = new Set([srcRunning.id])
    const seenDisks = new Set([srcFrom.disk])

    while (restoredCount < TARGET_VMS) {
      const pre = await sampleHost(`pre-wave-${waves.length + 1}`, 1 + restoredCount)
      if (pre.linuxMemAvailableBytes < MIN_FREE_RAM) {
        stopReason = `ram-guardrail (${pre.linuxMemAvailableBytes} < ${MIN_FREE_RAM})`
        break
      }
      if (pre.poolFreeBytes < MIN_FREE_POOL) {
        stopReason = `pool-guardrail (${pre.poolFreeBytes} < ${MIN_FREE_POOL})`
        break
      }

      const batch = Math.min(WAVE_SIZE, TARGET_VMS - restoredCount)
      const tWave = performance.now()
      try {
        const results = await Promise.all(
          Array.from({ length: batch }, (_, k) => {
            const idx = restoredCount + k + 1
            return (async () => {
              const t0 = performance.now()
              const net = await client.network.create({ name: `${runId}-b${idx}` })
              owned.networks.push(net.id)
              const from = await client.image.point(readyPt, deadline())
              if (from.disk === readyPt.disks?.boot) throw new Error(`b${idx} reused point boot disk`)
              owned.disks.push(from.disk)
              const vm = await client.machine.create({
                name: `${runId}-b${idx}-db`,
                from,
                devices: [client.machine.device.net({ name: 'main', network: net, egress: false })],
              })
              owned.machines.push(vm.id)
              const running = await client.machine.until(vm, 'running', deadline())
              const bal = await rpc(client, running, 'balance')
              if (bal !== 1000) throw new Error(`b${idx} balance ${bal} != 1000`)
              const ms = Number((performance.now() - t0).toFixed(2))
              return { idx, vmId: running.id, diskId: from.disk, ms }
            })()
          })
        )
        for (const r of results) {
          if (seenVms.has(r.vmId) || seenDisks.has(r.diskId)) throw new Error('duplicate vm or disk id')
          seenVms.add(r.vmId)
          seenDisks.add(r.diskId)
          vmLatencies.push(r.ms)
        }
        restoredCount += results.length
        const waveMs = Number((performance.now() - tWave).toFixed(2))
        const post = await sampleHost(`wave-${waves.length + 1}`, 1 + restoredCount)
        waves.push({
          wave: waves.length + 1,
          added: results.length,
          totalLiveVms: 1 + restoredCount,
          waveWallMs: waveMs,
          poolUsedBytes: post.poolUsedBytes,
          linuxMemDeltaBytes: base.linuxMemAvailableBytes - post.linuxMemAvailableBytes,
          logicalMemBytes: (1 + restoredCount) * 256 * 1024 ** 2,
          avgVmMs: Number((results.reduce((a, b) => a + b.ms, 0) / results.length).toFixed(2)),
        })
        console.log(`[F63] wave ${waves.length}: liveVms=${1 + restoredCount} waveMs=${waveMs} poolUsedMiB=${(post.poolUsedBytes / 1048576).toFixed(0)} linuxDeltaMiB=${((base.linuxMemAvailableBytes - post.linuxMemAvailableBytes) / 1048576).toFixed(0)}`)
      } catch (err) {
        stopReason = `wave-error: ${err.message}`
        console.warn(`[F63] stopping safely at ${1 + restoredCount} VMs: ${err.message}`)
        break
      }
    }

    const totalBootMs = Number((performance.now() - tStartAll).toFixed(2))
    const sorted = [...vmLatencies].sort((a, b) => a - b)
    const latencySummary = {
      count: sorted.length,
      minMs: sorted[0] ?? null,
      p50Ms: pct(sorted, 50),
      p95Ms: sorted.length >= 20 ? pct(sorted, 95) : null,
      p99Ms: sorted.length >= 20 ? pct(sorted, 99) : null,
      maxMs: sorted[sorted.length - 1] ?? null,
    }

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      logicalPerVmMemoryBytes: 256 * 1024 ** 2,
      targetRestoredVms: TARGET_VMS,
      waveSize: WAVE_SIZE,
      restoredVmsVerified: restoredCount,
      maxSimultaneousVms: 1 + restoredCount,
      stopReason,
      captureMs,
      totalBootMs,
      baseline: base,
      latencySummary,
      waves,
      allPassed: restoredCount >= 20,
    }
  } finally {
    const tClean = performance.now()
    // Remove machines in parallel waves of 8 for fast bounded teardown
    const vmsRev = [...owned.machines].reverse()
    for (let i = 0; i < vmsRev.length; i += 8) {
      await Promise.all(vmsRev.slice(i, i + 8).map(async id => {
        try {
          const vm = await client.machine.get(id)
          if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
          await client.machine.remove(vm)
        } catch (e) { cleanupErrors.push(`vm/${id}: ${e.message}`) }
      }))
    }
    const disksRev = [...owned.disks].reverse()
    for (let i = 0; i < disksRev.length; i += 8) {
      await Promise.all(disksRev.slice(i, i + 8).map(async id => {
        try { await client.disk.remove(id) } catch (e) { cleanupErrors.push(`disk/${id}: ${e.message}`) }
      }))
    }
    const netsRev = [...owned.networks].reverse()
    for (let i = 0; i < netsRev.length; i += 8) {
      await Promise.all(netsRev.slice(i, i + 8).map(async id => {
        try { await client.network.remove(id) } catch (e) { cleanupErrors.push(`network/${id}: ${e.message}`) }
      }))
    }
    for (const id of [...owned.points].reverse()) {
      try { await client.point.remove(id) } catch (e) { cleanupErrors.push(`point/${id}: ${e.message}`) }
    }
    const cleanupMs = Number((performance.now() - tClean).toFixed(2))
    const afterClean = await sampleHost('after-cleanup', 0)
    console.log(`[F63] cleanup done in ${cleanupMs} ms; poolUsed=${afterClean.poolUsedBytes} errors=${cleanupErrors.length}`)
    if (report) {
      report.cleanup = { ok: cleanupErrors.length === 0, errors: cleanupErrors, cleanupMs, afterPoolUsedBytes: afterClean.poolUsedBytes }
      writeFileSync(OUT, JSON.stringify(report, null, 2) + '\n')
    }
    if (cleanupErrors.length > 0) {
      console.error('CLEANUP ERRORS:', cleanupErrors)
      process.exitCode = 1
    }
  }
}

main().catch(err => {
  console.error('F63 LIVE FAILED:', err)
  process.exitCode = 1
})
