// F49: Physical resource-sharing benchmark engine.
// Strictly separates logical allocation from measured physical consumption and
// marks unavailable platform metrics as null (never fabricates readings).
// Follows PRD measurement policy: omits p95 when sample count < 20.

import { readFileSync } from 'node:fs'

const P95_MIN_SAMPLES = 20

function median(sorted) {
  const n = sorted.length
  if (n === 0) return null
  const mid = Math.floor(n / 2)
  return n % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2
}

export function summarizeMetric(values) {
  const valid = values.filter(v => typeof v === 'number' && Number.isFinite(v) && v >= 0)
  if (valid.length === 0) return { count: 0, median: null, min: null, max: null, unavailable: true }
  const sorted = [...valid].sort((a, b) => a - b)
  const entry = {
    count: sorted.length,
    median: median(sorted),
    min: sorted[0],
    max: sorted[sorted.length - 1],
  }
  if (sorted.length >= P95_MIN_SAMPLES) {
    entry.p95 = sorted[Math.ceil(0.95 * sorted.length) - 1]
  }
  return entry
}

/**
 * Inspect Linux host memory accounting when available; returns nulls on non-Linux hosts.
 */
export function probeHostAccounting() {
  if (process.platform !== 'linux') {
    return {
      platform: process.platform,
      physicalMemorySupported: false,
      memTotalBytes: null,
      memAvailableBytes: null,
    }
  }
  try {
    const raw = readFileSync('/proc/meminfo', 'utf8')
    const parseKb = key => {
      const m = new RegExp(`^${key}:\\s+(\\d+)\\s+kB$`, 'm').exec(raw)
      return m ? Number(m[1]) * 1024 : null
    }
    return {
      platform: 'linux',
      physicalMemorySupported: true,
      memTotalBytes: parseKb('MemTotal'),
      memAvailableBytes: parseKb('MemAvailable'),
    }
  } catch {
    return {
      platform: 'linux',
      physicalMemorySupported: false,
      memTotalBytes: null,
      memAvailableBytes: null,
    }
  }
}

export function parseBranchesArg(value) {
  const nums = String(value)
    .split(',')
    .map(part => Number(part.trim()))
    .filter(n => Number.isInteger(n) && n > 0)
  if (nums.length === 0) throw new TypeError(`invalid branches list: "${value}"`)
  return [...new Set(nums)].sort((a, b) => a - b)
}

/**
 * Run a scaling sweep across branch counts and tree depth using an injected workload runner.
 * Each measurement explicitly differentiates logical vs physical accounting.
 */
export async function runBenchmark({
  branches = [1, 2, 4, 8],
  depth = 1,
  workload = 'postgres',
  evidenceSource = 'simulated',
  runner,
  now = () => performance.now(),
} = {}) {
  if (!Array.isArray(branches) || branches.length === 0) {
    throw new TypeError('branches must be a non-empty array of positive integers')
  }
  if (!Number.isInteger(depth) || depth < 1) {
    throw new TypeError('depth must be a positive integer')
  }
  if (typeof runner !== 'function') {
    throw new TypeError('runner function is required')
  }

  const host = probeHostAccounting()
  const points = []
  const forkLatencies = []
  const pauseDurations = []
  const cleanupDurations = []

  for (const branchCount of branches) {
    const t0 = now()
    const sample = await runner({ branchCount, depth, workload })
    const totalMs = Math.max(0, now() - t0)

    const logicalMemoryBytes = Number.isFinite(sample.logicalMemoryBytes) ? sample.logicalMemoryBytes : null
    const physicalMemoryBytes = Number.isFinite(sample.physicalMemoryBytes) ? sample.physicalMemoryBytes : null
    const dirtyMemoryBytes = Number.isFinite(sample.dirtyMemoryBytes) ? sample.dirtyMemoryBytes : null
    const logicalDiskBytes = Number.isFinite(sample.logicalDiskBytes) ? sample.logicalDiskBytes : null
    const physicalDiskBytes = Number.isFinite(sample.physicalDiskBytes) ? sample.physicalDiskBytes : null
    const forkLatencyMs = Number.isFinite(sample.forkLatencyMs) ? sample.forkLatencyMs : totalMs
    const pauseMs = Number.isFinite(sample.pauseMs) ? sample.pauseMs : null
    const cleanupMs = Number.isFinite(sample.cleanupMs) ? sample.cleanupMs : null

    forkLatencies.push(forkLatencyMs)
    if (pauseMs !== null) pauseDurations.push(pauseMs)
    if (cleanupMs !== null) cleanupDurations.push(cleanupMs)

    points.push({
      branchCount,
      depth,
      workload,
      logical: {
        memoryBytes: logicalMemoryBytes,
        diskBytes: logicalDiskBytes,
      },
      physical: {
        memoryBytes: physicalMemoryBytes,
        dirtyMemoryBytes,
        diskBytes: physicalDiskBytes,
        memoryPerBranchBytes:
          physicalMemoryBytes !== null ? Math.round(physicalMemoryBytes / branchCount) : null,
        diskPerBranchBytes:
          physicalDiskBytes !== null ? Math.round(physicalDiskBytes / branchCount) : null,
      },
      timingsMs: {
        forkLatencyMs: Number(forkLatencyMs.toFixed(3)),
        pauseMs: pauseMs !== null ? Number(pauseMs.toFixed(3)) : null,
        cleanupMs: cleanupMs !== null ? Number(cleanupMs.toFixed(3)) : null,
        throughputBranchesPerSec:
          forkLatencyMs > 0 ? Number(((branchCount / forkLatencyMs) * 1000).toFixed(2)) : null,
      },
    })
  }

  return {
    version: 1,
    workload,
    evidenceSource,
    host,
    depth,
    branches,
    points,
    summary: {
      forkLatencyMs: summarizeMetric(forkLatencies),
      pauseMs: summarizeMetric(pauseDurations),
      cleanupMs: summarizeMetric(cleanupDurations),
    },
    notes: [
      'Logical allocation and measured physical consumption are reported separately.',
      'Metrics unavailable on the current platform are emitted as null.',
      'p95 is omitted when sample count is below 20 (PRD measurement policy).',
    ],
  }
}

/**
 * Local benchmark runner exercising FISSION's real SQLite execution tree across
 * increasing branch counts and depth. Reports logical bytes from tree metadata
 * and honest null for hypervisor physical memory/disk (not exposed locally).
 */
export function createTreeBenchmarkRunner(openTreeFn) {
  return async ({ branchCount, depth }) => {
    const tree = openTreeFn(':memory:')
    const diskBytes = 512 * 1024 * 1024
    const memBytes = 512 * 1024 * 1024
    try {
      const tPauseStart = performance.now()
      tree.initProject('bench', {
        resources: [
          { id: 'disk:root-db', kind: 'disk', providerId: 'd-root-db', logicalBytes: diskBytes },
          { id: 'disk:root-app', kind: 'disk', providerId: 'd-root-app', logicalBytes: diskBytes },
        ],
      })
      let currentEnv = 'bench'
      let cp = null
      for (let d = 1; d <= depth; d += 1) {
        cp = tree.captureCheckpoint(currentEnv, `cp-${d}`, {
          pointResources: [
            { id: `point:d${d}-db`, kind: 'point', providerId: `p-${d}-db`, logicalBytes: memBytes },
            { id: `point:d${d}-app`, kind: 'point', providerId: `p-${d}-app`, logicalBytes: memBytes },
          ],
          sharedResourceIds: ['disk:root-db', 'disk:root-app'],
        })
        if (d < depth) {
          const [next] = tree.forkCheckpoint(cp.id, { names: [`chain-${d}`] })
          currentEnv = next.id
        }
      }
      const pauseMs = performance.now() - tPauseStart

      const tForkStart = performance.now()
      const created = tree.forkCheckpoint(cp.id, {
        copies: branchCount,
        resourceFactory: (name, d) => [
          { id: `vm:${name}-db`, kind: 'vm', providerId: `vm-${name}-db`, logicalBytes: memBytes },
          { id: `vm:${name}-app`, kind: 'vm', providerId: `vm-${name}-app`, logicalBytes: memBytes },
          { id: `disk:${name}-db`, kind: 'disk', providerId: `d-${name}-db`, logicalBytes: diskBytes },
        ],
      })
      const forkLatencyMs = performance.now() - tForkStart

      const tCleanStart = performance.now()
      for (const branch of created) tree.destroyEnvironment(branch.id)
      tree.gc()
      const cleanupMs = performance.now() - tCleanStart

      return {
        logicalMemoryBytes: branchCount * 2 * memBytes,
        logicalDiskBytes: branchCount * diskBytes,
        physicalMemoryBytes: null, // Not exposed without Virtax worker accounting
        dirtyMemoryBytes: null,
        physicalDiskBytes: null,
        forkLatencyMs,
        pauseMs,
        cleanupMs,
      }
    } finally {
      tree.close()
    }
  }
}
