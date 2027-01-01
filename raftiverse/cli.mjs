#!/usr/bin/env node
// Raftiverse unified product CLI.
//   node raftiverse/cli.mjs status [--json]
//   node raftiverse/cli.mjs verify
//   node raftiverse/cli.mjs spec <path.yaml>
//   node raftiverse/cli.mjs run --engine etcd|redis|raft   (requires VIRTAX_API + VIRTAX_API_KEY)

import { spawnSync } from 'node:child_process'
import { existsSync, readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseSpecYaml, runSpecLive, validateSpec } from './runner.mjs'

const HERE = dirname(fileURLToPath(import.meta.url))

function readJson(name) {
  const p = join(HERE, name)
  return existsSync(p) ? JSON.parse(readFileSync(p, 'utf8')) : null
}

function cmdStatus(asJson) {
  const etcd = readJson('evidence-etcd-vxlan-live.json')
  const redis = readJson('evidence-redis-vxlan-live.json')
  const mega = readJson('evidence-mega-live.json')
  const explore = readJson('evidence-explore-12500.json')
  const summary = {
    project: 'Raftiverse',
    engines: {
      etcd: etcd ? {
        ok: etcd.ok,
        zeroRestart20x3: `${etcd.reliability20x3VMs.passed}/${etcd.reliability20x3VMs.total}`,
        medianRestoreMs: etcd.reliability20x3VMs.restoreStats.medianMs,
        capturePauseMs: etcd.capturePause3VmMs,
        samePids: etcd.zeroRestartProof.samePids,
        sameTcpSockets: etcd.zeroRestartProof.sameTcpSockets,
        staleReadAnomalyCaught: etcd.serializableStaleReadAnomaly.serializableReturnedStale,
      } : null,
      redis: redis ? {
        ok: redis.ok,
        zeroRestart20x3: `${redis.reliability20x3VMs.passed}/${redis.reliability20x3VMs.total}`,
        medianRestoreMs: redis.reliability20x3VMs.restoreStats.medianMs,
        capturePauseMs: redis.capturePause3VmMs,
        samePids: redis.zeroRestartProof.samePids,
        sameTcpSockets: redis.zeroRestartProof.sameTcpSockets,
        asyncDataLossCaught: redis.asyncDataLossBug.dataLossCaught,
        waitMitigationProven: redis.waitMitigation.protected,
      } : null,
      goRaft: mega ? {
        ok: mega.ok,
        reliability20x4: `${mega.reliability20x4VMs.passed}/${mega.reliability20x4VMs.total}`,
        medianRestoreMs: mega.reliability20x4VMs.restoreStats.medianMs,
        coldVsWarmSpeedup: mega.coldVsWarmSpeedup,
        peakVMs: mega.scaling60VMs.peakVMs,
        cowSharingRatio: mega.scaling60VMs.sharingRatio,
        exhaustiveSchedules: explore?.totalSchedules ?? null,
      } : null,
    },
  }
  if (asJson) {
    console.log(JSON.stringify(summary, null, 2))
    return
  }
  console.log('=== Raftiverse Verified Multi-Engine Scoreboard ===')
  if (summary.engines.etcd) {
    const e = summary.engines.etcd
    console.log(`etcd v3.5.17 (VXLAN zero-restart): ${e.zeroRestart20x3} forks · med ${e.medianRestoreMs}ms · pause ${e.capturePauseMs}ms · samePID=${e.samePids} sameTCP=${e.sameTcpSockets} · staleReadCaught=${e.staleReadAnomalyCaught}`)
  }
  if (summary.engines.redis) {
    const r = summary.engines.redis
    console.log(`Redis 7      (VXLAN zero-restart): ${r.zeroRestart20x3} forks · med ${r.medianRestoreMs}ms · pause ${r.capturePauseMs}ms · samePID=${r.samePids} sameTCP=${r.sameTcpSockets} · dataLossCaught=${r.asyncDataLossCaught} · WAIT=${r.waitMitigationProven}`)
  }
  if (summary.engines.goRaft) {
    const g = summary.engines.goRaft
    console.log(`Go Raft KV   (CRC32 fault switch): ${g.reliability20x4} forks · med ${g.medianRestoreMs}ms · ${g.coldVsWarmSpeedup}x cold/warm · ${g.peakVMs} VMs (${g.cowSharingRatio}x RAM) · ${g.exhaustiveSchedules} schedules`)
  }
}

function cmdSpec(specPath) {
  const raw = readFileSync(resolve(specPath), 'utf8')
  const spec = parseSpecYaml(raw)
  const v = validateSpec(spec)
  if (!v.ok) {
    console.error(`Invalid spec ${specPath}: ${v.errors.join('; ')}`)
    process.exit(1)
  }
  console.log(JSON.stringify({ ok: true, spec: specPath, dryRun: true, plan: v.plan }, null, 2))
}

function cmdVerify() {
  const r1 = spawnSync(process.execPath, ['--test', join(HERE, 'mesh', 'vxlan.test.mjs'), join(HERE, 'runner.test.mjs')], { stdio: 'inherit' })
  if (r1.status !== 0) process.exit(r1.status ?? 1)
  const py = process.platform === 'win32' ? 'python' : 'python3'
  const r2 = spawnSync(py, [join(HERE, 'verify_all.py')], { stdio: 'inherit' })
  process.exit(r2.status ?? 1)
}

async function cmdRun(argv) {
  const si = argv.indexOf('--spec')
  if (si >= 0) {
    const specPath = resolve(argv[si + 1] || '')
    if (argv.includes('--dry-run')) {
      cmdSpec(specPath)
      return
    }
    if (!process.env.VIRTAX_API || !process.env.VIRTAX_API_KEY) {
      console.error('Refusing live run: VIRTAX_API and VIRTAX_API_KEY must be set.')
      process.exit(2)
    }
    const oi = argv.indexOf('--out')
    const outPath = oi >= 0 ? resolve(argv[oi + 1]) : null
    const report = await runSpecLive(specPath, { outPath })
    process.exit(report.ok ? 0 : 1)
  }
  const ei = argv.indexOf('--engine')
  const engine = ei >= 0 ? argv[ei + 1] : ''
  const map = {
    etcd: join(HERE, 'etcd', 'live_etcd_vxlan.mjs'),
    redis: join(HERE, 'redis', 'live_redis_vxlan.mjs'),
    raft: join(HERE, 'live_virtax.mjs'),
    mega: join(HERE, 'live_mega_campaign.mjs'),
  }
  if (!map[engine]) {
    console.error('Usage: node raftiverse/cli.mjs run --spec <file.yaml> [--dry-run] [--out <file>] | --engine etcd|redis|raft|mega')
    process.exit(2)
  }
  if (!process.env.VIRTAX_API || !process.env.VIRTAX_API_KEY) {
    console.error('Refusing live run: VIRTAX_API and VIRTAX_API_KEY must be set.')
    process.exit(2)
  }
  const r = spawnSync(process.execPath, [map[engine]], { stdio: 'inherit' })
  process.exit(r.status ?? 1)
}

const argv = process.argv.slice(2)
const cmd = argv[0] || 'status'
if (cmd === 'status') cmdStatus(argv.includes('--json'))
else if (cmd === 'verify') cmdVerify()
else if (cmd === 'spec') cmdSpec(argv[1] || '')
else if (cmd === 'run') await cmdRun(argv)
else {
  console.error('Usage: node raftiverse/cli.mjs status [--json] | verify | spec <file.yaml> | run --spec <file.yaml> | --engine etcd|redis|raft|mega')
  process.exit(2)
}
