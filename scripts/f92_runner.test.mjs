import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const SCRIPT = new URL('./live_framed_f92.mjs', import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1')

function run(args, env = {}) {
  const clean = { ...process.env }
  for (const key of Object.keys(clean)) {
    if (key.startsWith('VIRTAX_') || key.startsWith('FISSION_')) delete clean[key]
  }
  return spawnSync(process.execPath, [SCRIPT, ...args], {
    env: { ...clean, ...env }, encoding: 'utf8', timeout: 15000,
  })
}

test('F92 runner dry-run prints a plan without touching live infrastructure', () => {
  const result = run(['--dry-run', '--run-id', 'framed-live'])
  assert.equal(result.status, 0, result.stderr)
  const plan = JSON.parse(result.stdout)
  assert.equal(plan.ok, true)
  assert.equal(plan.dryRun, true)
  assert.equal(plan.plan.live, false)
  assert.equal(plan.plan.runId, 'framed-live')
  assert.deepEqual(plan.plan.requiredEnv, ['VIRTAX_API', 'VIRTAX_API_KEY', 'FISSION_PHASE7_IMAGE'])
  assert.doesNotMatch(result.stdout, /VIRTAX_API_KEY=/)
})

test('F92 runner refuses live execution without explicit authorization', () => {
  const result = run(['--run-id', 'framed-live', '--confirm-live', 'framed-live'], {
    VIRTAX_API: 'https://invalid.example', VIRTAX_API_KEY: 'dummy', FISSION_PHASE7_IMAGE: 'img',
  })
  assert.equal(result.status, 2)
  const error = JSON.parse(result.stderr)
  assert.ok(error.errors.some(e => /FISSION_F92_AUTHORIZED=1/.test(e)))
})

test('F92 runner refuses missing live env and mismatched confirmation', () => {
  const missing = run(['--run-id', 'framed-live', '--confirm-live', 'framed-live'], {
    FISSION_F92_AUTHORIZED: '1',
  })
  assert.equal(missing.status, 2)
  const missingError = JSON.parse(missing.stderr)
  for (const name of ['VIRTAX_API', 'VIRTAX_API_KEY', 'FISSION_PHASE7_IMAGE']) {
    assert.ok(missingError.errors.some(e => e.includes(name)))
  }
  const mismatch = run(['--run-id', 'a', '--confirm-live', 'b'], {
    FISSION_F92_AUTHORIZED: '1', VIRTAX_API: 'https://invalid.example',
    VIRTAX_API_KEY: 'dummy', FISSION_PHASE7_IMAGE: 'img',
  })
  assert.equal(mismatch.status, 2)
  assert.match(mismatch.stderr, /confirm-live must equal/)
})

test('F92 runner refuses to overwrite an existing evidence path', () => {
  const dir = mkdtempSync(join(tmpdir(), 'fission-f92-'))
  try {
    const report = join(dir, 'existing.json')
    writeFileSync(report, '{}\n')
    const result = run(['--run-id', 'a', '--confirm-live', 'a', '--report', report], {
      FISSION_F92_AUTHORIZED: '1', VIRTAX_API: 'https://invalid.example',
      VIRTAX_API_KEY: 'dummy', FISSION_PHASE7_IMAGE: 'img',
    })
    assert.equal(result.status, 2)
    assert.match(result.stderr, /will not be overwritten/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
