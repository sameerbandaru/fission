import assert from 'node:assert/strict'
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { verifyF94 } from './verify_f94.mjs'

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..')

function runOnDir(dir) {
  const results = []
  verifyF94(dir, (name, pass, detail = '') => results.push({ name, pass: Boolean(pass), detail }))
  return results
}

function makeFixture(mutate) {
  const dir = mkdtempSync(join(tmpdir(), 'f94-verify-'))
  cpSync(join(ROOT, 'docs/evidence/F94-A-live-ebpf-pg15-10x.json'), join(dir, 'docs/evidence/F94-A-live-ebpf-pg15-10x.json'))
  cpSync(join(ROOT, 'docs/evidence/F94-BC-live-ebpf-redis-etcd.json'), join(dir, 'docs/evidence/F94-BC-live-ebpf-redis-etcd.json'))
  cpSync(join(ROOT, 'docs/evidence/F94-D-rust-tests.txt'), join(dir, 'docs/evidence/F94-D-rust-tests.txt'))
  cpSync(join(ROOT, 'virtax-fork/virtax-v0.1.30-fission-rules17.patch'), join(dir, 'virtax-fork/virtax-v0.1.30-fission-rules17.patch'))
  if (mutate) mutate(dir)
  return dir
}

test('F94 verifier passes on the recorded live Virtax v0.1.30 rules-17 evidence', () => {
  const res = runOnDir(ROOT)
  assert.equal(res.length, 8)
  assert.deepEqual(res.filter(r => !r.pass), [])
})

test('F94 verifier rejects missing F94-A evidence', () => {
  const dir = makeFixture(d => rmSync(join(d, 'docs/evidence/F94-A-live-ebpf-pg15-10x.json')))
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94-A live eBPF PG15 10x trials'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects falsified member pause overlap even when strict_overlap claims true', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'docs/evidence/F94-A-live-ebpf-pg15-10x.json')
    const data = JSON.parse(readFileSync(p, 'utf8'))
    // Member 0 resumes BEFORE member 1 pauses (non-overlapping sequential pause) while strict_overlap lies!
    data.trials[0].cut_proof.members[0].resumed_at_us = data.trials[0].cut_proof.members[1].stilled_at_us - 500
    writeFileSync(p, JSON.stringify(data))
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94-A live eBPF PG15 10x trials'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects a hold_vs_inject proof where app-a already had 900 before inject', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'docs/evidence/F94-A-live-ebpf-pg15-10x.json')
    const data = JSON.parse(readFileSync(p, 'utf8'))
    data.trials[0].branches.hold_vs_inject.before_inject_last_line = '900'
    writeFileSync(p, JSON.stringify(data))
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94-A hold-vs-inject negative proofs'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects contradictory Redis wire-frame counterfactual and etcd eBPF drop mismatch', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'docs/evidence/F94-BC-live-ebpf-redis-etcd.json')
    const data = JSON.parse(readFileSync(p, 'utf8'))
    data.redis_wire_counterfactual.branch_drop_ebpf_powercut.value_after_failover = 'captured-in-flight'
    data.etcd_zero_vxlan_ebpf.ebpf_asymmetric_partition.ebpf_packets_dropped_total = 999
    writeFileSync(p, JSON.stringify(data))
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94-B Redis in-flight wire counterfactual'))
    assert.ok(failed.includes('F94-B etcd zero-VXLAN + eBPF partition'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects a CRLF-corrupted Virtax patch', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'virtax-fork/virtax-v0.1.30-fission-rules17.patch')
    const text = readFileSync(p, 'utf8').replaceAll('\n', '\r\n')
    writeFileSync(p, text)
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94 Virtax v0.1.30 patch completeness'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects a patch whose diffstat does not match 43/+2752/-39', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'virtax-fork/virtax-v0.1.30-fission-rules17.patch')
    const text = readFileSync(p, 'utf8')
    writeFileSync(p, text + '\n+// tampered line\n')
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94 Virtax v0.1.30 patch completeness'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('F94 verifier rejects a Rust test log with any failure', () => {
  const dir = makeFixture(d => {
    const p = join(d, 'docs/evidence/F94-D-rust-tests.txt')
    const text = readFileSync(p, 'utf8').replace('1269 passed; 0 failed', '1268 passed; 1 failed')
    writeFileSync(p, text)
  })
  try {
    const failed = runOnDir(dir).filter(r => !r.pass).map(r => r.name)
    assert.ok(failed.includes('F94-D Virtax Rust 1,269-test suite'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
