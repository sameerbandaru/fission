import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { evaluateExpect, minimizeFaults, parseSpecYaml, resolveEngineFamily, validateSpec } from './runner.mjs'

const HERE = dirname(fileURLToPath(import.meta.url))

test('parseSpecYaml and validateSpec accept etcd, redis, and nats fault-tree specs', () => {
  for (const name of ['etcd-vxlan.yaml', 'redis-failover.yaml', 'nats-jetstream.yaml']) {
    const raw = readFileSync(join(HERE, 'specs', name), 'utf8')
    const spec = parseSpecYaml(raw)
    const v = validateSpec(spec)
    assert.equal(v.ok, true, `${name} errors: ${v.errors.join(', ')}`)
    assert.ok(v.plan.totalBranches >= 4, `${name} expected >= 4 branches`)
    assert.equal(v.plan.executionMode, 'sequential-depth-first')
    assert.equal(v.plan.estimatedPeakVMs, v.plan.nodeCount * (1 + v.plan.maxDepth))
  }
})

test('resolveEngineFamily supports etcd, redis, and nats and rejects unknown engines', () => {
  assert.equal(resolveEngineFamily('etcd-v3.5.17'), 'etcd')
  assert.equal(resolveEngineFamily('redis-7'), 'redis')
  assert.equal(resolveEngineFamily('nats-jetstream-v2.10.22'), 'nats')
  assert.throws(() => resolveEngineFamily('unknown-db'), /Unsupported runner engine/)
})

test('parseSpecYaml preserves colons inside unquoted prose values', () => {
  const spec = parseSpecYaml(`
engine: etcd-v3.5.17
image: local/etcd:v1
overlay:
  type: vxlan
nodes:
  - n1
  - n2
branches:
  - name: colon-test
    assert: note: quorum stays alive: always
    faults:
      - type: none
`)
  assert.equal(spec.branches[0].assert, 'note: quorum stays alive: always')
})

test('validateSpec rejects unknown fault types, invalid asymmetric partitions, and unsafe node names', () => {
  const bad = parseSpecYaml(`
engine: etcd-v3.5.17
image: local/etcd:v1
overlay:
  type: vxlan
nodes:
  - n1
  - "n2;evil"
branches:
  - name: bad-asym
    faults:
      - type: asymmetric_partition
        from: n1
        to: n1
  - name: bad-type
    faults:
      - type: cosmic_ray
`)
  const v = validateSpec(bad)
  assert.equal(v.ok, false)
  assert.ok(v.errors.some(e => e.includes('Unsafe node name')))
  assert.ok(v.errors.some(e => e.includes('invalid asymmetric_partition')))
  assert.ok(v.errors.some(e => e.includes('unknown fault type')))
})

test('evaluateExpect enforces structured branch assertions', () => {
  const pass = evaluateExpect({ writeOk: true, readVal: 'ok', minHealthyNodes: 2 }, { writeOk: true, readVal: 'ok', healthyNodes: 3 })
  assert.equal(pass.ok, true)
  const fail = evaluateExpect({ writeOk: true, waitAckedReplicas: 2 }, { writeOk: false, waitAckedReplicas: 1 })
  assert.equal(fail.ok, false)
  assert.equal(fail.failures.length, 2)
})

test('minimizeFaults shrinks failing fault sequences via delta debugging', async () => {
  const faults = [
    { type: 'none' },
    { type: 'netem', delayMs: 20 },
    { type: 'asymmetric_partition', from: 'n1', to: 'n2' },
    { type: 'none' },
    { type: 'power_cut', node: 'n3' },
  ]
  const res = await minimizeFaults(faults, async arr =>
    arr.some(f => f.type === 'asymmetric_partition') && arr.some(f => f.type === 'power_cut')
  )
  assert.equal(res.reproduced, true)
  assert.equal(res.originalLen, 5)
  assert.equal(res.minimalLen, 2)
  assert.deepEqual(res.minimal.map(f => f.type), ['asymmetric_partition', 'power_cut'])
})
