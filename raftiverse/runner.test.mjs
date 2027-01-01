import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { minimizeFaults, parseSpecYaml, validateSpec } from './runner.mjs'

const HERE = dirname(fileURLToPath(import.meta.url))

test('parseSpecYaml and validateSpec accept upgraded etcd and redis fault-tree specs', () => {
  for (const name of ['etcd-vxlan.yaml', 'redis-failover.yaml']) {
    const raw = readFileSync(join(HERE, 'specs', name), 'utf8')
    const spec = parseSpecYaml(raw)
    const v = validateSpec(spec)
    assert.equal(v.ok, true, `${name} errors: ${v.errors.join(', ')}`)
    assert.ok(v.plan.totalBranches >= 4, `${name} expected >= 4 branches`)
    assert.equal(v.plan.maxDepth, 2, `${name} expected depth-2 recursive branching`)
  }
})

test('validateSpec rejects unknown fault types and invalid asymmetric partitions', () => {
  const bad = parseSpecYaml(`
engine: etcd-v3.5.17
image: local/etcd:v1
overlay:
  type: vxlan
nodes:
  - n1
  - n2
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
  assert.ok(v.errors.some(e => e.includes('invalid asymmetric_partition')))
  assert.ok(v.errors.some(e => e.includes('unknown fault type')))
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
