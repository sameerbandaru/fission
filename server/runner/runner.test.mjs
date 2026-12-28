import test from 'node:test'
import assert from 'node:assert/strict'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { loadSpecFile, parseYamlSubset, validateSpec } from './spec.mjs'
import { createSimulatedSpecDriver, formatMatrix, runSpec } from './runner.mjs'

const HERE = dirname(fileURLToPath(import.meta.url))
const EXAMPLE_SPEC = join(HERE, '..', '..', 'examples', 'fission.yaml')

test('F62: parses and validates examples/fission.yaml strictly', () => {
  const spec = loadSpecFile(EXAMPLE_SPEC)
  assert.equal(spec.version, 2)
  assert.equal(spec.project, 'payments-checkout')
  assert.equal(spec.network.egress, false)
  assert.deepEqual(Object.keys(spec.services), ['db', 'api', 'worker'])
  assert.equal(spec.checkpoints[0].require_wait_edge.blocker, 'api')
  assert.equal(spec.checkpoints[0].require_wait_edge.waiter, 'worker')
  assert.equal(spec.explore.parallel_branches, true)
  assert.equal(spec.explore.scenarios.length, 6)
})

test('F62: rejects egress enabled, missing db, bad wait edge and unknown action', () => {
  const base = loadSpecFile(EXAMPLE_SPEC)

  const egress = structuredClone(base)
  egress.network.egress = true
  assert.throws(() => validateSpec(egress), /egress/)

  const badEdge = structuredClone(base)
  badEdge.checkpoints[0].require_wait_edge.waiter = 'ghost'
  assert.throws(() => validateSpec(badEdge), /unknown wait-edge/)

  const badAction = structuredClone(base)
  badAction.explore.scenarios[0].action = 'rm-rf'
  assert.throws(() => validateSpec(badAction), /unsupported scenario action/)

  assert.throws(() => parseYamlSubset('not valid line without colon'), SyntaxError)
})

test('F62: runner executes spec matrix and reports naive lost-ACK violation', async () => {
  const spec = loadSpecFile(EXAMPLE_SPEC)
  const report = await runSpec(spec, createSimulatedSpecDriver())
  assert.equal(report.total, 6)
  assert.equal(report.passedCount, 5)
  assert.equal(report.violatedCount, 1)

  const table = formatMatrix(report)
  assert.match(table, /lost-commit-ack-naive/)
  assert.match(table, /FAIL \(debit_applied_at_most_once\)/)
  assert.match(table, /ordered-commit/)
})
