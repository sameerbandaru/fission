#!/usr/bin/env node
// F62 CLI: `node server/runner/cli.mjs test --spec examples/fission.yaml [--json]`
// Runs the simulated matrix by default; use `scripts/live_spec_f62.mjs` for live Virtax execution.

import { parseArgs } from 'node:util'
import { loadSpecFile } from './spec.mjs'
import { createSimulatedSpecDriver, formatMatrix, runSpec } from './runner.mjs'

async function main() {
  const [command, ...rest] = process.argv.slice(2)
  if (command !== 'test') {
    throw new Error('usage: node server/runner/cli.mjs test --spec <fission.yaml> [--json]')
  }
  const { values } = parseArgs({
    args: rest,
    options: {
      spec: { type: 'string' },
      json: { type: 'boolean', default: false },
    },
  })
  if (!values.spec) throw new Error('--spec <path> is required')
  const spec = loadSpecFile(values.spec)
  const report = await runSpec(spec, createSimulatedSpecDriver())
  console.log(values.json ? JSON.stringify(report, null, 2) : formatMatrix(report))
  if (report.violatedCount > 0) process.exitCode = 1
}

main().catch(error => {
  console.error(error instanceof Error ? error.message : String(error))
  process.exitCode = 2
})
