#!/usr/bin/env node
// FISSION Phase 2 CLI: recursive execution trees, failure exploration, benchmarks.
// Commands:
//   node server/phase2/cli.mjs tree <project> [--store path] [--json]
//   node server/phase2/cli.mjs capture <envId> --name <cp> [--store path]
//   node server/phase2/cli.mjs fork <checkpointId> [--name <branch> | --copies <n>] [--store path]
//   node server/phase2/cli.mjs gc [--store path] [--dry-run]
//   node server/phase2/cli.mjs explore <project> --scenario <file> [--debit 100]
//   node server/phase2/cli.mjs benchmark [--branches 1,2,4,8] [--depth 3] [--workload postgres]

import { parseArgs } from 'node:util'
import { openExecutionTree } from './tree.mjs'
import { createSimulatedExplorationDriver, loadScenarioFile, runExploration } from './explore.mjs'
import { createTreeBenchmarkRunner, parseBranchesArg, runBenchmark } from './benchmark.mjs'

async function main() {
  const [command, ...rest] = process.argv.slice(2)
  if (!command || command === '--help' || command === '-h') {
    console.log([
      'FISSION Phase 2 CLI',
      '  tree <project> [--store path] [--json]',
      '  capture <envId> --name <name> [--store path]',
      '  fork <checkpointId> [--name <branch> | --copies <n>] [--store path]',
      '  gc [--store path] [--dry-run]',
      '  explore <project> --scenario <yaml|json> [--debit 100]',
      '  benchmark [--branches 1,2,4,8] [--depth 3] [--workload postgres]',
    ].join('\n'))
    return
  }

  if (command === 'tree') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: { store: { type: 'string', default: './fission-tree.db' }, json: { type: 'boolean', default: false } },
    })
    const project = positionals[0]
    if (!project) throw new Error('tree requires <project>')
    const t = openExecutionTree(values.store)
    try {
      console.log(values.json ? JSON.stringify(t.tree(project), null, 2) : t.formatTree(project))
    } finally {
      t.close()
    }
    return
  }

  if (command === 'capture') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: { name: { type: 'string' }, store: { type: 'string', default: './fission-tree.db' } },
    })
    const envId = positionals[0]
    if (!envId || !values.name) throw new Error('capture requires <envId> --name <name>')
    const t = openExecutionTree(values.store)
    try {
      t.initProject(envId.split('/')[0])
      const cp = t.captureCheckpoint(envId, values.name)
      console.log(JSON.stringify(cp, null, 2))
    } finally {
      t.close()
    }
    return
  }

  if (command === 'fork') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: {
        name: { type: 'string' },
        copies: { type: 'string', default: '1' },
        store: { type: 'string', default: './fission-tree.db' },
      },
    })
    const cpRef = positionals[0]
    if (!cpRef) throw new Error('fork requires <checkpointId>')
    const t = openExecutionTree(values.store)
    try {
      const branches = t.forkCheckpoint(cpRef, values.name
        ? { names: [values.name] }
        : { copies: Number(values.copies) })
      console.log(JSON.stringify(branches, null, 2))
    } finally {
      t.close()
    }
    return
  }

  if (command === 'gc') {
    const { values } = parseArgs({
      args: rest,
      options: { store: { type: 'string', default: './fission-tree.db' }, 'dry-run': { type: 'boolean', default: false } },
    })
    const t = openExecutionTree(values.store)
    try {
      console.log(JSON.stringify(t.gc({ dryRun: values['dry-run'] }), null, 2))
    } finally {
      t.close()
    }
    return
  }

  if (command === 'explore') {
    const { values } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: {
        scenario: { type: 'string' },
        debit: { type: 'string', default: '100' },
      },
    })
    if (!values.scenario) throw new Error('explore requires --scenario <path>')
    const scenario = loadScenarioFile(values.scenario)
    const driver = createSimulatedExplorationDriver({ debit: Number(values.debit) })
    const report = await runExploration(scenario, driver)
    console.log(JSON.stringify(report, null, 2))
    if (report.violatedCount > 0) process.exitCode = 1
    return
  }

  if (command === 'benchmark') {
    const { values } = parseArgs({
      args: rest,
      options: {
        branches: { type: 'string', default: '1,2,4,8' },
        depth: { type: 'string', default: '3' },
        workload: { type: 'string', default: 'postgres' },
      },
    })
    const report = await runBenchmark({
      branches: parseBranchesArg(values.branches),
      depth: Number(values.depth),
      workload: values.workload,
      evidenceSource: 'local-sqlite-tree',
      runner: createTreeBenchmarkRunner(openExecutionTree),
    })
    console.log(JSON.stringify(report, null, 2))
    return
  }

  throw new Error(`unknown command "${command}"`)
}

main().catch(error => {
  console.error(JSON.stringify({ error: error instanceof Error ? error.message : String(error) }))
  process.exitCode = 2
})
