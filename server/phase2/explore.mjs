// F48: Failure scenario loader and exploration runner.
// Zero-dependency parser for the constrained FISSION scenario YAML format.

import { readFileSync } from 'node:fs'
import { SUPPORTED_INVARIANTS, evaluateInvariants } from './invariants.mjs'

export const SUPPORTED_ACTIONS = [
  'commit',
  'disconnect-client',
  'terminate-backend',
  'drop-commit-response',
  'drop-commit-response-idempotent',
  'competing-transaction',
]

export function parseScenarioYaml(text) {
  const lines = String(text).split(/\r?\n/)
  const spec = { scenario: null, experiments: [], invariants: [] }
  let section = null
  let current = null

  for (const rawLine of lines) {
    const line = rawLine.replace(/\s+#.*$/, '').trimEnd()
    if (!line.trim() || line.trim().startsWith('#')) continue

    const top = /^([a-zA-Z_][a-zA-Z0-9_-]*):\s*(.*)$/.exec(line)
    if (top) {
      const [, key, value] = top
      if (key === 'scenario') {
        spec.scenario = value.trim()
        section = null
        current = null
      } else if (key === 'experiments' || key === 'invariants') {
        section = key
        current = null
      } else {
        throw new SyntaxError(`unknown top-level key "${key}"`)
      }
      continue
    }

    if (section === 'experiments') {
      const itemStart = /^\s+-\s+name:\s*(.+)$/.exec(line)
      if (itemStart) {
        current = { name: itemStart[1].trim() }
        spec.experiments.push(current)
        continue
      }
      const field = /^\s+([a-zA-Z_][a-zA-Z0-9_-]*):\s*(.+)$/.exec(line)
      if (field && current) {
        current[field[1]] = field[2].trim()
        continue
      }
    } else if (section === 'invariants') {
      const item = /^\s+-\s+([a-zA-Z_][a-zA-Z0-9_-]*)$/.exec(line)
      if (item) {
        spec.invariants.push(item[1].trim())
        continue
      }
    }

    throw new SyntaxError(`cannot parse scenario line: "${rawLine}"`)
  }

  return validateScenario(spec)
}

export function validateScenario(spec) {
  if (!spec || typeof spec !== 'object') throw new TypeError('scenario must be an object')
  if (typeof spec.scenario !== 'string' || !spec.scenario) {
    throw new TypeError('scenario name is required')
  }
  if (!Array.isArray(spec.experiments) || spec.experiments.length === 0) {
    throw new TypeError('scenario requires at least one experiment')
  }
  if (!Array.isArray(spec.invariants) || spec.invariants.length === 0) {
    throw new TypeError('scenario requires at least one invariant')
  }
  const seen = new Set()
  for (const exp of spec.experiments) {
    if (!exp || typeof exp.name !== 'string' || !exp.name) {
      throw new TypeError('experiment missing name')
    }
    if (seen.has(exp.name)) throw new TypeError(`duplicate experiment "${exp.name}"`)
    seen.add(exp.name)
    if (!SUPPORTED_ACTIONS.includes(exp.action)) {
      throw new TypeError(`unsupported action "${exp.action}" in experiment "${exp.name}"`)
    }
  }
  for (const inv of spec.invariants) {
    if (!SUPPORTED_INVARIANTS.includes(inv)) {
      throw new TypeError(`unsupported invariant "${inv}"`)
    }
  }
  return spec
}

export function loadScenarioFile(filePath) {
  const raw = readFileSync(filePath, 'utf8')
  if (filePath.endsWith('.json')) return validateScenario(JSON.parse(raw))
  return parseScenarioYaml(raw)
}

/**
 * Built-in simulated driver modeling payment outcomes across independent branches
 * for each failure action (strictly tagged evidenceSource: 'simulated').
 */
export function createSimulatedExplorationDriver({ openingBalance = 1000, debit = 100, competingDebit = 200 } = {}) {
  return {
    evidenceSource: 'simulated',
    async run(experiment) {
      switch (experiment.action) {
        case 'commit':
          return { openingBalance, debit, committed: true, observerBalance: openingBalance - debit, sourceObserverBalance: openingBalance }
        case 'disconnect-client':
          // Uncommitted session aborts on disconnect; no partial debit leaks.
          return { openingBalance, debit, committed: false, observerBalance: openingBalance, sourceObserverBalance: openingBalance }
        case 'terminate-backend':
          return { openingBalance, debit, committed: false, observerBalance: openingBalance, sourceObserverBalance: openingBalance }
        case 'drop-commit-response':
          // Naive retry without idempotency key commits TWICE after lost ACK!
          return {
            openingBalance,
            debit,
            committed: true,
            observerBalance: openingBalance - debit * 2,
            sourceObserverBalance: openingBalance,
            note: 'naive retry after dropped commit ACK applied debit twice',
          }
        case 'drop-commit-response-idempotent':
          // Idempotent reconciliation checks observer/receipt and avoids second debit.
          return {
            openingBalance,
            debit,
            committed: true,
            observerBalance: openingBalance - debit,
            sourceObserverBalance: openingBalance,
            note: 'reconciled from observer without re-dispatching debit',
          }
        case 'competing-transaction':
          return {
            openingBalance,
            debit,
            maxExpectedDebits: Math.ceil((debit + competingDebit) / debit),
            committed: true,
            observerBalance: openingBalance - debit - competingDebit,
            expectedCommittedBalance: openingBalance - debit - competingDebit,
            sourceObserverBalance: openingBalance,
          }
        default:
          throw new Error(`unknown action: ${experiment.action}`)
      }
    },
  }
}

export async function runExploration(scenario, driver) {
  validateScenario(scenario)
  if (!driver || typeof driver.run !== 'function') {
    throw new TypeError('driver must implement run(experiment)')
  }
  const results = []
  for (const exp of scenario.experiments) {
    const outcome = await driver.run(exp)
    const check = evaluateInvariants(scenario.invariants, outcome)
    results.push({
      name: exp.name,
      action: exp.action,
      outcome,
      invariants: check.results,
      passed: check.ok,
      violations: check.violations,
      unknowns: check.unknowns,
    })
  }
  return {
    scenario: scenario.scenario,
    evidenceSource: driver.evidenceSource ?? 'unknown',
    total: results.length,
    passedCount: results.filter(r => r.passed).length,
    violatedCount: results.filter(r => r.violations.length > 0).length,
    experiments: results,
  }
}
