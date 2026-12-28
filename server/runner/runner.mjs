// F62: Executable spec runner for `fission test --spec fission.yaml`.
// Supports both an injected Virtax live driver and a fast simulated driver for unit tests.

import { evaluateInvariants } from '../phase2/invariants.mjs'
import { validateSpec } from './spec.mjs'

export function createSimulatedSpecDriver({ openingBalance = 1000, debit = 100, competingDebit = 300 } = {}) {
  return {
    evidenceSource: 'simulated',
    async run(spec) {
      const results = spec.explore.scenarios.map(sc => {
        let outcome
        switch (sc.action) {
          case 'commit':
            outcome = { openingBalance, debit, committed: true, observerBalance: openingBalance - debit, sourceObserverBalance: openingBalance }
            break
          case 'disconnect-client':
          case 'terminate-backend':
            outcome = { openingBalance, debit, committed: false, observerBalance: openingBalance, sourceObserverBalance: openingBalance }
            break
          case 'drop-commit-response':
            outcome = { openingBalance, debit, committed: true, observerBalance: openingBalance - debit * 2, sourceObserverBalance: openingBalance }
            break
          case 'drop-commit-response-idempotent':
            outcome = { openingBalance, debit, committed: true, observerBalance: openingBalance - debit, sourceObserverBalance: openingBalance }
            break
          case 'resolve-ordered':
            outcome = {
              openingBalance,
              debit,
              maxExpectedDebits: Math.ceil((debit + competingDebit) / debit),
              committed: true,
              expectedCommittedBalance: openingBalance - debit - competingDebit,
              observerBalance: openingBalance - debit - competingDebit,
              sourceObserverBalance: openingBalance,
            }
            break
          default:
            throw new Error(`unsupported action: ${sc.action}`)
        }
        const check = evaluateInvariants(spec.explore.invariants, outcome)
        return {
          name: sc.name,
          action: sc.action,
          outcome,
          invariants: check.results,
          passed: check.ok,
          violations: check.violations,
        }
      })
      return {
        project: spec.project,
        checkpoint: spec.explore.from,
        parallelBranches: Boolean(spec.explore.parallel_branches),
        evidenceSource: 'simulated',
        total: results.length,
        passedCount: results.filter(r => r.passed).length,
        violatedCount: results.filter(r => r.violations.length > 0).length,
        scenarios: results,
      }
    },
  }
}

export async function runSpec(spec, driver) {
  validateSpec(spec)
  if (!driver || typeof driver.run !== 'function') {
    throw new TypeError('driver must implement run(spec)')
  }
  return driver.run(spec)
}

export function formatMatrix(report) {
  const lines = [
    `FISSION SPEC REPORT · project=${report.project} · checkpoint=${report.checkpoint} · source=${report.evidenceSource}`,
    `SCENARIO`.padEnd(32) + `ACTION`.padEnd(34) + `OBSERVER`.padEnd(10) + `RESULT`,
    '-'.repeat(92),
  ]
  for (const sc of report.scenarios) {
    const obs = sc.outcome?.observerBalance ?? 'unknown'
    const status = sc.passed ? 'PASS' : `FAIL (${sc.violations.map(v => v.name).join(',')})`
    lines.push(sc.name.padEnd(32) + sc.action.padEnd(34) + String(obs).padEnd(10) + status)
  }
  lines.push('-'.repeat(92))
  lines.push(`Total: ${report.total} · Passed: ${report.passedCount} · Violated: ${report.violatedCount}`)
  return lines.join('\n')
}
