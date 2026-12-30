import { parseArgs } from 'node:util'
import { readFile, writeFile } from 'node:fs/promises'
import assert from 'node:assert/strict'
import { validateDebit } from '../domain/contracts.mjs'
import { localDriver, virtaxDriver } from './drivers.mjs'
import { search, validateSchedule, policies, boundaries } from './search.mjs'

async function main() {
  const { values } = parseArgs({ options: {
    driver: { type: 'string', default: 'local' }, replay: { type: 'string' },
    debit: { type: 'string' }, budget: { type: 'string', default: '12' },
    report: { type: 'string' }, witness: { type: 'string' },
    policy: { type: 'string' }, fault: { type: 'string', multiple: true },
  } })
  assert(['local', 'virtax'].includes(values.driver))
  const budget = Number(values.budget)
  assert(Number.isInteger(budget) && budget >= 1 && budget <= 64)
  let replay
  if (values.replay) {
    assert(!values.debit && !values.policy && !values.fault, 'replay uses the original experiment')
    replay = JSON.parse(await readFile(values.replay, 'utf8'))
    assert.deepEqual(Object.keys(replay).sort(), ['debit', 'failure', 'policy', 'schedule', 'version'])
    assert.equal(replay.version, 1)
    assert(['payment_applied_more_than_once', 'missing_payment'].includes(replay.failure))
    validateSchedule(replay.schedule)
  }
  const debit = validateDebit(replay ? replay.debit : Number(values.debit ?? 100))
  const policy = replay ? replay.policy : (values.policy ?? 'blind')
  assert(policies.includes(policy), 'expected blind, keyed or reconcile')
  const faults = values.fault ?? boundaries
  assert(faults.every(f => boundaries.includes(f)) && new Set(faults).size === faults.length,
    'supply distinct normal, request-loss or response-loss fault choices')
  const driver = await (values.driver === 'virtax' ? virtaxDriver : localDriver)(debit)
  let report
  try {
    report = await search(driver, { debit, budget, replay, policy, faults })
  } catch (e) {
    report = e.report || { trials: [] }
    report.verdict = 'INCONCLUSIVE'
    console.error('Trial incomplete:', e.message)
  } finally {
    try { await driver.close(); report.cleanup = 'completed' }
    catch (e) {
      report.cleanup = 'unresolved'
      report.verdict = 'INCONCLUSIVE'
      console.error('Cleanup failed:', e.message)
    }
  }
  const save = (path, value) => writeFile(path, JSON.stringify(value, null, 2) + '\n', { flag: 'wx' })
  if (values.report) await save(values.report, report)
  if (values.witness && report.witness) await save(values.witness, report.witness)
  console.table(report.trials.map(t => ({
    purpose: t.purpose, policy: t.policy, schedule: t.schedule.join(' / '),
    beforeRetry: t.beforeRecovery?.balance, final: t.after?.balance, verdict: t.verdict
  })))
  console.log(report.evidenceSource, report.verdict, 'cleanup:', report.cleanup)
  process.exitCode = { VIOLATED: 1, BOUNDED: 0, INCONCLUSIVE: 2, REPLAY_DIVERGED: 3 }[report.verdict]
}

main().catch(error => {
  console.error(error.message)
  process.exitCode = 2
})
