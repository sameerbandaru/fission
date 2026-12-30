import assert from 'node:assert/strict'
import { validateDebit, validateProof } from '../domain/contracts.mjs'
import { verifyReceipts } from '../domain/coordinator.mjs'

export const boundaries = ['normal', 'request-loss', 'response-loss']
export const policies = ['blind', 'keyed', 'reconcile']
const optional = ['read', 'savepoint']
const base = { balance: 1000, effects: [], markers: [] }

export function validateSchedule(steps) {
  assert(Array.isArray(steps) && steps.length >= 1 && steps.length <= 3)
  assert(boundaries.includes(steps.at(-1)))
  assert(steps.slice(0, -1).every(s => optional.includes(s)))
  assert.equal(new Set(steps).size, steps.length)
  return steps
}

// Enumerate the finite grammar without selecting outcomes. DFS visits longer
// prefixes first so that a discovered witness can actually be reduced.
export function* schedules(actions = optional, faults = boundaries, prefix = []) {
  for (const action of actions) {
    if (!prefix.includes(action)) yield* schedules(actions, faults, [...prefix, action])
  }
  for (const fault of faults) yield [...prefix, fault]
}

function inspectLedger(state, key, debit) {
  const ids = new Set()
  for (const [id, amount, xid] of state.effects) {
    assert.equal(id, key)
    assert.equal(amount, debit)
    assert(typeof xid === 'string' && /^[1-9]\d*$/.test(xid))
    assert(!ids.has(xid))
    ids.add(xid)
  }
  assert.deepEqual(state.markers, ids.size ? [[key, debit]] : [])
  assert.equal(state.balance, 1000 - ids.size * debit)
  return ids
}

export function judge(trial, debit) {
  const { proof, receipts, client, initial, beforeRecovery, after, schedule } = trial
  const fault = validateSchedule(schedule).at(-1)
  const { key, history, wire } = client
  verifyReceipts(receipts.app, receipts.db)
  assert.equal(validateProof(proof).balance, 1000 - validateDebit(debit))
  assert.equal(key, 'payment-1')
  assert.deepEqual(initial, base)
  assert.deepEqual(history[0], { action: 'submit', xid: proof.xid })
  assert.equal(wire.fault, fault)
  assert.equal(wire.delivered, fault === 'normal')
  assert.equal(wire.commitComplete, fault !== 'request-loss')
  assert.equal(wire.forwarded, wire.commitComplete)
  assert(Number.isSafeInteger(wire.suppressedBytes))
  if (fault === 'response-loss') assert(wire.suppressedBytes > 0)
  else assert.equal(wire.suppressedBytes, 0)

  const final = inspectLedger(after, key, debit)
  if (fault === 'normal') {
    assert([...final].every(id => id === proof.xid), 'unattributed effect')
    assert.equal(beforeRecovery, null)
    assert.deepEqual(history.slice(1), [{ result: 'committed' }])
  } else {
    // At disconnect the client must consider both outcomes possible. Only
    // the independent observer can collapse this set before retry.
    assert.equal(history.length, 4)
    assert.deepEqual(history[1], { result: 'connection-lost', error: 'OperationalError' })
    assert.equal(history[2].action, 'retry')
    assert(typeof history[2].xid === 'string' && /^[1-9]\d*$/.test(history[2].xid))
    assert.notEqual(history[2].xid, proof.xid)
    assert([...final].every(id => id === history[2].xid ||
      (wire.commitComplete && id === proof.xid)), 'unattributed effect')
    const prior = inspectLedger(beforeRecovery, key, debit)
    assert.deepEqual(prior, new Set(wire.commitComplete ? [proof.xid] : []))
    if (history[3].result === 'retry-committed') {
      if (!final.has(history[2].xid)) return 'missing_payment'
    } else {
      assert(['reconciled', 'deduplicated'].includes(history[3].result))
      assert(!final.has(history[2].xid))
    }
  }
  if (final.size > 1) return 'payment_applied_more_than_once'
  if (final.size === 0 || (wire.commitComplete && !final.has(proof.xid))) return 'missing_payment'
  return null
}

export async function search(driver, { debit, budget = 12, actions = optional, policy = 'blind',
                                       faults = boundaries, replay } = {}) {
  validateDebit(debit)
  assert(policies.includes(policy))
  assert(Number.isInteger(budget) && budget >= 1 && budget <= 64)
  assert(actions.every(a => optional.includes(a)) && new Set(actions).size === actions.length)
  assert(faults.length && faults.every(f => boundaries.includes(f)) && new Set(faults).size === faults.length)
  const report = { version: 1, evidenceSource: driver.source, debit, budget, policy, actions, faults,
    verdict: 'INCONCLUSIVE', trials: [], witness: null }
  async function attempt(policy, schedule, purpose) {
    if (report.trials.length >= budget) return null
    const started = performance.now()
    const trial = { policy, schedule, purpose }
    report.trials.push(trial)
    try {
      const observation = await driver.run(policy, [...schedule])
      Object.assign(trial, observation, { policy, schedule, purpose })
      trial.failure = judge(trial, debit)
      trial.verdict = trial.failure ? 'VIOLATED' : 'OBSERVED'
    } catch (error) {
      trial.verdict = 'INCONCLUSIVE'
      trial.reason = error.name
      throw error
    } finally {
      trial.elapsedMs = Math.round(performance.now() - started)
    }
    return trial
  }
  try {
    const candidates = replay ? [validateSchedule(replay.schedule)] : schedules(actions, faults)
    let found
    for (const schedule of candidates) {
      const trial = await attempt(policy, schedule, 'search')
      if (!trial) break
      if (trial.failure) { found = trial; break }
    }
    if (!found) {
      report.verdict = replay ? 'REPLAY_DIVERGED' : 'BOUNDED'
      return report
    }
    if (replay && replay.failure !== found.failure) {
      report.verdict = 'REPLAY_DIVERGED'
      return report
    }
    report.verdict = 'VIOLATED'
    let witness = found.schedule
    if (!replay) {
      for (const op of found.schedule.slice(0, -1)) {
        const reduced = witness.filter(s => s !== op)
        const trial = await attempt(policy, reduced, 'shrink')
        if (trial?.failure === found.failure) witness = reduced
      }
    }
    report.witness = { version: 1, debit, policy, schedule: witness, failure: found.failure }
    const repeated = await attempt(policy, witness, 'reproduce')
    report.reproduced = repeated ? repeated.failure === found.failure : null
    if (replay && repeated && !report.reproduced) report.verdict = 'REPLAY_DIVERGED'
    const comparisons = []
    for (const alternate of policies.filter(p => p !== policy)) {
      for (const cut of new Set([witness.at(-1), ...faults.filter(f => f !== 'normal')])) {
        const trial = await attempt(alternate, [...witness.slice(0, -1), cut], 'compare')
        if (trial) comparisons.push({ policy: alternate, cut, passed: trial.failure === null })
      }
    }
    report.comparisons = comparisons
    return report
  } catch (error) {
    error.report = report
    throw error
  }
}
