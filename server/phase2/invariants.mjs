// F47: Automated invariant checking for failure exploration experiments.
// Each invariant returns { name, status: 'pass'|'fail'|'unknown', detail }.

export const SUPPORTED_INVARIANTS = [
  'balance_non_negative',
  'debit_applied_at_most_once',
  'committed_transaction_visible',
  'source_unchanged',
]

function isNumber(value) {
  return typeof value === 'number' && Number.isFinite(value)
}

export function checkInvariant(name, outcome) {
  if (!SUPPORTED_INVARIANTS.includes(name)) {
    throw new TypeError(`unsupported invariant "${name}"`)
  }
  const opening = outcome.openingBalance ?? 1000
  const debit = outcome.debit ?? 100
  const observer = outcome.observerBalance

  if (name === 'balance_non_negative') {
    if (!isNumber(observer)) {
      return { name, status: 'unknown', detail: 'observer balance unavailable' }
    }
    return observer >= 0
      ? { name, status: 'pass', detail: `balance ${observer} >= 0` }
      : { name, status: 'fail', detail: `negative balance observed: ${observer}` }
  }

  if (name === 'debit_applied_at_most_once') {
    if (!isNumber(observer)) {
      return { name, status: 'unknown', detail: 'observer balance unavailable' }
    }
    const maxExpectedDebits = outcome.maxExpectedDebits ?? 1
    const applied = Math.round((opening - observer) / debit)
    const exact = (opening - observer) % debit === 0
    if (!exact && observer < opening - debit * maxExpectedDebits) {
      return { name, status: 'fail', detail: `observer ${observer} fell below single-debit floor ${opening - debit * maxExpectedDebits}` }
    }
    if (applied > maxExpectedDebits) {
      return {
        name,
        status: 'fail',
        detail: `debit ${debit} applied ${applied} times (opening=${opening}, observer=${observer}, max=${maxExpectedDebits})`,
      }
    }
    return {
      name,
      status: 'pass',
      detail: `debit applied ${Math.max(0, applied)} time(s) (<= ${maxExpectedDebits})`,
    }
  }

  if (name === 'committed_transaction_visible') {
    if (outcome.committed !== true) {
      return { name, status: 'pass', detail: 'transaction did not commit; visibility not required' }
    }
    if (!isNumber(observer)) {
      return { name, status: 'unknown', detail: 'committed tx has no readable observer balance' }
    }
    const expected = outcome.expectedCommittedBalance ?? opening - debit
    return observer <= expected
      ? { name, status: 'pass', detail: `committed debit visible (observer=${observer}, expected<=${expected})` }
      : { name, status: 'fail', detail: `committed debit invisible (observer=${observer}, expected<=${expected})` }
  }

  if (name === 'source_unchanged') {
    const sourceObserver = outcome.sourceObserverBalance
    if (!isNumber(sourceObserver)) {
      return { name, status: 'unknown', detail: 'source observer balance unavailable' }
    }
    return sourceObserver === opening
      ? { name, status: 'pass', detail: `source observer remained ${opening}` }
      : { name, status: 'fail', detail: `source mutated: observer=${sourceObserver}, expected=${opening}` }
  }

  return { name, status: 'unknown', detail: 'unhandled invariant' }
}

export function evaluateInvariants(invariantNames, outcome) {
  const results = invariantNames.map(name => checkInvariant(name, outcome))
  const failed = results.filter(r => r.status === 'fail')
  const unknown = results.filter(r => r.status === 'unknown')
  return {
    ok: failed.length === 0 && unknown.length === 0,
    results,
    violations: failed,
    unknowns: unknown,
  }
}
