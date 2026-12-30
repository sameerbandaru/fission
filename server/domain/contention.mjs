// F78: Pure validation for the contention workload proof. The coordinator uses
// this before arming the barrier, after source resume and in every child.
// It never trusts a guest's boolean summary: every field is checked again.

const SESSIONS = ['app-a', 'app-b']

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function positiveInt(value) {
  return typeof value === 'number' && Number.isInteger(value) && value > 0
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
}

function sameArray(a, b) {
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
    a.every((item, index) => item === b[index])
}

function snapshotErrors(label, snapshot, errors) {
  if (!isPlainObject(snapshot)) {
    errors.push(`${label} snapshot missing`)
    return
  }
  if (snapshot.phase !== 'open') errors.push(`${label} is not open (phase ${String(snapshot.phase)})`)
  for (const field of ['generation', 'sent', 'received']) {
    if (typeof snapshot[field] !== 'number' || !Number.isInteger(snapshot[field]) ||
      snapshot[field] < 0) {
      errors.push(`${label}.${field} must be a non-negative integer`)
    }
  }
}

/**
 * Verify the exact request-delivery boundary and that both sides stayed quiet
 * since delivery. `baseline` is { marker, sessions }; `current` is { sessions }.
 */
export function verifyDeliveryBaseline(baseline, current = null, markerSession = 'app-b') {
  const errors = []
  if (!isPlainObject(baseline)) return { ok: false, errors: ['delivery baseline missing'] }
  const marker = baseline.marker
  const sessions = baseline.sessions
  if (!isPlainObject(marker)) return { ok: false, errors: ['delivery marker missing'] }
  if (!isPlainObject(sessions) || Object.keys(sessions).length === 0) {
    return { ok: false, errors: ['delivery session snapshots missing'] }
  }
  if (marker.sessionId !== markerSession) {
    errors.push(`delivery marker session is ${String(marker.sessionId)}, expected ${markerSession}`)
  }
  if (!positiveInt(marker.generation)) errors.push('delivery marker generation must be a positive integer')
  if (!positiveInt(marker.appTxOffset)) errors.push('delivery marker appTxOffset must be a positive integer')
  if (marker.messageType !== 'S' && marker.messageType !== 'Q') {
    errors.push(`delivery marker messageType is ${String(marker.messageType)}`)
  }
  if (errors.length > 0) return { ok: false, errors }

  for (const sid of Object.keys(sessions).sort()) {
    const pair = sessions[sid]
    if (!isPlainObject(pair)) {
      errors.push(`session ${sid} delivery snapshot incomplete`)
      continue
    }
    snapshotErrors(`session ${sid} app`, pair.app, errors)
    snapshotErrors(`session ${sid} db`, pair.db, errors)
    if (!isPlainObject(pair.app) || !isPlainObject(pair.db)) continue
    if (pair.app.generation !== pair.db.generation) {
      errors.push(`session ${sid} generation mismatch at delivery`)
    }
    if (pair.app.sent !== pair.db.received || pair.app.received !== pair.db.sent) {
      errors.push(`session ${sid} counters not reciprocal at delivery`)
    }
  }
  if (errors.length > 0) return { ok: false, errors }

  if (!Object.hasOwn(sessions, markerSession)) {
    return { ok: false, errors: [`delivery marker session ${markerSession} missing from snapshots`] }
  }
  const markerPair = sessions[markerSession]
  if (markerPair.app.generation !== marker.generation ||
    markerPair.db.generation !== marker.generation) {
    errors.push('delivery marker generation does not match relay snapshots')
  }
  if (markerPair.app.sent !== marker.appTxOffset) {
    errors.push(
      `delivery marker appTxOffset ${marker.appTxOffset} != app.sent ${markerPair.app.sent} ` +
      '(traffic after request or missing boundary)',
    )
  }
  if (markerPair.db.received !== marker.appTxOffset) {
    errors.push(
      `delivery marker appTxOffset ${marker.appTxOffset} != db.received ${markerPair.db.received}`,
    )
  }

  if (current !== null) {
    if (!isPlainObject(current) || !isPlainObject(current.sessions)) {
      errors.push('current delivery snapshots missing')
    } else {
      const beforeKeys = Object.keys(sessions).sort()
      const afterKeys = Object.keys(current.sessions).sort()
      if (!sameArray(beforeKeys, afterKeys)) {
        errors.push('current session set differs from delivery baseline')
      } else {
        for (const sid of beforeKeys) {
          const base = sessions[sid]
          const now = current.sessions[sid]
          if (!isPlainObject(now)) {
            errors.push(`session ${sid} current snapshot missing`)
            continue
          }
          for (const side of ['app', 'db']) {
            const before = base[side]
            const after = now[side]
            if (!isPlainObject(after)) {
              errors.push(`session ${sid} ${side} snapshot missing`)
              continue
            }
            for (const field of ['generation', 'sent', 'received']) {
              if (after[field] !== before[field]) {
                errors.push(
                  `traffic after delivery in session ${sid} ${side}.${field}: ` +
                  `${String(before[field])} -> ${String(after[field])}`,
                )
              }
            }
            if (!['open', 'armed', 'sealed'].includes(after.phase)) {
              errors.push(
                `session ${sid} ${side} is not open, armed or sealed (phase ${String(after.phase)})`,
              )
            }
          }
        }
      }
    }
  }
  return { ok: errors.length === 0, errors }
}

/**
 * Validate a combined contention proof produced by the guests. `expected`
 * carries the identities and balances recorded before arming.
 */
export function verifyContentionProof(proof, expected = {}, options = {}) {
  const requireDelivery = options.requireDelivery !== false
  const errors = []
  if (!isPlainObject(proof)) return { ok: false, errors: ['proof must be an object'] }
  if (proof.version !== 1) errors.push('proof.version must be 1')
  const blockerSession = expected.blockerSession ?? 'app-a'
  const waiterSession = expected.waiterSession ?? 'app-b'
  const blocker = proof.blocker
  const waiter = proof.waiter
  if (!isPlainObject(blocker)) errors.push('proof.blocker missing')
  if (!isPlainObject(waiter)) errors.push('proof.waiter missing')
  if (!isPlainObject(blocker) || !isPlainObject(waiter)) return { ok: false, errors }

  if (blocker.sessionId !== blockerSession) errors.push('blocker session mismatch')
  if (waiter.sessionId !== waiterSession) errors.push('waiter session mismatch')
  if (blocker.queryState !== 'done') errors.push('blocker query is not complete')
  if (waiter.queryState !== 'running') errors.push('waiter query is not running')
  if (waiter.admissionClosed !== true) errors.push('waiter workload admission is not closed')
  if (blocker.registeredQueryHash !== null && blocker.registeredQueryHash !== undefined) {
    errors.push('blocker has an unexpected watched delivery marker')
  }
  if (!nonEmptyString(waiter.registeredQueryHash)) {
    errors.push('waiter registered query hash missing')
  }
  if (!positiveInt(waiter.registeredQueryAmount)) {
    errors.push('waiter registered query amount missing')
  }
  if (expected.waiterDebit !== undefined &&
    waiter.registeredQueryAmount !== expected.waiterDebit) {
    errors.push(
      `waiter registered amount is ${String(waiter.registeredQueryAmount)}, expected ${expected.waiterDebit}`,
    )
  }
  if (expected.registeredQueryHash !== undefined &&
    waiter.registeredQueryHash !== expected.registeredQueryHash) {
    errors.push('waiter registered query hash mismatch')
  }
  for (const [label, session, required] of [
    ['blocker', blocker, ['appPid', 'backendPid', 'nonce', 'xid', 'tempUuid']],
    ['waiter', waiter, ['appPid', 'backendPid', 'nonce', 'xid', 'tempUuid']],
  ]) {
    for (const field of required) {
      if (!nonEmptyString(String(session[field] ?? ''))) {
        errors.push(`${label}.${field} missing`)
      }
    }
  }
  const pairs = [
    ['blockerBackendPid', blocker.backendPid],
    ['waiterBackendPid', waiter.backendPid],
    ['blockerXid', blocker.xid],
    ['waiterXid', waiter.xid],
    ['blockerAppPid', blocker.appPid],
    ['waiterAppPid', waiter.appPid],
    ['blockerNonce', blocker.nonce],
    ['waiterNonce', waiter.nonce],
    ['blockerTempUuid', blocker.tempUuid],
    ['waiterTempUuid', waiter.tempUuid],
  ]
  for (const [key, value] of pairs) {
    if (expected[key] !== undefined && expected[key] !== value) {
      errors.push(`${key} mismatch: expected ${String(expected[key])}, got ${String(value)}`)
    }
  }
  if (blocker.backendPid === waiter.backendPid) errors.push('blocker and waiter share a backend PID')
  if (blocker.xid === waiter.xid) errors.push('blocker and waiter share a XID')

  if (expected.openingBalance !== undefined && proof.observerBalance !== expected.openingBalance) {
    errors.push(
      `observer balance is ${String(proof.observerBalance)}, expected ${expected.openingBalance}`,
    )
  }
  if (expected.blockerInsideBalance !== undefined &&
    blocker.insideBalance !== expected.blockerInsideBalance) {
    errors.push(
      `blocker inside balance is ${String(blocker.insideBalance)}, ` +
      `expected ${expected.blockerInsideBalance}`,
    )
  }

  const delivery = proof.delivery
  if (!requireDelivery) {
    if (delivery !== undefined && delivery !== null && delivery.unchanged !== true &&
      isPlainObject(delivery.marker)) {
      errors.push('delivery counters are not unchanged')
    }
  } else if (!isPlainObject(delivery)) {
    errors.push('proof.delivery missing')
  } else {
    if (delivery.unchanged !== true) errors.push('delivery counters are not unchanged')
    const baseline = { marker: delivery.marker, sessions: delivery.baseline }
    const check = verifyDeliveryBaseline(baseline, { sessions: delivery.current }, waiterSession)
    errors.push(...check.errors)
    if (isPlainObject(delivery.marker) && delivery.marker.sessionId !== waiterSession) {
      errors.push('delivery marker is not bound to the waiter session')
    }
  }

  const graph = proof.graph
  if (!isPlainObject(graph)) {
    errors.push('proof.graph missing')
  } else {
    const expectedEdge = {
      blocker: blocker.backendPid,
      waiter: waiter.backendPid,
    }
    if (!Array.isArray(graph.edges) || graph.edges.length !== 1 ||
      !isPlainObject(graph.edges[0]) ||
      graph.edges[0].blocker !== expectedEdge.blocker ||
      graph.edges[0].waiter !== expectedEdge.waiter) {
      errors.push(`lock edges are ${JSON.stringify(graph.edges)}, expected [${JSON.stringify(expectedEdge)}]`)
    }
    if (!isPlainObject(graph.summary) || graph.summary.edgeCount !== 1) {
      errors.push('lock graph edge count must be 1')
    }
    if (!isPlainObject(graph.summary) ||
      !sameArray(graph.summary.blockedPids, [waiter.backendPid])) {
      errors.push('lock graph blocked PIDs must contain only the waiter')
    }
    const b = isPlainObject(graph.sessions) ? graph.sessions[String(blocker.backendPid)] : null
    const w = isPlainObject(graph.sessions) ? graph.sessions[String(waiter.backendPid)] : null
    if (!isPlainObject(b)) errors.push('blocker session missing from lock graph')
    if (!isPlainObject(w)) errors.push('waiter session missing from lock graph')
    if (isPlainObject(b)) {
      if (b.state !== 'idle in transaction') errors.push('blocker is not idle in transaction')
      if (b.backendXid !== String(blocker.xid)) errors.push('blocker lock-graph XID mismatch')
      if (!Array.isArray(b.blockingPids) || b.blockingPids.length !== 0) {
        errors.push('blocker must not be blocked')
      }
      if (!Array.isArray(b.locks) || !b.locks.some(lock => lock.granted === true)) {
        errors.push('blocker holds no granted lock')
      }
    }
    if (isPlainObject(w)) {
      if (w.state !== 'active') errors.push('waiter is not active')
      if (w.waitEventType !== 'Lock') errors.push('waiter is not waiting on a lock')
      if (w.backendXid !== String(waiter.xid)) errors.push('waiter lock-graph XID mismatch')
      if (!sameArray(w.blockingPids, [blocker.backendPid])) {
        errors.push('waiter blocking PIDs must contain exactly the blocker')
      }
      if (!Array.isArray(w.locks) || !w.locks.some(lock => lock.granted === false)) {
        errors.push('waiter holds no ungranted lock')
      }
    }
  }

  const identities = proof.identities
  if (!isPlainObject(identities) || !isPlainObject(identities.waiter) ||
    !isPlainObject(identities.blocker)) {
    errors.push('proof.identities missing')
  } else {
    if (identities.waiter.queryHash !== waiter.registeredQueryHash) {
      errors.push('waiter lock-graph query hash does not match the registered update')
    }
    if (identities.blocker.backendPid !== blocker.backendPid ||
      identities.blocker.backendXid !== String(blocker.xid)) {
      errors.push('blocker identity mismatch')
    }
    if (identities.waiter.backendPid !== waiter.backendPid ||
      identities.waiter.backendXid !== String(waiter.xid)) {
      errors.push('waiter identity mismatch')
    }
  }

  const extra = proof.extraWriters
  if (!isPlainObject(extra) || extra.clean !== true ||
    !Array.isArray(extra.sessions) || extra.sessions.length !== 0 ||
    !Array.isArray(extra.locks) || extra.locks.length !== 0) {
    errors.push('extra database clients or conflicting locks detected')
  }

  if (Array.isArray(proof.errors) && proof.errors.length > 0) {
    errors.push(...proof.errors.map(message => `guest: ${String(message)}`))
  }
  return { ok: errors.length === 0, errors }
}

export function assertContentionProof(proof, expected = {}, options = {}) {
  const result = verifyContentionProof(proof, expected, options)
  if (!result.ok) {
    throw new TypeError(`contention proof rejected: ${result.errors.join('; ')}`)
  }
  return proof
}

/**
 * Compare two proofs across a reconnect or restore. Transport counters and
 * generations change on a fresh link, so compare session identity, the wait
 * edge, the registered update and the observed balances instead.
 */
export function compareContentionStates(before, after) {
  const mismatches = []
  const fields = [
    ['blocker', 'blocker', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'queryState']],
    ['waiter', 'waiter', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'queryState',
      'registeredQueryHash', 'registeredQueryAmount']],
  ]
  for (const [label, key, names] of fields) {
    const a = isPlainObject(before?.[key]) ? before[key] : {}
    const b = isPlainObject(after?.[key]) ? after[key] : {}
    for (const name of names) {
      if (a[name] !== b[name]) {
        mismatches.push(`${label}.${name} changed: ${String(a[name])} -> ${String(b[name])}`)
      }
    }
  }
  if (before?.observerBalance !== after?.observerBalance) {
    mismatches.push('observer balance changed')
  }
  if (before?.blocker?.insideBalance !== after?.blocker?.insideBalance) {
    mismatches.push('blocker inside balance changed')
  }
  const edgeBefore = before?.expectedEdge
  const edgeAfter = after?.expectedEdge
  if (!isPlainObject(edgeBefore) || !isPlainObject(edgeAfter) ||
    edgeBefore.blocker !== edgeAfter.blocker || edgeBefore.waiter !== edgeAfter.waiter) {
    mismatches.push('expected wait edge changed')
  }
  for (const label of ['before', 'after']) {
    const extra = (label === 'before' ? before : after)?.extraWriters
    if (!isPlainObject(extra) || extra.clean !== true) {
      mismatches.push(`${label} has extra writers`)
    }
  }
  return { match: mismatches.length === 0, mismatches }
}

/** Remove raw query text from a proof before storing it in reports or events. */
export function sanitizeContentionProof(proof) {
  const copy = JSON.parse(JSON.stringify(proof))
  if (isPlainObject(copy.graph) && isPlainObject(copy.graph.sessions)) {
    for (const session of Object.values(copy.graph.sessions)) {
      if (isPlainObject(session)) delete session.query
    }
  }
  return copy
}

/**
 * Plan safe recovery for the six contention barrier endpoints (two sessions x
 * app/db). Each session is independent: disarm armed ends, complete a half
 * seal, or relink sealed ends. Anything else blocks and preserves the source.
 */
export function planContentionRecovery(states, epoch) {
  const errors = []
  if (!Array.isArray(states)) return { action: 'blocked', errors: ['states must be an array'] }
  if (!positiveInt(epoch)) return { action: 'blocked', errors: ['epoch must be a positive integer'] }
  const byKey = new Map()
  for (const state of states) {
    if (!isPlainObject(state) || !nonEmptyString(state.sessionId) ||
      (state.role !== 'app' && state.role !== 'db') ||
      typeof state.phase !== 'string' || !Number.isInteger(state.epoch)) {
      errors.push('invalid endpoint state')
      continue
    }
    const key = `${state.sessionId}:${state.role}`
    if (byKey.has(key)) errors.push(`duplicate endpoint ${key}`)
    byKey.set(key, state)
  }
  const sessions = new Set([...byKey.keys()].map(key => key.split(':')[0]))
  if (!sameArray([...sessions].sort(), SESSIONS)) {
    errors.push(`expected sessions ${SESSIONS.join(', ')}, got ${[...sessions].sort().join(', ')}`)
  }
  if (errors.length > 0) return { action: 'blocked', errors }

  const disarm = []
  const seal = []
  for (const sid of SESSIONS) {
    const app = byKey.get(`${sid}:app`)
    const db = byKey.get(`${sid}:db`)
    if (!app || !db) {
      errors.push(`session ${sid} missing an endpoint`)
      continue
    }
    const phases = [app.phase, db.phase]
    if (phases.every(phase => phase === 'open' || phase === 'armed')) {
      if (app.phase === 'armed' && app.epoch !== epoch) errors.push(`app ${sid} epoch mismatch`)
      if (db.phase === 'armed' && db.epoch !== epoch) errors.push(`db ${sid} epoch mismatch`)
      if (app.phase === 'armed') disarm.push({ role: 'app', sessionId: sid })
      if (db.phase === 'armed') disarm.push({ role: 'db', sessionId: sid })
      continue
    }
    if (phases.every(phase => phase === 'sealed')) {
      if (app.epoch !== epoch || db.epoch !== epoch) errors.push(`session ${sid} sealed epoch mismatch`)
      continue
    }
    const appSealed = app.phase === 'sealed' && app.epoch === epoch
    const dbSealed = db.phase === 'sealed' && db.epoch === epoch
    if (appSealed && db.phase === 'armed' && db.epoch === epoch) {
      seal.push({ role: 'db', sessionId: sid })
      continue
    }
    if (dbSealed && app.phase === 'armed' && app.epoch === epoch) {
      seal.push({ role: 'app', sessionId: sid })
      continue
    }
    errors.push(`session ${sid} endpoints are in unsafe phases: app=${app.phase}, db=${db.phase}`)
  }
  if (errors.length > 0) return { action: 'blocked', errors }
  return { action: 'recover', disarm, seal }
}

export const CONTENTION_ENDINGS = [
  'a-commit-b-commit',
  'a-rollback-b-commit',
  'cancel-b-a-commit',
]

export const CONTENTION_ENDING_STEPS = Object.freeze({
  'a-commit-b-commit': Object.freeze([
    Object.freeze({ stepId: 'commit-app-a', targetSession: 'app-a', action: 'commit' }),
    Object.freeze({ stepId: 'observe-app-b', targetSession: 'app-b', action: 'wait-query', expectedBalance: 600 }),
    Object.freeze({ stepId: 'commit-app-b', targetSession: 'app-b', action: 'commit' }),
  ]),
  'a-rollback-b-commit': Object.freeze([
    Object.freeze({ stepId: 'rollback-app-a', targetSession: 'app-a', action: 'rollback' }),
    Object.freeze({ stepId: 'observe-app-b', targetSession: 'app-b', action: 'wait-query', expectedBalance: 700 }),
    Object.freeze({ stepId: 'commit-app-b', targetSession: 'app-b', action: 'commit' }),
  ]),
  'cancel-b-a-commit': Object.freeze([
    Object.freeze({ stepId: 'cancel-app-b', targetSession: 'db', action: 'cancel-backend', targetsSession: 'app-b' }),
    Object.freeze({ stepId: 'observe-cancel', targetSession: 'app-b', action: 'wait-query', expectedState: 'cancelled' }),
    Object.freeze({ stepId: 'rollback-app-b', targetSession: 'app-b', action: 'rollback' }),
    Object.freeze({ stepId: 'commit-app-a', targetSession: 'app-a', action: 'commit' }),
  ]),
})

export const CONTENTION_OUTCOMES = Object.freeze({
  'a-commit-b-commit': 600,
  'a-rollback-b-commit': 700,
  'cancel-b-a-commit': 900,
})

export function endingSteps(ending) {
  if (!CONTENTION_ENDINGS.includes(ending)) {
    throw new TypeError(`unknown contention ending ${JSON.stringify(ending)}`)
  }
  return CONTENTION_ENDING_STEPS[ending].map(step => ({ ...step }))
}

export function expectedContentionOutcome(ending) {
  if (!CONTENTION_ENDINGS.includes(ending)) {
    throw new TypeError(`unknown contention ending ${JSON.stringify(ending)}`)
  }
  return CONTENTION_OUTCOMES[ending]
}

export function isContentionEnding(value) {
  return CONTENTION_ENDINGS.includes(value)
}

export const CONTENTION_SESSIONS = SESSIONS
