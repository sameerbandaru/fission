import { validateDebit, validateProof } from './contracts.mjs'

const PROOF_FIELDS = ['version', 'appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance']
const RECEIPT_FIELDS = ['epoch', 'generation', 'sent', 'received']

function fail(message) {
  throw new Error(message)
}

function requireObject(value, label) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    fail(`${label} must be an object`)
  }
  return value
}

function requirePositiveSafeInteger(value, label) {
  if (!Number.isSafeInteger(value) || value <= 0) {
    fail(`${label} must be a positive safe integer`)
  }
  return value
}

export function verifyReceipts(a, b, epoch = 1, generation = 1) {
  requireObject(a, 'app receipt')
  requireObject(b, 'db receipt')
  if (a.role !== 'app') fail(`app receipt role must be "app", got ${JSON.stringify(a.role)}`)
  if (b.role !== 'db') fail(`db receipt role must be "db", got ${JSON.stringify(b.role)}`)
  requirePositiveSafeInteger(epoch, 'expected epoch')
  requirePositiveSafeInteger(generation, 'expected generation')
  for (const [label, receipt] of [['app', a], ['db', b]]) {
    for (const field of RECEIPT_FIELDS) {
      requirePositiveSafeInteger(receipt[field], `${label}.${field}`)
    }
    if (receipt.epoch !== epoch) fail(`${label} epoch ${receipt.epoch} does not match expected epoch ${epoch}`)
    if (receipt.generation !== generation) {
      fail(`${label} generation ${receipt.generation} does not match expected generation ${generation}`)
    }
  }
  if (a.sent !== b.received) fail(`app sent ${a.sent} does not match db received ${b.received}`)
  if (b.sent !== a.received) fail(`db sent ${b.sent} does not match app received ${a.received}`)
}

export function compareProof(a, b) {
  validateProof(a)
  validateProof(b)
  const mismatches = PROOF_FIELDS.filter(field => a[field] !== b[field])
  return { equal: mismatches.length === 0, mismatches }
}

export function requireSameProof(a, b) {
  const { equal, mismatches } = compareProof(a, b)
  if (!equal) fail(`proof mismatch: ${mismatches.join(', ')}`)
  return a
}

export function expectedOutcomes(debit) {
  validateDebit(debit)
  const inside = 1000 - debit
  return {
    inside,
    outcomes: { commit: inside, rollback: 1000, extra: inside - 200 },
  }
}

export function planBarrierRecovery(states, epoch) {
  if (!Array.isArray(states) || states.length !== 2) {
    fail('barrier states must be an array of exactly two states')
  }
  const seen = new Set()
  for (const state of states) {
    requireObject(state, 'barrier state')
    if (state.role !== 'app' && state.role !== 'db') {
      fail(`barrier state role must be "app" or "db", got ${JSON.stringify(state.role)}`)
    }
    if (typeof state.phase !== 'string') fail(`barrier state ${state.role} phase must be a string`)
    if (!Number.isInteger(state.epoch)) fail(`barrier state ${state.role} epoch must be an integer`)
    if (seen.has(state.role)) fail(`duplicate barrier state role: ${state.role}`)
    seen.add(state.role)
  }
  if (states.every(state => state.phase === 'sealed' && state.epoch === epoch)) {
    return { action: 'relink' }
  }
  if (states.every(state => state.phase === 'open' || state.phase === 'armed')) {
    return {
      action: 'disarm',
      roles: states.filter(state => state.phase === 'armed').map(state => state.role),
    }
  }
  const sealed = states.filter(state => state.phase === 'sealed' && state.epoch === epoch)
  const armed = states.filter(state => state.phase === 'armed' && state.epoch === epoch)
  if (sealed.length === 1 && armed.length === 1) {
    return { action: 'seal', role: armed[0].role }
  }
  return { action: 'blocked' }
}

export function createClock(now = () => Date.now()) {
  if (typeof now !== 'function') fail('now must be a function')
  const read = () => {
    const value = now()
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      fail('now() must return a finite number')
    }
    return value
  }
  // Validate the injected clock once. Keep that reading as the first `now()`
  // answer so an injected sequence is not consumed twice.
  let pending = read()
  const clock = {
    now() {
      if (pending !== undefined) {
        const value = pending
        pending = undefined
        return value
      }
      return read()
    },
    elapsed(start) {
      if (typeof start !== 'number' || !Number.isFinite(start)) {
        fail('elapsed start must be a finite number')
      }
      return clock.now() - start
    },
  }
  return clock
}
