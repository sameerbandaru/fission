// F77: Workload contracts. The v1 pair workload stays byte-for-byte compatible;
// the approved contention workload admits exactly db, app-a and app-b with two
// registered sessions. Validation happens before any provider allocation.

export const WORKLOAD_KINDS = ['pair', 'contention']
export const TRANSPORTS = ['relay', 'framed']
export const CONTENTION_PARTICIPANTS = ['db', 'app-a', 'app-b']
export const CONTENTION_APPS = ['app-a', 'app-b']
export const PAIR_SESSIONS = Object.freeze([
  Object.freeze({ id: 'app', appId: 'app', dbId: 'db' }),
])

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function fail(message) {
  throw new TypeError(`workload: ${message}`)
}

function requireNonEmptyString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    fail(`${label} must be a non-empty string`)
  }
  return value
}

function requireExactKeys(object, keys, label) {
  for (const key of keys) {
    if (!Object.hasOwn(object, key)) fail(`${label} missing "${key}"`)
  }
  for (const key of Object.keys(object)) {
    if (!keys.includes(key)) fail(`${label} has unexpected "${key}"`)
  }
}

function validatePairSource(source) {
  if (!isPlainObject(source)) fail('source must be an object')
  requireExactKeys(source, ['app', 'db'], 'source')
  requireNonEmptyString(source.app, 'source.app')
  requireNonEmptyString(source.db, 'source.db')
  if (source.app === source.db) fail('source.app and source.db must be distinct')
  return { app: source.app, db: source.db }
}

function validateContentionSource(source) {
  if (!isPlainObject(source)) fail('source must be an object')
  requireExactKeys(source, CONTENTION_PARTICIPANTS, 'source')
  const normalized = {}
  const seen = new Set()
  for (const id of CONTENTION_PARTICIPANTS) {
    const value = requireNonEmptyString(source[id], `source["${id}"]`)
    if (seen.has(value)) fail(`source identity "${value}" is reused`)
    seen.add(value)
    normalized[id] = value
  }
  return normalized
}

function validateContentionSessions(sessions) {
  if (!Array.isArray(sessions)) fail('sessions must be an array')
  if (sessions.length !== CONTENTION_APPS.length) {
    fail(`sessions must contain exactly ${CONTENTION_APPS.length} entries`)
  }
  const byId = new Map()
  for (const session of sessions) {
    if (!isPlainObject(session)) fail('session must be an object')
    requireExactKeys(session, ['id', 'appId', 'dbId'], 'session')
    const id = requireNonEmptyString(session.id, 'session.id')
    requireNonEmptyString(session.appId, `session "${id}".appId`)
    requireNonEmptyString(session.dbId, `session "${id}".dbId`)
    if (byId.has(id)) fail(`duplicate session id "${id}"`)
    if (!CONTENTION_APPS.includes(id)) fail(`unexpected session id "${id}"`)
    if (session.appId !== id) fail(`session "${id}" must map to app participant "${id}"`)
    if (session.dbId !== 'db') fail(`session "${id}" must target db participant "db"`)
    byId.set(id, { id, appId: session.appId, dbId: session.dbId })
  }
  for (const id of CONTENTION_APPS) {
    if (!byId.has(id)) fail(`missing session "${id}"`)
  }
  return CONTENTION_APPS.map(id => byId.get(id))
}

/**
 * Validate a run workload input and return its normalized form.
 * - pair: source { app, db } distinct; session list is the implicit v1 session.
 * - contention: source { db, 'app-a', 'app-b' } distinct; exactly two sessions.
 */
export function validateWorkload(input) {
  if (!isPlainObject(input)) fail('input must be an object')
  const workload = input.workload === undefined ? 'pair' : input.workload
  if (!WORKLOAD_KINDS.includes(workload)) {
    fail(`unknown workload ${JSON.stringify(workload)}`)
  }
  const transport = input.transport === undefined ? 'relay' : input.transport
  if (!TRANSPORTS.includes(transport)) {
    fail(`unknown transport ${JSON.stringify(transport)}`)
  }
  if (workload === 'pair') {
    if (transport !== 'relay') fail('pair workload does not support framed transport')
    const source = validatePairSource(input.source)
    if (input.sessions !== undefined) {
      if (!Array.isArray(input.sessions) || input.sessions.length !== 1 ||
        !isPlainObject(input.sessions[0]) ||
        input.sessions[0].id !== 'app' || input.sessions[0].appId !== 'app' ||
        input.sessions[0].dbId !== 'db') {
        fail('pair workload only admits the implicit app->db session')
      }
    }
    return {
      kind: 'pair',
      transport: 'relay',
      source,
      sessions: PAIR_SESSIONS.map(session => ({ ...session })),
    }
  }
  const source = validateContentionSource(input.source)
  const sessions = validateContentionSessions(input.sessions)
  return { kind: 'contention', transport, source, sessions }
}

/**
 * True when the input explicitly asks for the contention workload. Used by
 * callers that must branch on the workload before allocation.
 */
export function isContentionInput(input) {
  return isPlainObject(input) && input.workload === 'contention'
}
