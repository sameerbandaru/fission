// F38: Generalized multi-participant topology and session registry.
// Keeps v1 single-session contracts intact while supporting N app participants
// (e.g., app-a, app-b) connected to a shared database participant.

const PARTICIPANT_ID = /^[a-z][a-z0-9-]{0,31}$/
const ROLES = ['app', 'db']

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function positiveInt(value) {
  return typeof value === 'number' && Number.isInteger(value) && value > 0
}

function fail(message) {
  throw new TypeError(`topology: ${message}`)
}

/**
 * Validate a generalized multi-participant topology.
 * Expected shape:
 * {
 *   version: 2,
 *   network: { id, egress: false },
 *   participants: [{ id, role: 'app'|'db', vmId, diskId, ip? }],
 *   sessions: [{ id, appId, dbId, peerRole: 'db' }],
 * }
 */
export function validateMultiTopology(topology) {
  if (!isPlainObject(topology)) fail('must be an object')
  if (topology.version !== 2) fail('version must be 2')

  if (!isPlainObject(topology.network)) fail('network must be an object')
  if (typeof topology.network.id !== 'string' || topology.network.id.length === 0) {
    fail('network.id must be a non-empty string')
  }
  if (topology.network.egress !== false) {
    fail('network.egress must be false (private isolated network required)')
  }

  if (!Array.isArray(topology.participants) || topology.participants.length < 2) {
    fail('participants must contain at least 2 entries')
  }

  const byId = new Map()
  const vmIds = new Set()
  const diskIds = new Set()
  const dbParticipants = []
  const appParticipants = []

  for (const participant of topology.participants) {
    if (!isPlainObject(participant)) fail('participant must be an object')
    const { id, role, vmId, diskId } = participant
    if (typeof id !== 'string' || !PARTICIPANT_ID.test(id)) {
      fail(`invalid participant id ${JSON.stringify(id)}`)
    }
    if (byId.has(id)) fail(`duplicate participant id "${id}"`)
    if (!ROLES.includes(role)) fail(`participant "${id}" has invalid role "${role}"`)
    if (typeof vmId !== 'string' || vmId.length === 0) fail(`participant "${id}" missing vmId`)
    if (typeof diskId !== 'string' || diskId.length === 0) fail(`participant "${id}" missing diskId`)
    if (vmIds.has(vmId)) fail(`reused vmId "${vmId}" across participants`)
    if (diskIds.has(diskId)) fail(`reused diskId "${diskId}" across participants`)

    vmIds.add(vmId)
    diskIds.add(diskId)
    byId.set(id, participant)
    if (role === 'db') dbParticipants.push(participant)
    else appParticipants.push(participant)
  }

  if (dbParticipants.length !== 1) {
    fail(`expected exactly 1 db participant, got ${dbParticipants.length}`)
  }
  if (appParticipants.length < 1) {
    fail('expected at least 1 app participant')
  }

  if (!Array.isArray(topology.sessions) || topology.sessions.length !== appParticipants.length) {
    fail('sessions must list exactly one entry per app participant')
  }

  const sessionIds = new Set()
  const coveredApps = new Set()
  const dbId = dbParticipants[0].id

  for (const session of topology.sessions) {
    if (!isPlainObject(session)) fail('session must be an object')
    if (typeof session.id !== 'string' || !PARTICIPANT_ID.test(session.id)) {
      fail(`invalid session id ${JSON.stringify(session.id)}`)
    }
    if (sessionIds.has(session.id)) fail(`duplicate session id "${session.id}"`)
    if (!byId.has(session.appId) || byId.get(session.appId).role !== 'app') {
      fail(`session "${session.id}" references invalid appId "${session.appId}"`)
    }
    if (session.dbId !== dbId) {
      fail(`session "${session.id}" references unknown dbId "${session.dbId}"`)
    }
    if (coveredApps.has(session.appId)) {
      fail(`app participant "${session.appId}" registered in multiple sessions`)
    }
    sessionIds.add(session.id)
    coveredApps.add(session.appId)
  }

  return topology
}

/**
 * Convert a v1 single-pair topology into a validated v2 multi-participant topology.
 */
export function normalizeV1Topology(v1) {
  if (!isPlainObject(v1)) fail('v1 topology must be an object')
  const vms = v1.vms
  const disks = v1.disks
  if (!isPlainObject(vms) || !isPlainObject(disks)) {
    fail('v1 topology must include vms and disks maps')
  }
  return validateMultiTopology({
    version: 2,
    network: { id: v1.network, egress: false },
    participants: [
      { id: 'app', role: 'app', vmId: vms.app, diskId: disks.app },
      { id: 'db', role: 'db', vmId: vms.db, diskId: disks.db, ip: v1.ip ?? null },
    ],
    sessions: [{ id: 'app', appId: 'app', dbId: 'db' }],
  })
}

/**
 * In-memory session registry tracking independent generations and epochs per session.
 */
export function createSessionRegistry(topology) {
  validateMultiTopology(topology)
  const sessions = new Map()
  for (const session of topology.sessions) {
    sessions.set(session.id, {
      id: session.id,
      appId: session.appId,
      dbId: session.dbId,
      phase: 'idle',
      generation: 0,
      epoch: 0,
      lastEpoch: 0,
    })
  }

  function requireSession(sessionId) {
    const entry = sessions.get(sessionId)
    if (!entry) throw new RangeError(`unknown session "${sessionId}"`)
    return entry
  }

  return {
    list() {
      return [...sessions.values()].map(s => ({ ...s }))
    },
    get(sessionId) {
      return { ...requireSession(sessionId) }
    },
    attach(sessionId, generation) {
      const entry = requireSession(sessionId)
      if (!positiveInt(generation)) throw new RangeError('generation must be a positive integer')
      if (entry.phase !== 'idle' && entry.phase !== 'sealed') {
        throw new Error(`session "${sessionId}" cannot attach in phase "${entry.phase}"`)
      }
      if (generation <= entry.generation) {
        throw new RangeError(`session "${sessionId}" generation must increase (got ${generation}, last ${entry.generation})`)
      }
      entry.generation = generation
      entry.epoch = 0
      entry.phase = 'open'
      return { ...entry }
    },
    arm(sessionId, epoch) {
      const entry = requireSession(sessionId)
      if (!positiveInt(epoch)) throw new RangeError('epoch must be a positive integer')
      if (entry.phase !== 'open') {
        throw new Error(`session "${sessionId}" cannot arm in phase "${entry.phase}"`)
      }
      if (epoch <= entry.lastEpoch) {
        throw new RangeError(`session "${sessionId}" epoch ${epoch} already consumed`)
      }
      entry.epoch = epoch
      entry.lastEpoch = epoch
      entry.phase = 'armed'
      return { ...entry }
    },
    seal(sessionId, epoch) {
      const entry = requireSession(sessionId)
      if (entry.phase !== 'armed' || entry.epoch !== epoch) {
        throw new Error(`session "${sessionId}" is not armed for epoch ${epoch}`)
      }
      entry.phase = 'sealed'
      return { ...entry }
    },
    disarm(sessionId, epoch) {
      const entry = requireSession(sessionId)
      if (entry.phase !== 'armed' || entry.epoch !== epoch) {
        throw new Error(`session "${sessionId}" is not armed for epoch ${epoch}`)
      }
      entry.phase = 'open'
      entry.epoch = 0
      return { ...entry }
    },
  }
}

/**
 * Verify reciprocal drain receipts across every registered session for a barrier epoch.
 * Rejects missing, duplicate, extra, stale, mismatched generation or asymmetric byte counts.
 */
export function verifyMultiSessionReceipts(epoch, expectedSessionIds, appReceipts, dbReceipts) {
  if (!positiveInt(epoch)) throw new RangeError('epoch must be a positive integer')
  if (!Array.isArray(expectedSessionIds) || expectedSessionIds.length === 0) {
    throw new RangeError('expectedSessionIds must be a non-empty array')
  }
  const expected = new Set(expectedSessionIds)
  if (expected.size !== expectedSessionIds.length) {
    throw new RangeError('expectedSessionIds contains duplicates')
  }
  if (!isPlainObject(appReceipts) || !isPlainObject(dbReceipts)) {
    throw new TypeError('appReceipts and dbReceipts must be maps keyed by sessionId')
  }

  for (const label of [['appReceipts', appReceipts], ['dbReceipts', dbReceipts]]) {
    const [name, map] = label
    for (const key of Object.keys(map)) {
      if (!expected.has(key)) throw new Error(`${name} contains unexpected session "${key}"`)
    }
    for (const id of expected) {
      if (!Object.hasOwn(map, id) || !isPlainObject(map[id])) {
        throw new Error(`${name} missing receipt for session "${id}"`)
      }
    }
  }

  const verified = {}
  for (const id of expected) {
    const app = appReceipts[id]
    const db = dbReceipts[id]
    if (app.role !== 'app' || db.role !== 'db') {
      throw new Error(`session "${id}" has wrong participant roles`)
    }
    for (const [name, rec] of [['app', app], ['db', db]]) {
      for (const field of ['epoch', 'generation', 'sent', 'received']) {
        if (!positiveInt(rec[field])) {
          throw new Error(`session "${id}" ${name}.${field} must be a positive integer`)
        }
      }
    }
    if (app.epoch !== epoch || db.epoch !== epoch) {
      throw new Error(`session "${id}" epoch mismatch (expected ${epoch})`)
    }
    if (app.generation !== db.generation) {
      throw new Error(`session "${id}" generation mismatch (app=${app.generation}, db=${db.generation})`)
    }
    if (app.sent !== db.received || app.received !== db.sent) {
      throw new Error(`session "${id}" unmatched stream offsets`)
    }
    verified[id] = { epoch, generation: app.generation, appToDb: app.sent, dbToApp: app.received }
  }
  return verified
}
