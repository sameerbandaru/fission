import test from 'node:test'
import assert from 'node:assert/strict'
import {
  CONTENTION_PARTICIPANTS,
  isContentionInput,
  validateWorkload,
} from './workload.mjs'

function contention(overrides = {}) {
  return {
    workload: 'contention',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    ...overrides,
  }
}

test('validateWorkload keeps the v1 pair contract and implicit session', () => {
  const spec = validateWorkload({ source: { app: 'vm-app', db: 'vm-db' } })
  assert.equal(spec.kind, 'pair')
  assert.deepEqual(spec.source, { app: 'vm-app', db: 'vm-db' })
  assert.deepEqual(spec.sessions, [{ id: 'app', appId: 'app', dbId: 'db' }])

  const explicit = validateWorkload({
    workload: 'pair',
    source: { app: 'vm-app', db: 'vm-db' },
    sessions: [{ id: 'app', appId: 'app', dbId: 'db' }],
  })
  assert.equal(explicit.kind, 'pair')

  assert.throws(() => validateWorkload({ source: { app: 'vm', db: 'vm' } }), /distinct/)
  assert.throws(() => validateWorkload({ source: { app: 'vm', db: '' } }), /non-empty/)
  assert.throws(() => validateWorkload({ source: { app: 'vm', db: 'db', extra: 'x' } }), /unexpected/)
  assert.throws(() => validateWorkload({
    source: { app: 'vm-app', db: 'vm-db' },
    sessions: [{ id: 'app-a', appId: 'app-a', dbId: 'db' }],
  }), /implicit app->db session/)
  assert.throws(() => validateWorkload({ workload: 'unknown', source: { app: 'a', db: 'b' } }), /unknown workload/)
  assert.throws(() => validateWorkload({ source: { app: 'a', db: 'b' }, transport: 'framed' }), /pair workload does not support framed/)
  assert.throws(() => validateWorkload({ workload: 'contention', source: { db: 'd', 'app-a': 'a', 'app-b': 'b' }, sessions: [{ id: 'app-a', appId: 'app-a', dbId: 'db' }, { id: 'app-b', appId: 'app-b', dbId: 'db' }], transport: 'bogus' }), /unknown transport/)
})

test('validateWorkload accepts exactly db, app-a and app-b with two sessions', () => {
  const spec = validateWorkload(contention())
  assert.equal(spec.kind, 'contention')
  assert.equal(spec.transport, 'relay')
  assert.deepEqual(spec.source, { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' })
  assert.equal(validateWorkload(contention({ transport: 'framed' })).transport, 'framed')
  assert.deepEqual(spec.sessions, [
    { id: 'app-a', appId: 'app-a', dbId: 'db' },
    { id: 'app-b', appId: 'app-b', dbId: 'db' },
  ])
  assert.equal(CONTENTION_PARTICIPANTS.length, 3)
  assert.equal(isContentionInput(contention()), true)
  assert.equal(isContentionInput({ workload: 'pair' }), false)
})

test('validateWorkload rejects missing participants, reused identities and bad sessions', () => {
  const missing = contention()
  delete missing.source['app-b']
  assert.throws(() => validateWorkload(missing), /missing "app-b"/)

  const extra = contention()
  extra.source['app-c'] = 'vm-c'
  assert.throws(() => validateWorkload(extra), /unexpected "app-c"/)

  const reused = contention()
  reused.source['app-b'] = reused.source['app-a']
  assert.throws(() => validateWorkload(reused), /reused/)

  const blank = contention()
  blank.source.db = '   '
  assert.throws(() => validateWorkload(blank), /non-empty/)

  const missingSession = contention()
  missingSession.sessions.pop()
  assert.throws(() => validateWorkload(missingSession), /exactly 2 entries/)

  const duplicateSession = contention()
  duplicateSession.sessions[1] = { ...duplicateSession.sessions[0] }
  assert.throws(() => validateWorkload(duplicateSession), /duplicate session id/)

  const wrongApp = contention()
  wrongApp.sessions[0].appId = 'app-b'
  assert.throws(() => validateWorkload(wrongApp), /must map to app participant/)

  const wrongDb = contention()
  wrongDb.sessions[1].dbId = 'app-a'
  assert.throws(() => validateWorkload(wrongDb), /must target db participant/)

  const unknownSession = contention()
  unknownSession.sessions[0].id = 'app-c'
  assert.throws(() => validateWorkload(unknownSession), /unexpected session id/)

  const extraSessionField = contention()
  extraSessionField.sessions[0].extra = true
  assert.throws(() => validateWorkload(extraSessionField), /unexpected "extra"/)
})
