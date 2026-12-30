import test from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { openStore, NotFoundError, ValidationError, RevisionConflictError, RequestConflictError, ImmutableError } from '../store/store.mjs'
import { createApiServer, readSse } from './server.mjs'

function makeClock(start = '2026-12-26T00:00:00.000Z') {
  let tick = 0
  return () => new Date(Date.parse(start) + tick++ * 1000).toISOString()
}

async function startEnv(t, options = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'fission-api-'))
  const dbPath = join(dir, 'store.sqlite')
  const store = openStore(dbPath, { now: makeClock() })
  let api = null
  t.after(async () => {
    if (api) {
      try {
        await api.close()
      } catch {}
    }
    try {
      store.close()
    } catch {}
    rmSync(dir, { recursive: true, force: true })
  })
  api = await createApiServer({ store, ...options })
  return { dir, dbPath, store, api }
}

const RUN = {
  requestId: 'req-run-1',
  runId: 'run-1',
  imageDigest: 'sha256:abc123',
  clusterId: 'cluster-1',
  source: { app: 'vm-app', db: 'vm-db' },
  debit: 100,
}

function hasHeader(headers, name) {
  const lower = name.toLowerCase()
  if (typeof headers.get === 'function') return headers.get(name) !== null
  return Object.keys(headers).some(key => key.toLowerCase() === lower)
}

function headerValue(headers, name) {
  if (typeof headers.get === 'function') return headers.get(name)
  const lower = name.toLowerCase()
  const key = Object.keys(headers).find(k => k.toLowerCase() === lower)
  return key === undefined ? undefined : headers[key]
}

function assertNoCors(res) {
  if (typeof res.headers.forEach === 'function' && typeof res.headers.get === 'function') {
    res.headers.forEach((_value, key) => {
      assert.ok(!key.toLowerCase().startsWith('access-control-'), `unexpected CORS header ${key}`)
    })
  } else {
    for (const key of Object.keys(res.headers)) {
      assert.ok(!key.toLowerCase().startsWith('access-control-'), `unexpected CORS header ${key}`)
    }
  }
}

async function call(api, method, path, body, options = {}) {
  const headers = { ...(options.headers ?? {}) }
  if (!options.omitSecret) {
    headers['x-fission-secret'] = options.secret ?? api.secret
  }
  let payload
  if (body !== undefined) {
    payload = typeof body === 'string' ? body : JSON.stringify(body)
    const hasContentType = Object.keys(headers).some(key => key.toLowerCase() === 'content-type')
    if (!hasContentType) headers['content-type'] = 'application/json'
  }
  return fetch(api.url + path, { method, headers, body: payload })
}

async function callJson(api, method, path, body, options) {
  const res = await call(api, method, path, body, options)
  const text = await res.text()
  let json = null
  try {
    json = JSON.parse(text)
  } catch {}
  return { res, status: res.status, text, json }
}

async function createRun(api, overrides = {}) {
  const { status, json } = await callJson(api, 'POST', '/v1/runs', { ...RUN, ...overrides })
  assert.equal(status, 201)
  return json
}

function controlledDispatch() {
  const calls = []
  const pending = []
  const dispatch = operation => {
    calls.push(operation)
    return new Promise((resolve, reject) => {
      pending.push({ operation, resolve, reject })
    })
  }
  return { dispatch, calls, pending }
}

async function waitFor(fn, { timeout = 3000, interval = 10, label = 'condition' } = {}) {
  const start = Date.now()
  for (;;) {
    const value = await fn()
    if (value) return value
    if (Date.now() - start > timeout) throw new Error(`waitFor timed out: ${label}`)
    await new Promise(resolve => setTimeout(resolve, interval))
  }
}

function tick(ms = 20) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function withTimeout(promise, ms, label) {
  let timer
  return Promise.race([
    Promise.resolve(promise).finally(() => clearTimeout(timer)),
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms)
    }),
  ])
}

function rawRequest(api, { method = 'GET', path = '/', headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({
      hostname: api.host,
      port: api.port,
      method,
      path,
      headers,
    }, res => {
      const chunks = []
      res.on('data', chunk => chunks.push(chunk))
      res.on('end', () => resolve({
        status: res.statusCode,
        headers: res.headers,
        text: Buffer.concat(chunks).toString('utf8'),
      }))
    })
    req.on('error', reject)
    if (body !== undefined) req.write(body)
    req.end()
  })
}

async function openSse(api, runId, after) {
  const ac = new AbortController()
  const suffix = after === undefined ? '' : `?after=${after}`
  const res = await fetch(`${api.url}/v1/runs/${runId}/events${suffix}`, {
    headers: { 'x-fission-secret': api.secret },
    signal: ac.signal,
  })
  return { res, ac }
}

function collect(res, signal, after = 0) {
  const events = []
  let failure = null
  const done = (async () => {
    try {
      for await (const event of readSse(res, { signal, after })) events.push(event)
    } catch (error) {
      if (error?.name !== 'AbortError') failure = error
    }
  })()
  return { events, done, failure: () => failure }
}

// Reads raw SSE text until predicate(text) holds, then returns the reader so
// the caller can abort the request.
async function readRawUntil(res, predicate, { timeout = 3000 } = {}) {
  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let text = ''
  const start = Date.now()
  while (!predicate(text)) {
    const remaining = timeout - (Date.now() - start)
    if (remaining <= 0) {
      try {
        await reader.cancel()
      } catch {}
      throw new Error(`timed out reading SSE; got: ${JSON.stringify(text)}`)
    }
    let timer
    let result
    try {
      result = await Promise.race([
        reader.read(),
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error(`SSE read timed out; got: ${JSON.stringify(text)}`)), remaining)
        }),
      ])
    } finally {
      clearTimeout(timer)
    }
    if (result.done) break
    text += decoder.decode(result.value, { stream: true })
  }
  return { text, reader }
}

// ---------------------------------------------------------------------------
// Option validation
// ---------------------------------------------------------------------------

test('createApiServer validates its options and defaults the secret', async (t) => {
  await assert.rejects(() => createApiServer(), TypeError)
  await assert.rejects(() => createApiServer({ store: null }), TypeError)
  await assert.rejects(() => createApiServer({ store: {} }), TypeError)
  const env = await startEnv(t)
  const { store } = env

  await assert.rejects(() => createApiServer({ store, dispatch: 'nope' }), TypeError)
  await assert.rejects(() => createApiServer({ store, secret: '' }), TypeError)
  await assert.rejects(() => createApiServer({ store, secret: 123 }), TypeError)
  await assert.rejects(() => createApiServer({ store, host: '0.0.0.0' }), TypeError)
  await assert.rejects(() => createApiServer({ store, host: '::1' }), TypeError)
  await assert.rejects(() => createApiServer({ store, port: -1 }), TypeError)
  await assert.rejects(() => createApiServer({ store, port: 70000 }), TypeError)
  await assert.rejects(() => createApiServer({ store, port: 1.5 }), TypeError)
  await assert.rejects(() => createApiServer({ store, pollMs: 0 }), TypeError)
  await assert.rejects(() => createApiServer({ store, pollMs: -5 }), TypeError)
  await assert.rejects(() => createApiServer({ store, pollMs: Number.NaN }), TypeError)
  await assert.rejects(() => createApiServer({ store, evidenceSource: 'bogus' }), TypeError)
  await assert.rejects(() => createApiServer({ store, evidenceSource: 1 }), TypeError)
  await assert.rejects(() => createApiServer({ store, now: 'later' }), TypeError)

  assert.match(env.api.secret, /^[0-9a-f]{64}$/)
  assert.equal(env.api.url, `http://127.0.0.1:${env.api.port}`)
  assert.ok(!env.api.url.includes(env.api.secret))
  assert.ok(env.api.port > 0)

  // A caller-supplied secret is used verbatim.
  const custom = await startEnv(t, { secret: 'caller-supplied-secret-value' })
  assert.equal(custom.api.secret, 'caller-supplied-secret-value')
  const ok = await call(custom.api, 'GET', '/v1/runs/unknown', undefined, { secret: 'caller-supplied-secret-value' })
  assert.equal(ok.status, 404)
  const wrong = await call(custom.api, 'GET', '/v1/runs/unknown', undefined, { secret: 'not-the-secret' })
  assert.equal(wrong.status, 401)
})

// ---------------------------------------------------------------------------
// Authentication and browser-facing security
// ---------------------------------------------------------------------------

test('auth/security: health, secret header, origin, host, CORS and body limits', async (t) => {
  const env = await startEnv(t)
  const { api, store } = env
  const secret = api.secret
  const bodies = []
  const remember = async (res) => {
    const text = await res.text()
    bodies.push(text)
    return text
  }

  // /health is unauthenticated and carries no sensitive data.
  const health = await fetch(`${api.url}/health`)
  assert.equal(health.status, 200)
  assert.deepEqual(JSON.parse(await remember(health)), { ok: true })
  assertNoCors(health)

  // /v1 requires the session secret in the header.
  const missing = await call(api, 'GET', '/v1/runs/run-x', undefined, { omitSecret: true })
  assert.equal(missing.status, 401)
  assert.equal(JSON.parse(await remember(missing)).code, 'unauthorized')
  assertNoCors(missing)

  const wrong = await call(api, 'GET', '/v1/runs/run-x', undefined, { secret: 'definitely-wrong' })
  assert.equal(wrong.status, 401)
  await remember(wrong)

  const wrongLength = await call(api, 'GET', '/v1/runs/run-x', undefined, { secret: secret.slice(0, -1) })
  assert.equal(wrongLength.status, 401)
  await remember(wrongLength)

  // A secret supplied in the URL is ignored.
  const inQuery = await call(api, 'GET', `/v1/runs/run-x?secret=${secret}`, undefined, { omitSecret: true })
  assert.equal(inQuery.status, 401)
  await remember(inQuery)

  const authed = await call(api, 'GET', '/v1/runs/run-x')
  assert.equal(authed.status, 404)
  const authedBody = JSON.parse(await remember(authed))
  assert.equal(authedBody.code, 'not-found')

  // Foreign origin is rejected with no CORS headers.
  const evilOrigin = await call(api, 'GET', '/v1/runs/run-x', undefined, {
    headers: { origin: 'http://evil.example' },
  })
  assert.equal(evilOrigin.status, 403)
  assert.equal(JSON.parse(await remember(evilOrigin)).code, 'forbidden-origin')
  assertNoCors(evilOrigin)

  const nullOrigin = await call(api, 'GET', '/v1/runs/run-x', undefined, {
    headers: { origin: 'null' },
  })
  assert.equal(nullOrigin.status, 403)
  await remember(nullOrigin)

  const slashOrigin = await call(api, 'GET', '/v1/runs/run-x', undefined, {
    headers: { origin: `${api.url}/` },
  })
  assert.equal(slashOrigin.status, 403)
  await remember(slashOrigin)

  // A foreign-origin write must not touch the store.
  const evilWrite = await call(api, 'POST', '/v1/runs', RUN, {
    headers: { origin: 'http://evil.example' },
  })
  assert.equal(evilWrite.status, 403)
  await remember(evilWrite)
  assert.throws(() => store.getRun('run-1'), NotFoundError)

  // Exact loopback origins are accepted.
  for (const origin of [`http://127.0.0.1:${api.port}`, `http://localhost:${api.port}`]) {
    const res = await call(api, 'GET', '/v1/runs/run-x', undefined, { headers: { origin } })
    assert.equal(res.status, 404, `origin ${origin} should pass origin check`)
    assertNoCors(res)
    await remember(res)
  }

  // OPTIONS never returns CORS headers.
  const optionsNoOrigin = await fetch(`${api.url}/v1/runs`, { method: 'OPTIONS' })
  assert.ok([403, 405].includes(optionsNoOrigin.status))
  assertNoCors(optionsNoOrigin)
  await remember(optionsNoOrigin)

  const optionsEvil = await fetch(`${api.url}/v1/runs`, {
    method: 'OPTIONS',
    headers: { origin: 'http://evil.example' },
  })
  assert.equal(optionsEvil.status, 403)
  assertNoCors(optionsEvil)
  await remember(optionsEvil)

  // Wrong Host header is rejected (fetch cannot override Host, so use node:http).
  const wrongHost = await rawRequest(api, {
    method: 'GET',
    path: '/v1/runs/run-x',
    headers: { host: 'evil.example:1234', 'x-fission-secret': secret },
  })
  assert.equal(wrongHost.status, 403)
  assert.equal(JSON.parse(wrongHost.text).code, 'forbidden-host')
  assert.ok(!hasHeader(wrongHost.headers, 'access-control-allow-origin'))

  const wrongHostNoSecret = await rawRequest(api, {
    method: 'GET',
    path: '/v1/runs/run-x',
    headers: { host: `evil.example:${api.port}` },
  })
  assert.equal(wrongHostNoSecret.status, 403)
  assert.equal(JSON.parse(wrongHostNoSecret.text).code, 'forbidden-host')

  // Both loopback Host spellings are accepted.
  const goodHost127 = await rawRequest(api, {
    path: '/v1/runs/run-x',
    headers: { host: `127.0.0.1:${api.port}`, 'x-fission-secret': secret },
  })
  assert.equal(goodHost127.status, 404)
  const goodHostLocalhost = await rawRequest(api, {
    path: '/v1/runs/run-x',
    headers: { host: `LOCALHOST:${api.port}`, 'x-fission-secret': secret },
  })
  assert.equal(goodHostLocalhost.status, 404)

  // Body validation happens before any store call.
  const textPlain = await call(api, 'POST', '/v1/runs', JSON.stringify(RUN), {
    headers: { 'content-type': 'text/plain' },
  })
  assert.ok([400, 415].includes(textPlain.status))
  assert.equal(JSON.parse(await remember(textPlain)).code, 'unsupported-media-type')

  const noContentType = await call(api, 'POST', '/v1/runs', JSON.stringify(RUN), {
    headers: { 'content-type': '' },
  })
  assert.ok([400, 415].includes(noContentType.status))
  await remember(noContentType)

  const malformed = await call(api, 'POST', '/v1/runs', '{"requestId":')
  assert.equal(malformed.status, 400)
  assert.equal(JSON.parse(await remember(malformed)).code, 'invalid-json')

  for (const raw of ['[]', 'null', '"text"', '42']) {
    const res = await call(api, 'POST', '/v1/runs', raw)
    assert.equal(res.status, 400, `body ${raw} must be rejected`)
    await remember(res)
  }

  const oversized = await call(api, 'POST', '/v1/runs', JSON.stringify({
    ...RUN,
    requestId: 'req-oversized',
    padding: 'a'.repeat(70000),
  }))
  assert.ok([400, 413].includes(oversized.status))
  assert.equal(JSON.parse(await remember(oversized)).code, 'payload-too-large')

  // No rejected write created anything.
  assert.throws(() => store.getRun('run-1'), NotFoundError)

  // The secret never appears in any response body or URL.
  for (const body of bodies) {
    assert.ok(!body.includes(secret), 'secret leaked into a response body')
  }
  assert.ok(!api.url.includes(secret))
})

// ---------------------------------------------------------------------------
// Run creation
// ---------------------------------------------------------------------------

test('POST /v1/runs creates, deduplicates by content and rejects conflicts', async (t) => {
  const env = await startEnv(t)
  const { api, store } = env

  const first = await callJson(api, 'POST', '/v1/runs', RUN)
  assert.equal(first.status, 201)
  assert.equal(first.json.revision, 0)
  assert.equal(first.json.run.id, 'run-1')
  assert.equal(first.json.run.revision, 0)
  assert.equal(first.json.run.phase, 'source')
  assert.equal(first.json.run.imageDigest, RUN.imageDigest)
  assert.equal(first.json.run.clusterId, RUN.clusterId)
  assert.deepEqual(first.json.run.source, RUN.source)
  assert.equal(first.json.run.debit, 100)
  assert.equal(first.json.run.openingAmount, 1000)
  assert.equal(store.snapshot('run-1').events.length, 1)
  assert.equal(store.snapshot('run-1').events[0].type, 'run.created')

  // Identical payload returns the existing run.
  const dup = await callJson(api, 'POST', '/v1/runs', RUN)
  assert.equal(dup.status, 200)
  assert.equal(dup.json.duplicate, true)
  assert.deepEqual(dup.json.run, first.json.run)
  assert.equal(store.snapshot('run-1').events.length, 1)

  // Same runId with different inputs conflicts.
  for (const changed of [
    { debit: 200 },
    { imageDigest: 'sha256:other' },
    { clusterId: 'cluster-2' },
    { source: { app: 'vm-app', db: 'vm-db-2' } },
  ]) {
    const conflict = await callJson(api, 'POST', '/v1/runs', { ...RUN, ...changed })
    assert.equal(conflict.status, 409, `changed ${JSON.stringify(changed)}`)
    assert.equal(conflict.json.code, 'conflict')
  }

  // Invalid debit or opening amount is domain validation.
  for (const debit of [0, 801, -10, '100', 1.5, null, undefined]) {
    const res = await callJson(api, 'POST', '/v1/runs', { ...RUN, runId: `run-bad-${String(debit)}`, debit })
    assert.equal(res.status, 422, `debit ${String(debit)}`)
    assert.equal(res.json.code, 'invalid')
  }
  const badOpening = await callJson(api, 'POST', '/v1/runs', { ...RUN, runId: 'run-open', openingAmount: 500 })
  assert.equal(badOpening.status, 422)
  const sameGuests = await callJson(api, 'POST', '/v1/runs', {
    ...RUN,
    runId: 'run-same',
    source: { app: 'vm-app', db: 'vm-app' },
  })
  assert.equal(sameGuests.status, 422)

  // Missing or mistyped fields are malformed requests.
  for (const missing of ['requestId', 'runId', 'imageDigest', 'clusterId', 'source']) {
    const body = { ...RUN }
    delete body[missing]
    const res = await callJson(api, 'POST', '/v1/runs', body)
    assert.ok([400, 422].includes(res.status), `missing ${missing} -> ${res.status}`)
  }
  const emptyRequestId = await callJson(api, 'POST', '/v1/runs', { ...RUN, runId: 'run-empty', requestId: '  ' })
  assert.ok([400, 422].includes(emptyRequestId.status))
  const badSource = await callJson(api, 'POST', '/v1/runs', {
    ...RUN,
    runId: 'run-badsource',
    source: { app: 'vm-app' },
  })
  assert.ok([400, 422].includes(badSource.status))
})

test('POST /v1/runs with a createRun hook delegates, deduplicates and maps errors', async (t) => {
  const calls = []
  const run = {
    id: 'run-1',
    revision: 0,
    phase: 'source',
    imageDigest: RUN.imageDigest,
    clusterId: RUN.clusterId,
    source: RUN.source,
    debit: RUN.debit,
    openingAmount: 1000,
  }
  let behavior = async input => {
    calls.push(input)
    return { run, duplicate: false }
  }
  const env = await startEnv(t, { createRun: input => behavior(input) })
  const { api, store } = env

  const first = await callJson(api, 'POST', '/v1/runs', RUN)
  assert.equal(first.status, 201)
  assert.equal(first.json.duplicate, false)
  assert.equal(first.json.revision, 0)
  assert.deepEqual(first.json.run, run)
  assert.deepEqual(calls[0], {
    requestId: RUN.requestId,
    runId: 'run-1',
    imageDigest: RUN.imageDigest,
    clusterId: RUN.clusterId,
    source: RUN.source,
    debit: 100,
    openingAmount: 1000,
  })

  const withOpening = await callJson(api, 'POST', '/v1/runs', { ...RUN, runId: 'run-2', openingAmount: 500 })
  assert.equal(withOpening.status, 201)
  assert.equal(calls[1].runId, 'run-2')
  assert.equal(calls[1].openingAmount, 500)

  behavior = async input => {
    calls.push(input)
    return { run, duplicate: true }
  }
  const duplicate = await callJson(api, 'POST', '/v1/runs', RUN)
  assert.equal(duplicate.status, 200)
  assert.equal(duplicate.json.duplicate, true)
  assert.deepEqual(duplicate.json.run, run)

  for (const [error, status, code] of [
    [new ValidationError('run exists with different inputs'), 422, 'invalid'],
    [new NotFoundError('missing'), 404, 'not-found'],
    [new RevisionConflictError('conflict'), 409, 'revision-conflict'],
    [new RequestConflictError('request conflict'), 409, 'request-conflict'],
    [new ImmutableError('immutable'), 409, 'immutable'],
  ]) {
    behavior = async () => {
      throw error
    }
    const res = await callJson(api, 'POST', '/v1/runs', RUN)
    assert.equal(res.status, status, error.message)
    assert.equal(res.json.code, code)
  }

  behavior = async () => {
    throw new Error(`provider failed with ${api.secret}`)
  }
  const failed = await callJson(api, 'POST', '/v1/runs', RUN)
  assert.equal(failed.status, 502)
  assert.equal(failed.json.code, 'create-failed')
  assert.ok(!failed.text.includes(api.secret))

  await assert.rejects(createApiServer({ store, createRun: 'nope' }), /createRun must be null or a function/)
})

// ---------------------------------------------------------------------------
// Mutations
// ---------------------------------------------------------------------------

test('mutations: every route returns 202, persists queued op/outbox/event and dispatches once', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)

  const steps = [
    {
      path: '/v1/runs/run-1/captures',
      requestId: 'req-cap',
      expectedRevision: 0,
      revision: 1,
      body: { requestId: 'req-cap', expectedRevision: 0, name: 'point-1' },
      type: 'capture',
      payload: { version: 1, requestId: 'req-cap', runId: 'run-1', expectedRevision: 0, type: 'capture', name: 'point-1' },
    },
    {
      path: '/v1/runs/run-1/forks',
      requestId: 'req-fork',
      expectedRevision: 1,
      revision: 2,
      body: { requestId: 'req-fork', expectedRevision: 1, checkpointId: 'run-1:1', count: 2 },
      type: 'fork',
      payload: { version: 1, requestId: 'req-fork', runId: 'run-1', expectedRevision: 1, type: 'fork', checkpointId: 'run-1:1', count: 2 },
    },
    {
      path: '/v1/runs/run-1/branches/br-1/decisions',
      requestId: 'req-dec',
      expectedRevision: 2,
      revision: 3,
      body: { requestId: 'req-dec', expectedRevision: 2, decision: 'commit' },
      type: 'decision',
      payload: { version: 1, requestId: 'req-dec', runId: 'run-1', expectedRevision: 2, type: 'decision', branchId: 'br-1', decision: 'commit' },
    },
    {
      path: '/v1/runs/run-1/reconcile',
      requestId: 'req-rec',
      expectedRevision: 3,
      revision: 4,
      body: { requestId: 'req-rec', expectedRevision: 3 },
      type: 'reconcile',
      payload: { version: 1, requestId: 'req-rec', runId: 'run-1', expectedRevision: 3, type: 'reconcile' },
    },
    {
      path: '/v1/runs/run-1/destroy',
      requestId: 'req-des',
      expectedRevision: 4,
      revision: 5,
      body: { requestId: 'req-des', expectedRevision: 4, confirm: 'run-1' },
      type: 'destroy',
      payload: { version: 1, requestId: 'req-des', runId: 'run-1', expectedRevision: 4, type: 'destroy', confirm: 'run-1' },
    },
  ]

  for (let index = 0; index < steps.length; index += 1) {
    const step = steps[index]
    const { status, json } = await callJson(api, 'POST', step.path, step.body)
    assert.equal(status, 202, step.path)
    assert.equal(json.accepted, true)
    assert.equal(json.operationId, step.requestId)
    assert.equal(json.revision, step.revision)
    assert.equal(json.operation.state, 'queued')
    assert.deepEqual(json.operation.payload, step.payload)

    await waitFor(() => dispatch.calls.length === index + 1, { label: `dispatch ${step.type}` })
    assert.equal(dispatch.calls.length, index + 1)
    assert.equal(dispatch.calls[index].requestId, step.requestId)
    assert.deepEqual(dispatch.calls[index], json.operation)

    // Persisted operation, outbox row and accepted event.
    const snapshot = store.snapshot('run-1')
    assert.equal(snapshot.run.revision, step.revision)
    const stored = store.getOperation(step.requestId)
    assert.equal(stored.state, 'queued')
    assert.equal(stored.revision, step.revision)
    const outboxRow = snapshot.outbox.find(row => row.operationId === step.requestId)
    assert.ok(outboxRow, 'outbox row exists')
    assert.equal(outboxRow.kind, step.type)
    assert.equal(outboxRow.state, 'pending')
    const accepted = snapshot.events.filter(event => event.type === 'command.accepted' && event.op === step.requestId)
    assert.equal(accepted.length, 1)
    assert.equal(accepted[0].data.type, step.type)
    assert.equal(accepted[0].data.requestId, step.requestId)
    assert.equal(accepted[0].data.revision, step.revision)

    // Finish the operation so the run is no longer busy.
    store.setOperationState(step.requestId, 'succeeded')
    dispatch.pending[index].resolve()
    await tick()
    assert.equal(dispatch.calls.length, index + 1)
  }
})

test('mutations: duplicates return the original operation without dispatching', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)

  const body = { requestId: 'req-dup', expectedRevision: 0, name: 'point-1' }
  const first = await callJson(api, 'POST', '/v1/runs/run-1/captures', body)
  assert.equal(first.status, 202)
  await waitFor(() => dispatch.calls.length === 1)
  const original = store.getOperation('req-dup')

  // Identical retry while the first operation is still queued: duplicate, not busy.
  const retryQueued = await callJson(api, 'POST', '/v1/runs/run-1/captures', body)
  assert.equal(retryQueued.status, 200)
  assert.equal(retryQueued.json.duplicate, true)
  assert.deepEqual(retryQueued.json.operation, original)
  assert.equal(retryQueued.json.revision, 1)
  assert.equal(dispatch.calls.length, 1)

  // Same requestId with a different payload conflicts.
  const differentName = await callJson(api, 'POST', '/v1/runs/run-1/captures', { ...body, name: 'point-2' })
  assert.equal(differentName.status, 409)
  assert.equal(differentName.json.code, 'request-conflict')
  const differentRevision = await callJson(api, 'POST', '/v1/runs/run-1/captures', { ...body, expectedRevision: 1 })
  assert.equal(differentRevision.status, 409)
  assert.equal(differentRevision.json.code, 'request-conflict')
  assert.equal(dispatch.calls.length, 1)
  assert.deepEqual(store.getOperation('req-dup').payload, original.payload)

  // Finish the operation; the run revision is now 1 so expectedRevision 0 is stale,
  // yet an identical retry still resolves to the original operation.
  store.setOperationState('req-dup', 'succeeded')
  dispatch.pending[0].resolve()
  await tick()

  const retryAfterCompletion = await callJson(api, 'POST', '/v1/runs/run-1/captures', body)
  assert.equal(retryAfterCompletion.status, 200)
  assert.equal(retryAfterCompletion.json.duplicate, true)
  assert.equal(retryAfterCompletion.json.operation.requestId, 'req-dup')
  assert.equal(retryAfterCompletion.json.operation.state, 'succeeded')
  assert.equal(retryAfterCompletion.json.revision, 1)
  assert.equal(dispatch.calls.length, 1)

  const snapshot = store.snapshot('run-1')
  assert.equal(snapshot.operations.length, 1)
  assert.equal(snapshot.outbox.length, 1)
  assert.equal(snapshot.events.filter(event => event.type === 'command.accepted').length, 1)
})

test('mutations: stale revision, busy run, unknown run and invalid inputs never dispatch', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)

  // Stale expected revision.
  const stale = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-stale',
    expectedRevision: 5,
    name: 'p1',
  })
  assert.equal(stale.status, 409)
  assert.equal(stale.json.code, 'revision-conflict')
  assert.equal(dispatch.calls.length, 0)
  assert.throws(() => store.getOperation('req-stale'), NotFoundError)

  // Unknown run.
  const unknown = await callJson(api, 'POST', '/v1/runs/missing/captures', {
    requestId: 'req-unknown',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(unknown.status, 404)
  assert.equal(unknown.json.code, 'not-found')
  assert.equal(dispatch.calls.length, 0)

  // Invalid domain values -> 422, malformed shapes -> 400, nothing persisted.
  // (Checked on an idle run; the store validates the command before the revision.)
  const cases422 = [
    ['/v1/runs/run-1/branches/br-1/decisions', { requestId: 'req-e1', expectedRevision: 1, decision: 'maybe' }],
    ['/v1/runs/run-1/branches/br-1/decisions', { requestId: 'req-e2', expectedRevision: 1, decision: 'COMMIT' }],
    ['/v1/runs/run-1/forks', { requestId: 'req-e3', expectedRevision: 1, checkpointId: 'run-1:1', count: 0 }],
    ['/v1/runs/run-1/forks', { requestId: 'req-e4', expectedRevision: 1, checkpointId: 'run-1:1', count: 4 }],
    ['/v1/runs/run-1/forks', { requestId: 'req-e5', expectedRevision: 1, checkpointId: 'run-1:1', count: 1.5 }],
    ['/v1/runs/run-1/forks', { requestId: 'req-e6', expectedRevision: 1, checkpointId: '', count: 1 }],
    ['/v1/runs/run-1/destroy', { requestId: 'req-e7', expectedRevision: 1, confirm: 'wrong-run' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-e8', expectedRevision: 1, name: '' }],
  ]
  for (const [path, body] of cases422) {
    const res = await callJson(api, 'POST', path, body)
    assert.equal(res.status, 422, `${path} ${JSON.stringify(body)}`)
    assert.equal(res.json.code, 'invalid')
  }
  const cases400 = [
    ['/v1/runs/run-1/captures', { expectedRevision: 1, name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: '', expectedRevision: 1, name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m1', name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m2', expectedRevision: -1, name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m3', expectedRevision: 1.5, name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m4', expectedRevision: '1', name: 'p1' }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m5', expectedRevision: 1 }],
    ['/v1/runs/run-1/captures', { requestId: 'req-m6', expectedRevision: 1, name: 42 }],
    ['/v1/runs/run-1/forks', { requestId: 'req-m7', expectedRevision: 1, checkpointId: 'run-1:1', count: '2' }],
    ['/v1/runs/run-1/branches/br-1/decisions', { requestId: 'req-m8', expectedRevision: 1 }],
    ['/v1/runs/run-1/destroy', { requestId: 'req-m9', expectedRevision: 1 }],
  ]
  for (const [path, body] of cases400) {
    const res = await callJson(api, 'POST', path, body)
    assert.equal(res.status, 400, `${path} ${JSON.stringify(body)}`)
    assert.equal(res.json.code, 'invalid-request')
  }

  // Malformed JSON is rejected before any store call.
  const malformed = await callJson(api, 'POST', '/v1/runs/run-1/captures', '{"requestId":')
  assert.equal(malformed.status, 400)
  assert.equal(malformed.json.code, 'invalid-json')

  assert.equal(dispatch.calls.length, 0)
  assert.equal(store.snapshot('run-1').operations.length, 0)
  assert.equal(store.snapshot('run-1').outbox.length, 0)

  // Start a long-running mutation.
  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-busy-a',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)
  await waitFor(() => dispatch.calls.length === 1)

  const busy = await callJson(api, 'POST', '/v1/runs/run-1/forks', {
    requestId: 'req-busy-b',
    expectedRevision: 1,
    checkpointId: 'run-1:1',
    count: 1,
  })
  assert.equal(busy.status, 409)
  assert.equal(busy.json.code, 'busy')
  assert.equal(busy.json.error, 'run is busy')
  assert.equal(dispatch.calls.length, 1)
  assert.throws(() => store.getOperation('req-busy-b'), NotFoundError)
  assert.equal(store.snapshot('run-1').operations.length, 1)
  assert.equal(store.snapshot('run-1').outbox.length, 1)

  // Once the first operation finishes the run accepts new work.
  store.setOperationState('req-busy-a', 'succeeded')
  dispatch.pending[0].resolve()
  await tick()
  const next = await callJson(api, 'POST', '/v1/runs/run-1/forks', {
    requestId: 'req-busy-b',
    expectedRevision: 1,
    checkpointId: 'run-1:1',
    count: 1,
  })
  assert.equal(next.status, 202)
  assert.equal(next.json.revision, 2)
  await waitFor(() => dispatch.calls.length === 2)
})

test('mutations: stale queued/running operations after a crash allow only reconcile', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)

  // Simulate a crash mid-capture: the durable store holds an operation left
  // running, but this server process never dispatched it.
  store.submitCommand({
    requestId: 'req-stale-op',
    runId: 'run-1',
    expectedRevision: 0,
    type: 'capture',
    name: 'p1',
  })
  store.setOperationState('req-stale-op', 'running')
  assert.equal(store.getOperation('req-stale-op').state, 'running')
  assert.equal(dispatch.calls.length, 0)

  // An identical retry of the stale request still resolves as a duplicate
  // before the busy guard.
  const duplicate = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-stale-op',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(duplicate.status, 200)
  assert.equal(duplicate.json.duplicate, true)
  assert.equal(duplicate.json.operation.requestId, 'req-stale-op')
  assert.equal(dispatch.calls.length, 0)

  // Every other mutation is rejected with the reconcile-first hint.
  const rejected = [
    ['/v1/runs/run-1/captures', { requestId: 'req-new-cap', expectedRevision: 1, name: 'p2' }],
    ['/v1/runs/run-1/forks', { requestId: 'req-new-fork', expectedRevision: 1, checkpointId: 'run-1:1', count: 1 }],
    ['/v1/runs/run-1/branches/br-1/decisions', { requestId: 'req-new-dec', expectedRevision: 1, decision: 'commit' }],
    ['/v1/runs/run-1/destroy', { requestId: 'req-new-destroy', expectedRevision: 1, confirm: 'run-1' }],
  ]
  for (const [path, body] of rejected) {
    const res = await callJson(api, 'POST', path, body)
    assert.equal(res.status, 409, path)
    assert.equal(res.json.code, 'busy', path)
    assert.equal(res.json.error, 'run is busy; reconcile first', path)
    assert.throws(() => store.getOperation(body.requestId), NotFoundError)
  }
  assert.equal(dispatch.calls.length, 0)
  assert.equal(store.snapshot('run-1').operations.length, 1)

  // Reconcile is allowed against the stale operation and dispatched.
  const reconcile = await callJson(api, 'POST', '/v1/runs/run-1/reconcile', {
    requestId: 'req-rec',
    expectedRevision: 1,
  })
  assert.equal(reconcile.status, 202)
  assert.equal(reconcile.json.accepted, true)
  assert.equal(reconcile.json.operationId, 'req-rec')
  assert.equal(reconcile.json.operation.payload.type, 'reconcile')
  assert.equal(reconcile.json.revision, 2)
  await waitFor(() => dispatch.calls.length === 1, { label: 'reconcile dispatch' })
  assert.equal(dispatch.calls[0].requestId, 'req-rec')

  // While the reconcile is genuinely active in this process, all mutations
  // including another reconcile are rejected with the plain busy error.
  for (const [path, body] of [
    ['/v1/runs/run-1/reconcile', { requestId: 'req-rec-2', expectedRevision: 2 }],
    ['/v1/runs/run-1/captures', { requestId: 'req-cap-active', expectedRevision: 2, name: 'p2' }],
  ]) {
    const res = await callJson(api, 'POST', path, body)
    assert.equal(res.status, 409, path)
    assert.equal(res.json.code, 'busy', path)
    assert.equal(res.json.error, 'run is busy', path)
  }
  assert.equal(dispatch.calls.length, 1)

  // Once the reconcile settles the stale operation and finishes, the run
  // accepts new work again.
  store.setOperationState('req-stale-op', 'failed', { error: 'recovered after crash' })
  store.setOperationState('req-rec', 'succeeded')
  dispatch.pending[0].resolve()
  await tick()

  const after = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-after-rec',
    expectedRevision: 2,
    name: 'p2',
  })
  assert.equal(after.status, 202)
  assert.equal(after.json.revision, 3)
  await waitFor(() => dispatch.calls.length === 2, { label: 'post-reconcile dispatch' })
  store.setOperationState('req-after-rec', 'succeeded')
  dispatch.pending[1].resolve()
  await tick()

  // A stale operation left queued (never dispatched by this process) is
  // handled the same way.
  store.submitCommand({
    requestId: 'req-stale-queued',
    runId: 'run-1',
    expectedRevision: 3,
    type: 'reconcile',
  })
  assert.equal(store.getOperation('req-stale-queued').state, 'queued')
  const queuedBlocked = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-blocked-queued',
    expectedRevision: 4,
    name: 'p3',
  })
  assert.equal(queuedBlocked.status, 409)
  assert.equal(queuedBlocked.json.code, 'busy')
  assert.equal(queuedBlocked.json.error, 'run is busy; reconcile first')

  const queuedReconcile = await callJson(api, 'POST', '/v1/runs/run-1/reconcile', {
    requestId: 'req-rec-3',
    expectedRevision: 4,
  })
  assert.equal(queuedReconcile.status, 202)
  await waitFor(() => dispatch.calls.length === 3, { label: 'queued reconcile dispatch' })
  store.setOperationState('req-stale-queued', 'failed', { error: 'recovered after crash' })
  store.setOperationState('req-rec-3', 'succeeded')
  dispatch.pending[2].resolve()
  await tick()
})

test('mutations: dispatcher rejection marks the operation failed; late errors keep succeeded', async (t) => {
  const env = await startEnv(t, {
    dispatch: async () => {
      throw new Error('boom')
    },
  })
  const { api, store } = env
  await createRun(api)
  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-fail',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)
  await waitFor(() => store.getOperation('req-fail').state === 'failed', { label: 'failed state' })
  const failed = store.getOperation('req-fail')
  assert.equal(failed.error, 'boom')

  // A failed operation does not block the run.
  const next = await callJson(api, 'POST', '/v1/runs/run-1/reconcile', {
    requestId: 'req-after-fail',
    expectedRevision: 1,
  })
  assert.equal(next.status, 202)

  // If the dispatcher already completed the operation, a later rejection is ignored.
  const late = await startEnv(t, {
    dispatch: async operation => {
      lateStore.setOperationState(operation.requestId, 'succeeded')
      throw new Error('late failure')
    },
  })
  const lateStore = late.store
  await createRun(late.api)
  const res = await callJson(late.api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-late',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(res.status, 202)
  await tick(50)
  const op = late.store.getOperation('req-late')
  assert.equal(op.state, 'succeeded')
  assert.equal(op.error, null)
})

// ---------------------------------------------------------------------------
// Operation status and snapshot
// ---------------------------------------------------------------------------

test('GET /v1/operations/{id} reflects state changes and 404s for unknown ids', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)

  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-op',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)

  const queued = await callJson(api, 'GET', '/v1/operations/req-op')
  assert.equal(queued.status, 200)
  assert.equal(queued.json.operation.requestId, 'req-op')
  assert.equal(queued.json.operation.state, 'queued')

  store.setOperationState('req-op', 'running')
  const running = await callJson(api, 'GET', '/v1/operations/req-op')
  assert.equal(running.status, 200)
  assert.equal(running.json.operation.state, 'running')

  store.setOperationState('req-op', 'succeeded')
  const succeeded = await callJson(api, 'GET', '/v1/operations/req-op')
  assert.equal(succeeded.status, 200)
  assert.equal(succeeded.json.operation.state, 'succeeded')
  assert.equal(succeeded.json.operation.error, null)

  const missing = await callJson(api, 'GET', '/v1/operations/does-not-exist')
  assert.equal(missing.status, 404)
  assert.equal(missing.json.code, 'not-found')

  const unauth = await callJson(api, 'GET', '/v1/operations/req-op', undefined, { omitSecret: true })
  assert.equal(unauth.status, 401)

  // An automatic dispatcher drives running -> succeeded on its own.
  const env2 = await startEnv(t, {
    dispatch: async operation => {
      env2.store.setOperationState(operation.requestId, 'running')
      env2.store.setOperationState(operation.requestId, 'succeeded')
    },
  })
  await createRun(env2.api)
  const second = await callJson(env2.api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-auto',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(second.status, 202)
  await waitFor(async () => {
    const res = await callJson(env2.api, 'GET', '/v1/operations/req-auto')
    return res.json?.operation?.state === 'succeeded'
  }, { label: 'auto dispatch succeeded' })
})

test('GET /v1/runs/{id} returns the full snapshot', async (t) => {
  const dispatch = controlledDispatch()
  const env = await startEnv(t, { dispatch: dispatch.dispatch })
  const { api, store } = env
  await createRun(api)
  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-snap',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)
  await waitFor(() => dispatch.calls.length === 1)
  store.setOperationState('req-snap', 'succeeded')
  dispatch.pending[0].resolve()

  const snap = await callJson(api, 'GET', '/v1/runs/run-1')
  assert.equal(snap.status, 200)
  assert.equal(snap.json.run.id, 'run-1')
  assert.equal(snap.json.run.revision, 1)
  assert.equal(snap.json.operations.length, 1)
  assert.equal(snap.json.operations[0].requestId, 'req-snap')
  assert.equal(snap.json.operations[0].state, 'succeeded')
  assert.ok(snap.json.events.some(event => event.type === 'run.created' && event.seq === 1))
  assert.ok(snap.json.events.some(event => event.type === 'command.accepted' && event.op === 'req-snap'))
  assert.equal(snap.json.outbox.length, 1)
  assert.equal(snap.json.outbox[0].operationId, 'req-snap')
  assert.deepEqual(snap.json.checkpoints, [])
  assert.deepEqual(snap.json.branches, [])
  assert.deepEqual(snap.json.resources, [])

  const missing = await callJson(api, 'GET', '/v1/runs/unknown-run')
  assert.equal(missing.status, 404)
  assert.equal(missing.json.code, 'not-found')
})

// ---------------------------------------------------------------------------
// SSE
// ---------------------------------------------------------------------------

test('SSE: events stream in order, reconnect resumes without duplicates', async (t) => {
  let storeRef
  const env = await startEnv(t, {
    dispatch: async operation => {
      storeRef.setOperationState(operation.requestId, 'running')
      storeRef.setOperationState(operation.requestId, 'succeeded')
    },
  })
  storeRef = env.store
  const { api, store } = env
  await createRun(api)

  // Raw format check on the first connection.
  const raw = await openSse(api, 'run-1', 0)
  assert.equal(raw.res.status, 200)
  assert.match(headerValue(raw.res.headers, 'content-type'), /^text\/event-stream/)
  assert.equal(headerValue(raw.res.headers, 'cache-control'), 'no-cache')
  assert.equal(headerValue(raw.res.headers, 'x-accel-buffering'), 'no')
  assertNoCors(raw.res)
  const { text: rawText, reader } = await readRawUntil(raw.res, text => text.includes('id: 1\nevent: run.created\ndata: '))
  const firstBlock = rawText.split('\n\n')[0]
  const expectedFirst = store.events('run-1', { after: 0 })[0]
  assert.equal(firstBlock, `id: 1\nevent: run.created\ndata: ${JSON.stringify(expectedFirst)}`)
  try {
    await reader.cancel()
  } catch {}
  raw.ac.abort()
  await tick()

  // Collect events over a live connection while creating mutations.
  const stream = await openSse(api, 'run-1', 0)
  assert.equal(stream.res.status, 200)
  const collector = collect(stream.res, stream.ac.signal)
  await waitFor(() => collector.events.some(event => event.event === 'run.created'), { label: 'run.created' })

  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-sse-1',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)
  await waitFor(() => collector.events.some(event => event.data?.type === 'command.accepted' && event.data?.op === 'req-sse-1'), {
    label: 'command.accepted event',
  })
  await waitFor(() => collector.events.some(event => event.event === 'operation.succeeded' && event.data?.op === 'req-sse-1'), {
    label: 'operation.succeeded event',
  })

  const storedEvents = store.events('run-1', { after: 0 })
  await waitFor(() => collector.events.length >= storedEvents.length, { label: 'all events delivered' })
  const received = collector.events.filter(event => event.event !== 'resync')
  assert.equal(received.length, storedEvents.length)
  for (let index = 0; index < storedEvents.length; index += 1) {
    const event = received[index]
    const stored = storedEvents[index]
    assert.equal(event.id, String(stored.seq))
    assert.equal(event.event, stored.type)
    assert.deepEqual(event.data, stored)
  }
  const ids = received.map(event => Number(event.id))
  for (let index = 1; index < ids.length; index += 1) {
    assert.equal(ids[index], ids[index - 1] + 1)
  }
  assert.equal(collector.failure(), null)

  const lastSeq = Number(received[received.length - 1].id)
  stream.ac.abort()
  await withTimeout(collector.done, 3000, 'collector abort')

  // Reconnect from the last sequence number.
  const resumed = await openSse(api, 'run-1', lastSeq)
  assert.equal(resumed.res.status, 200)
  const resumedCollector = collect(resumed.res, resumed.ac.signal, lastSeq)
  await tick(80)
  assert.equal(resumedCollector.events.length, 0, 'no duplicate events after reconnect')

  const next = await callJson(api, 'POST', '/v1/runs/run-1/reconcile', {
    requestId: 'req-sse-2',
    expectedRevision: 1,
  })
  assert.equal(next.status, 202)
  await waitFor(() => resumedCollector.events.some(event => event.event === 'command.accepted' && event.data?.op === 'req-sse-2'), {
    label: 'resumed command.accepted',
  })
  const resumedIds = resumedCollector.events.filter(event => event.event !== 'resync').map(event => Number(event.id))
  assert.equal(resumedIds[0], lastSeq + 1)
  for (let index = 1; index < resumedIds.length; index += 1) {
    assert.equal(resumedIds[index], resumedIds[index - 1] + 1)
  }
  assert.ok(resumedCollector.events.every(event => event.event !== 'resync'))

  resumed.ac.abort()
  await withTimeout(resumedCollector.done, 3000, 'resumed collector abort')
})

test('SSE: after beyond latest emits resync ahead; after invalid is 400; unknown run is 404', async (t) => {
  const env = await startEnv(t)
  const { api } = env
  await createRun(api)

  const ahead = await openSse(api, 'run-1', 9999)
  assert.equal(ahead.res.status, 200)
  const collector = collect(ahead.res, ahead.ac.signal)
  await waitFor(() => collector.events.length >= 1, { label: 'ahead resync' })
  assert.equal(collector.events[0].event, 'resync')
  assert.equal(collector.events[0].id, null)
  assert.deepEqual(collector.events[0].data, { reason: 'ahead', after: 9999 })
  await tick(120)
  assert.equal(collector.events.length, 1, 'ahead resync is emitted once')
  ahead.ac.abort()
  await withTimeout(collector.done, 3000, 'ahead abort')

  const badAfter = await callJson(api, 'GET', '/v1/runs/run-1/events?after=-1')
  assert.equal(badAfter.status, 400)
  assert.equal(badAfter.json.code, 'invalid-request')
  const nonNumeric = await callJson(api, 'GET', '/v1/runs/run-1/events?after=abc')
  assert.equal(nonNumeric.status, 400)
  const fractional = await callJson(api, 'GET', '/v1/runs/run-1/events?after=1.5')
  assert.equal(fractional.status, 400)

  const missing = await callJson(api, 'GET', '/v1/runs/unknown/events?after=0')
  assert.equal(missing.status, 404)
  assert.equal(missing.json.code, 'not-found')

  const unauth = await callJson(api, 'GET', '/v1/runs/run-1/events?after=0', undefined, { omitSecret: true })
  assert.equal(unauth.status, 401)
})

test('SSE: a deleted event row produces a gap resync before continuing', async (t) => {
  let storeRef
  const env = await startEnv(t, {
    dispatch: async operation => {
      storeRef.setOperationState(operation.requestId, 'running')
      storeRef.setOperationState(operation.requestId, 'succeeded')
    },
  })
  storeRef = env.store
  const { api, store, dbPath } = env
  await createRun(api)
  const accepted = await callJson(api, 'POST', '/v1/runs/run-1/captures', {
    requestId: 'req-gap',
    expectedRevision: 0,
    name: 'p1',
  })
  assert.equal(accepted.status, 202)
  await waitFor(() => store.getOperation('req-gap').state === 'succeeded', { label: 'op succeeded' })

  const before = store.events('run-1', { after: 0 })
  assert.deepEqual(before.map(event => event.seq), [1, 2, 3, 4])

  // Remove sequence 2 behind the store's back.
  const raw = new DatabaseSync(dbPath)
  try {
    raw.exec('PRAGMA busy_timeout = 5000')
    const result = raw.prepare('DELETE FROM events WHERE run_id = ? AND seq = ?').run('run-1', 2)
    assert.equal(Number(result.changes), 1)
  } finally {
    raw.close()
  }
  assert.deepEqual(store.events('run-1', { after: 0 }).map(event => event.seq), [1, 3, 4])

  const stream = await openSse(api, 'run-1', 1)
  assert.equal(stream.res.status, 200)
  const { text, reader } = await readRawUntil(stream.res, value => value.includes('id: 3\n'))
  const resyncIndex = text.indexOf('event: resync\ndata: {"reason":"gap","after":1}\n\n')
  const eventIndex = text.indexOf('id: 3\nevent: ')
  assert.ok(resyncIndex !== -1, `expected gap resync in ${JSON.stringify(text)}`)
  assert.ok(eventIndex !== -1, `expected seq 3 in ${JSON.stringify(text)}`)
  assert.ok(resyncIndex < eventIndex, 'resync must precede the next event')
  assert.ok(!text.includes('id: 2\n'))
  assert.ok(text.includes(JSON.stringify(store.events('run-1', { after: 1 })[0])))
  try {
    await reader.cancel()
  } catch {}
  stream.ac.abort()
})

test('readSse yields a synthetic resync on an id jump and ignores duplicates', async () => {
  const encoder = new TextEncoder()
  const payload = [
    'id: 1\nevent: first\ndata: {"n":1}\n\n',
    'id: 1\nevent: first\ndata: {"n":1}\n\n',
    'id: 3\nevent: third\ndata: {"n":3}\n\n',
    'event: resync\ndata: {"reason":"ahead","after":3}\n\n',
    'id: 4\nevent: fourth\ndata: {"n":4}\n\n',
  ].join('')
  const stream = new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode(payload.slice(0, 17)))
      controller.enqueue(encoder.encode(payload.slice(17)))
      controller.close()
    },
  })
  const response = new Response(stream, { headers: { 'content-type': 'text/event-stream' } })
  const received = []
  for await (const event of readSse(response)) received.push(event)

  assert.deepEqual(received, [
    { id: '1', event: 'first', data: { n: 1 } },
    { id: null, event: 'resync', data: { reason: 'gap', after: 1 } },
    { id: '3', event: 'third', data: { n: 3 } },
    { id: null, event: 'resync', data: { reason: 'ahead', after: 3 } },
    { id: '4', event: 'fourth', data: { n: 4 } },
  ])

  // An aborted signal stops iteration cleanly.
  const longStream = new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode('id: 1\nevent: one\ndata: {"n":1}\n\n'))
    },
  })
  const ac = new AbortController()
  const received2 = []
  const consume = (async () => {
    for await (const event of readSse(new Response(longStream), { signal: ac.signal })) {
      received2.push(event)
      ac.abort()
    }
  })()
  await withTimeout(consume, 2000, 'abort readSse')
  assert.equal(received2.length, 1)
})

test('close() ends open SSE connections and is idempotent', async (t) => {
  const env = await startEnv(t)
  const { api, store } = env
  await createRun(api)

  const stream = await openSse(api, 'run-1', 0)
  assert.equal(stream.res.status, 200)
  const collector = collect(stream.res, stream.ac.signal)
  await waitFor(() => collector.events.length >= 1, { label: 'initial event' })

  await withTimeout(api.close(), 3000, 'api.close')
  await withTimeout(collector.done, 3000, 'SSE stream end after close')
  assert.equal(collector.failure(), null)
  assert.ok(collector.events.some(event => event.event === 'run.created'))

  // Calling close again resolves and does not throw.
  await withTimeout(api.close(), 3000, 'second api.close')

  // The listener is gone.
  await assert.rejects(() => fetch(`${api.url}/health`))

  // Store is still usable by the owner after the API server closed.
  assert.equal(store.getRun('run-1').id, 'run-1')
})

test('GET /v1/runs/:id/report requires auth and returns snapshot-derived data', async (t) => {
  const { api } = await startEnv(t)
  await createRun(api)

  const anonymous = await callJson(api, 'GET', '/v1/runs/run-1/report', undefined, { omitSecret: true })
  assert.equal(anonymous.status, 401)

  const missing = await callJson(api, 'GET', '/v1/runs/unknown/report')
  assert.equal(missing.status, 404)
  assert.equal(missing.json.code, 'not-found')

  const { status, json, text } = await callJson(api, 'GET', '/v1/runs/run-1/report')
  assert.equal(status, 200)
  assert.equal(json.version, 1)
  assert.equal(json.redacted, true)
  assert.equal(json.evidenceSource, 'unknown')
  assert.equal(typeof json.generatedAt, 'string')
  assert.ok(json.generatedAt.length > 0)
  assert.equal(json.revision, 0)
  assert.equal(json.run.id, 'run-1')
  assert.equal(json.run.phase, 'source')
  assert.deepEqual(json.vmLineage, { source: null, checkpoints: [], branches: [] })
  assert.deepEqual(json.receipts, [])
  assert.deepEqual(json.proofs, { checkpoints: [], branches: [] })
  assert.deepEqual(json.outcomes, {
    source: { observer: null, expected: 1000, match: null },
    branches: [],
  })
  assert.deepEqual(json.attempts, { operations: [], checkpoints: [], branches: [] })
  assert.deepEqual(json.failures, [])
  assert.ok(Array.isArray(json.unknowns))
  for (const entry of [
    'vmLineage.source',
    'outcomes.source.observer',
    'timings.pause',
    'timings.branch',
    'timings.cold-query',
    'timings.restored-query',
    'inventory.baseline',
    'inventory.after',
    'inventory.diff',
  ]) {
    assert.ok(json.unknowns.includes(entry), `unknowns should include ${entry}`)
  }
  assert.deepEqual(json.timings, { unit: 'ms', samples: [], summary: {} })
  assert.deepEqual(json.inventory, {
    baseline: null,
    after: null,
    diff: null,
    status: 'missing-both',
  })
  assert.ok(Array.isArray(json.events))
  assert.ok(Array.isArray(json.resources))
  assert.ok(json.events.some(event => event.type === 'run.created'))
  assert.ok(!text.includes(api.secret))
})

test('report passes through the configured evidenceSource', async (t) => {
  const { api } = await startEnv(t, { evidenceSource: 'simulated' })
  await createRun(api)
  const { status, json } = await callJson(api, 'GET', '/v1/runs/run-1/report')
  assert.equal(status, 200)
  assert.equal(json.evidenceSource, 'simulated')
})

test('report redacts sensitive keys and every occurrence of the session secret', async (t) => {
  const { api, store } = await startEnv(t)
  await createRun(api)

  store.appendEvent('run-1', 'test.planted', {
    ticket: 'tkt-123',
    secret: 's',
    apiKey: 'k',
    token: 'tok-value',
    password: 'pw',
    credential: 'cred',
    authorization: 'Bearer abc',
    note: `leaked ${api.secret} value`,
    nested: { safe: 'keep-me', inner: { ticket: 'tkt-nested' } },
  })
  store.addResource({
    logicalName: 'planted',
    kind: 'test',
    providerId: 'prov-1',
    ownerEvidence: { ticket: 'tkt-res', secret: 's', apiKey: 'k2' },
  })

  const { status, json, text } = await callJson(api, 'GET', '/v1/runs/run-1/report')
  assert.equal(status, 200)
  assert.ok(!text.includes(api.secret), 'session secret must never appear in the report body')
  assert.ok(!text.includes('tkt-123'))
  assert.ok(!text.includes('tkt-nested'))
  assert.ok(!text.includes('tkt-res'))
  assert.ok(!text.includes('k2'))
  assert.ok(!text.includes('tok-value'))
  assert.ok(!text.includes('Bearer abc'))

  const planted = json.events.find(event => event.type === 'test.planted')
  assert.ok(planted)
  assert.equal(planted.data.ticket, '[redacted]')
  assert.equal(planted.data.secret, '[redacted]')
  assert.equal(planted.data.apiKey, '[redacted]')
  assert.equal(planted.data.token, '[redacted]')
  assert.equal(planted.data.password, '[redacted]')
  assert.equal(planted.data.credential, '[redacted]')
  assert.equal(planted.data.authorization, '[redacted]')
  assert.equal(planted.data.note, 'leaked [redacted] value')
  assert.equal(planted.data.nested.safe, 'keep-me')
  assert.equal(planted.data.nested.inner.ticket, '[redacted]')

  const plantedResource = json.resources.find(resource => resource.providerId === 'prov-1')
  assert.ok(plantedResource)
  assert.deepEqual(plantedResource.ownerEvidence, {
    ticket: '[redacted]',
    secret: '[redacted]',
    apiKey: '[redacted]',
  })
})

// ---------------------------------------------------------------------------
// Console shell and static assets
// ---------------------------------------------------------------------------

test('console: GET / serves HTML with the escaped secret meta; assets and guards hold', async (t) => {
  const env = await startEnv(t)
  const { api } = env
  const secret = api.secret

  // Direct navigation (no Origin header, no secret header) serves the shell.
  const index = await rawRequest(api, { path: '/' })
  assert.equal(index.status, 200)
  assert.equal(headerValue(index.headers, 'content-type'), 'text/html; charset=utf-8')
  assert.equal(headerValue(index.headers, 'cache-control'), 'no-store')
  assert.ok(index.text.includes(`<meta name="fission-secret" content="${secret}">`))
  assert.equal(index.text.split('name="fission-secret"').length - 1, 1)
  // The secret appears exactly once: in the meta tag, never in a URL.
  assert.equal(index.text.split(secret).length - 1, 1)
  assert.ok(!index.text.includes('?secret='))
  assertNoCors(index)

  // Foreign Host is rejected for the shell.
  const foreignHost = await rawRequest(api, {
    path: '/',
    headers: { host: 'evil.example:1234' },
  })
  assert.equal(foreignHost.status, 403)
  assert.equal(JSON.parse(foreignHost.text).code, 'forbidden-host')
  assertNoCors(foreignHost)

  // Foreign Origin is rejected for the shell.
  const foreignOrigin = await rawRequest(api, {
    path: '/',
    headers: { origin: 'http://evil.example' },
  })
  assert.equal(foreignOrigin.status, 403)
  assert.equal(JSON.parse(foreignOrigin.text).code, 'forbidden-origin')
  assertNoCors(foreignOrigin)

  const nullOrigin = await rawRequest(api, { path: '/', headers: { origin: 'null' } })
  assert.equal(nullOrigin.status, 403)
  assertNoCors(nullOrigin)

  // Same-origin Origin headers are accepted.
  for (const origin of [`http://127.0.0.1:${api.port}`, `http://localhost:${api.port}`]) {
    const res = await rawRequest(api, { path: '/', headers: { origin } })
    assert.equal(res.status, 200, `origin ${origin}`)
    assert.ok(res.text.includes(`content="${secret}"`))
    assertNoCors(res)
  }

  // Static assets: exact names, right content types, no-store, no CORS.
  const appJs = await rawRequest(api, { path: '/app.js' })
  assert.equal(appJs.status, 200)
  assert.equal(headerValue(appJs.headers, 'content-type'), 'text/javascript; charset=utf-8')
  assert.equal(headerValue(appJs.headers, 'cache-control'), 'no-store')
  assert.ok(appJs.text.includes('forkEligibility'))
  assert.ok(!appJs.text.includes(secret))
  assertNoCors(appJs)

  const styleCss = await rawRequest(api, { path: '/style.css' })
  assert.equal(styleCss.status, 200)
  assert.equal(headerValue(styleCss.headers, 'content-type'), 'text/css; charset=utf-8')
  assert.equal(headerValue(styleCss.headers, 'cache-control'), 'no-store')
  assert.ok(styleCss.text.includes('#fcfaf5'))
  assert.ok(!styleCss.text.includes(secret))
  assertNoCors(styleCss)

  const foreignOriginAsset = await rawRequest(api, {
    path: '/app.js',
    headers: { origin: 'http://evil.example' },
  })
  assert.equal(foreignOriginAsset.status, 403)
  assertNoCors(foreignOriginAsset)

  // Path traversal and arbitrary files never return 200.
  for (const path of [
    '/../package.json',
    '/%2e%2e/package.json',
    '/..%2fpackage.json',
    '/app.js/../package.json',
    '/app.js/../../package.json',
    '/package.json',
    '/server/api/server.mjs',
    '/console/app.js',
    '/index.html',
    '/app.js/',
    '/style.css/',
  ]) {
    const res = await rawRequest(api, { path })
    assert.ok([403, 404].includes(res.status), `${path} returned ${res.status}`)
    assert.ok(!res.text.includes('"fission-virtax"'), `${path} leaked package.json`)
    assertNoCors(res)
  }

  // Non-GET methods are rejected on console routes.
  const postIndex = await rawRequest(api, { method: 'POST', path: '/' })
  assert.equal(postIndex.status, 405)
  const postAsset = await rawRequest(api, { method: 'POST', path: '/app.js' })
  assert.equal(postAsset.status, 405)
  const optionsIndex = await rawRequest(api, { method: 'OPTIONS', path: '/' })
  assert.equal(optionsIndex.status, 405)
  assertNoCors(optionsIndex)

  // Health stays unauthenticated; /v1 keeps its auth and Host rules.
  const health = await fetch(`${api.url}/health`)
  assert.equal(health.status, 200)
  assertNoCors(health)
  const unauth = await callJson(api, 'GET', '/v1/runs/run-x', undefined, { omitSecret: true })
  assert.equal(unauth.status, 401)
  const badHostV1 = await rawRequest(api, {
    path: '/v1/runs/run-x',
    headers: { host: 'evil.example:1234' },
  })
  assert.equal(badHostV1.status, 403)

  // A caller-supplied secret with HTML metacharacters is escaped in the meta tag.
  const custom = await startEnv(t, { secret: `a<b>&"c'd` })
  const escaped = await rawRequest(custom.api, { path: '/' })
  assert.equal(escaped.status, 200)
  assert.ok(escaped.text.includes(`<meta name="fission-secret" content="a&lt;b&gt;&amp;&quot;c&#39;d">`))
  assert.ok(!escaped.text.includes(`content="a<b>`))
})

test('F90 opt-in framed transport validation and persistence through the API', async (t) => {
  const env = await startEnv(t)
  const { api, store } = env
  const framed = {
    requestId: 'req-framed',
    runId: 'run-framed',
    imageDigest: 'sha256:abc123',
    clusterId: 'cluster-1',
    workload: 'contention',
    transport: 'framed',
    source: { db: 'vm-db', 'app-a': 'vm-a', 'app-b': 'vm-b' },
    sessions: [
      { id: 'app-a', appId: 'app-a', dbId: 'db' },
      { id: 'app-b', appId: 'app-b', dbId: 'db' },
    ],
    debit: 100,
  }
  const created = await callJson(api, 'POST', '/v1/runs', framed)
  assert.equal(created.status, 201)
  assert.equal(created.json.run.transport, 'framed')
  assert.equal(created.json.run.proofVersion, 2)
  assert.equal(store.getRun('run-framed').transport, 'framed')
  const duplicate = await callJson(api, 'POST', '/v1/runs', framed)
  assert.equal(duplicate.status, 200)
  assert.equal(duplicate.json.duplicate, true)
  const pairFramed = await callJson(api, 'POST', '/v1/runs', {
    requestId: 'req-pair-framed', runId: 'run-pair-framed',
    imageDigest: 'sha256:abc123', clusterId: 'cluster-1',
    transport: 'framed', source: { app: 'vm-app', db: 'vm-db' }, debit: 100,
  })
  assert.equal(pairFramed.status, 422)
  assert.match(pairFramed.json.error, /pair workload does not support framed/)
  const badTransport = await callJson(api, 'POST', '/v1/runs', {
    ...framed, requestId: 'req-bad', runId: 'run-bad-transport', transport: 'bogus',
  })
  assert.equal(badTransport.status, 422)
})
