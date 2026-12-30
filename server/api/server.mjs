import http from 'node:http'
import { randomBytes, timingSafeEqual } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import {
  StoreError,
  ValidationError,
  RevisionConflictError,
  RequestConflictError,
  NotFoundError,
  ImmutableError,
} from '../store/store.mjs'
import { validateWorkload } from '../domain/workload.mjs'
import { isContentionEnding } from '../domain/contention.mjs'
import { redactReport, buildRunReport, EVIDENCE_SOURCES } from '../evidence/report.mjs'

const MAX_BODY_BYTES = 65536
const STORE_METHODS = [
  'createRun',
  'getRun',
  'snapshot',
  'submitCommand',
  'getOperation',
  'setOperationState',
  'events',
]
const ALLOWED_HOSTS = ['127.0.0.1', 'localhost']
const CONSOLE_DIR = fileURLToPath(new URL('../console/', import.meta.url))
const CONSOLE_SECRET_PLACEHOLDER = '__FISSION_SECRET__'
// Exact-match whitelist: only these two static assets are ever served from disk.
const CONSOLE_ASSETS = new Map([
  ['/app.js', { file: 'app.js', contentType: 'text/javascript; charset=utf-8' }],
  ['/style.css', { file: 'style.css', contentType: 'text/css; charset=utf-8' }],
])

function escapeHtml(value) {
  return String(value)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;')
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.trim().length > 0
}

function isNonNegativeInteger(value) {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function sendJson(res, status, body) {
  if (res.writableEnded) return
  const text = JSON.stringify(body)
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(text),
    'Cache-Control': 'no-store',
  })
  res.end(text)
}

function sendStoreError(res, error) {
  if (error instanceof ValidationError) {
    return sendJson(res, 422, { error: error.message, code: 'invalid' })
  }
  if (error instanceof RevisionConflictError) {
    return sendJson(res, 409, { error: error.message, code: 'revision-conflict' })
  }
  if (error instanceof RequestConflictError) {
    return sendJson(res, 409, { error: error.message, code: 'request-conflict' })
  }
  if (error instanceof NotFoundError) {
    return sendJson(res, 404, { error: error.message, code: 'not-found' })
  }
  if (error instanceof ImmutableError) {
    return sendJson(res, 409, { error: error.message, code: 'immutable' })
  }
  if (error instanceof StoreError) {
    return sendJson(res, 409, { error: error.message, code: error.code ?? 'store-error' })
  }
  return sendJson(res, 500, { error: 'internal error', code: 'internal' })
}

function readRawBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let total = 0
    let tooLarge = false
    req.on('data', chunk => {
      total += chunk.length
      if (total > MAX_BODY_BYTES) {
        tooLarge = true
        chunks.length = 0
        return
      }
      chunks.push(chunk)
    })
    req.on('end', () => resolve({
      text: tooLarge ? '' : Buffer.concat(chunks).toString('utf8'),
      tooLarge,
    }))
    req.on('error', reject)
    req.on('aborted', () => reject(new Error('request aborted')))
  })
}

// Reads and validates a JSON object body. Returns the parsed object, or null
// after an error response has already been sent.
async function readJsonObject(req, res) {
  let raw
  try {
    raw = await readRawBody(req)
  } catch {
    if (!res.writableEnded) sendJson(res, 400, { error: 'could not read request body', code: 'invalid-request' })
    return null
  }
  const contentType = req.headers['content-type']
  if (typeof contentType !== 'string' || !contentType.trim().toLowerCase().startsWith('application/json')) {
    sendJson(res, 415, { error: 'content-type must be application/json', code: 'unsupported-media-type' })
    return null
  }
  if (raw.tooLarge) {
    sendJson(res, 413, { error: `request body exceeds ${MAX_BODY_BYTES} bytes`, code: 'payload-too-large' })
    return null
  }
  let parsed
  try {
    parsed = JSON.parse(raw.text)
  } catch {
    sendJson(res, 400, { error: 'request body must be valid JSON', code: 'invalid-json' })
    return null
  }
  if (!isPlainObject(parsed)) {
    sendJson(res, 400, { error: 'request body must be a JSON object', code: 'invalid-json' })
    return null
  }
  return parsed
}

// ---------------------------------------------------------------------------
// SSE reader helper
// ---------------------------------------------------------------------------

function parseSseBlock(block) {
  let id = null
  let event = 'message'
  const dataLines = []
  let sawField = false
  for (const line of block.split('\n')) {
    if (line.length === 0 || line.startsWith(':')) continue
    const colon = line.indexOf(':')
    const field = colon === -1 ? line : line.slice(0, colon)
    let value = colon === -1 ? '' : line.slice(colon + 1)
    if (value.startsWith(' ')) value = value.slice(1)
    if (field === 'id') {
      id = value
      sawField = true
    } else if (field === 'event') {
      event = value
      sawField = true
    } else if (field === 'data') {
      dataLines.push(value)
      sawField = true
    }
  }
  if (!sawField) return null
  let data = null
  if (dataLines.length > 0) {
    const text = dataLines.join('\n')
    try {
      data = JSON.parse(text)
    } catch {
      data = text
    }
  }
  return { id, event, data }
}

// Parses a fetch Response body as Server-Sent Events. Yields { id, event, data }
// objects and synthesizes { id: null, event: 'resync', data: { reason: 'gap',
// after: lastId } } whenever a received numeric id jumps past lastId + 1.
// Duplicate ids (<= lastId) are ignored. Pass `after` with the sequence number
// the stream resumed from so a reconnect is not mistaken for a gap.
export async function* readSse(response, { signal, after = 0 } = {}) {
  const body = response?.body
  if (!body) return
  const reader = body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  let lastId = Number.isSafeInteger(after) && after >= 0 ? after : 0
  let aborted = false
  const onAbort = () => {
    aborted = true
    try {
      reader.cancel().catch(() => {})
    } catch {}
  }
  if (signal) {
    if (signal.aborted) onAbort()
    else signal.addEventListener('abort', onAbort, { once: true })
  }
  try {
    while (true) {
      if (aborted) return
      let result
      try {
        result = await reader.read()
      } catch (error) {
        if (aborted) return
        throw error
      }
      if (result.done) break
      buffer += decoder.decode(result.value, { stream: true })
      buffer = buffer.replace(/\r\n/g, '\n')
      let sep
      while ((sep = buffer.indexOf('\n\n')) !== -1) {
        const block = buffer.slice(0, sep)
        buffer = buffer.slice(sep + 2)
        const parsed = parseSseBlock(block)
        if (!parsed) continue
        if (parsed.id !== null && parsed.id !== '') {
          const numeric = Number(parsed.id)
          if (Number.isSafeInteger(numeric) && numeric >= 0) {
            if (numeric <= lastId) continue
            if (numeric > lastId + 1) {
              yield { id: null, event: 'resync', data: { reason: 'gap', after: lastId } }
            }
            lastId = numeric
          }
        }
        yield { id: parsed.id, event: parsed.event, data: parsed.data }
      }
    }
  } finally {
    if (signal) signal.removeEventListener('abort', onAbort)
    try {
      await reader.cancel()
    } catch {}
    try {
      reader.releaseLock?.()
    } catch {}
  }
}

// ---------------------------------------------------------------------------
// API server
// ---------------------------------------------------------------------------

export async function createApiServer({
  store,
  dispatch = null,
  createRun = null,
  secret = null,
  host = '127.0.0.1',
  port = 0,
  pollMs = 50,
  evidenceSource = 'unknown',
  now = () => new Date().toISOString(),
} = {}) {
  if (!isPlainObject(store) && typeof store !== 'object') {
    throw new TypeError('store must be an object')
  }
  if (store === null) throw new TypeError('store must be an object')
  for (const method of STORE_METHODS) {
    if (typeof store[method] !== 'function') {
      throw new TypeError(`store.${method} must be a function`)
    }
  }
  if (dispatch !== null && typeof dispatch !== 'function') {
    throw new TypeError('dispatch must be null or a function')
  }
  if (createRun !== null && typeof createRun !== 'function') {
    throw new TypeError('createRun must be null or a function')
  }
  if (secret === null) {
    secret = randomBytes(32).toString('hex')
  } else if (typeof secret !== 'string' || secret.length === 0) {
    throw new TypeError('secret must be null or a non-empty string')
  }
  if (typeof host !== 'string' || !ALLOWED_HOSTS.includes(host)) {
    throw new TypeError('host must be "127.0.0.1" or "localhost"')
  }
  if (typeof port !== 'number' || !Number.isInteger(port) || port < 0 || port > 65535) {
    throw new TypeError('port must be an integer between 0 and 65535')
  }
  if (typeof pollMs !== 'number' || !Number.isFinite(pollMs) || pollMs <= 0) {
    throw new TypeError('pollMs must be a positive number')
  }
  if (typeof evidenceSource !== 'string' || !EVIDENCE_SOURCES.includes(evidenceSource)) {
    throw new TypeError(`evidenceSource must be one of ${EVIDENCE_SOURCES.join(', ')}`)
  }
  if (typeof now !== 'function') {
    throw new TypeError('now must be a function')
  }

  const secretBuffer = Buffer.from(secret, 'utf8')
  const openSse = new Set()
  // Request ids whose dispatch is owned by this server process. Operations
  // found queued/running in the store but absent here are stale leftovers
  // from a crashed process and may only be recovered via reconcile.
  const activeRequests = new Set()
  let closing = false
  let actualPort = port
  let closePromise = null

  function authorized(req) {
    const provided = req.headers['x-fission-secret']
    if (typeof provided !== 'string') return false
    const providedBuffer = Buffer.from(provided, 'utf8')
    if (providedBuffer.length !== secretBuffer.length) return false
    return timingSafeEqual(providedBuffer, secretBuffer)
  }

  function scheduleDispatch(operation) {
    if (dispatch === null) return
    activeRequests.add(operation.requestId)
    Promise.resolve()
      .then(() => dispatch(operation))
      .catch(error => {
        const message = error instanceof Error ? error.message : String(error)
        try {
          const current = store.getOperation(operation.requestId)
          if (current.state === 'queued' || current.state === 'running') {
            store.setOperationState(operation.requestId, 'failed', { error: message })
          }
        } catch {}
      })
      .finally(() => {
        activeRequests.delete(operation.requestId)
      })
  }

  async function handleCreateRun(req, res) {
    const body = await readJsonObject(req, res)
    if (body === null) return
    if (!nonEmptyString(body.requestId)) {
      return sendJson(res, 400, { error: 'requestId must be a non-empty string', code: 'invalid-request' })
    }
    if (!nonEmptyString(body.runId)) {
      return sendJson(res, 400, { error: 'runId must be a non-empty string', code: 'invalid-request' })
    }
    if (!nonEmptyString(body.imageDigest)) {
      return sendJson(res, 400, { error: 'imageDigest must be a non-empty string', code: 'invalid-request' })
    }
    if (!nonEmptyString(body.clusterId)) {
      return sendJson(res, 400, { error: 'clusterId must be a non-empty string', code: 'invalid-request' })
    }
    let spec
    try {
      spec = validateWorkload(body)
    } catch (error) {
      return sendStoreError(res, new ValidationError(error.message))
    }
    const contention = spec.kind === 'contention'
    if (contention && (body.debit !== 100 || (body.openingAmount !== undefined && body.openingAmount !== 1000))) {
      return sendJson(res, 400, { error: 'contention requires debit 100 and opening amount 1000', code: 'invalid-request' })
    }
    const details = contention ? { workload: spec.kind, transport: spec.transport, sessions: spec.sessions } : {}
    const runId = body.runId
    const imageDigest = body.imageDigest
    const clusterId = body.clusterId
    const source = spec.source
    const debit = body.debit

    if (createRun !== null) {
      const hookInput = {
        ...details,
        requestId: body.requestId,
        runId,
        imageDigest,
        clusterId,
        source,
        debit,
        openingAmount: body.openingAmount === undefined ? 1000 : body.openingAmount,
      }
      try {
        const result = await createRun(hookInput)
        if (result === null || typeof result !== 'object' || !isPlainObject(result.run)) {
          throw new Error('createRun returned no run')
        }
        if (result.duplicate === true) {
          return sendJson(res, 200, { run: result.run, duplicate: true })
        }
        return sendJson(res, 201, { run: result.run, revision: result.run.revision, duplicate: false })
      } catch (error) {
        if (
          error instanceof ValidationError ||
          error instanceof NotFoundError ||
          error instanceof RevisionConflictError ||
          error instanceof RequestConflictError ||
          error instanceof ImmutableError
        ) {
          return sendStoreError(res, error)
        }
        const raw = error instanceof Error ? error.message : String(error)
        const safe = raw.split(secret).join('[redacted]')
        return sendJson(res, 502, { error: safe.length > 0 ? safe : 'create failed', code: 'create-failed' })
      }
    }

    const input = { ...details, id: runId, imageDigest, clusterId, source, debit }
    if (body.openingAmount !== undefined) input.openingAmount = body.openingAmount

    const sameInputs = run =>
      run.id === runId &&
      run.imageDigest === imageDigest &&
      run.clusterId === clusterId &&
      (run.workload ?? 'pair') === spec.kind &&
      (run.transport ?? 'relay') === spec.transport &&
      Object.keys(source).every(id => run.source[id] === source[id]) &&
      run.debit === debit

    try {
      let existing = null
      try {
        existing = store.getRun(runId)
      } catch (error) {
        if (!(error instanceof NotFoundError)) throw error
      }
      if (existing !== null) {
        if (sameInputs(existing)) {
          return sendJson(res, 200, { run: existing, duplicate: true })
        }
        return sendJson(res, 409, { error: `run ${runId} already exists with different inputs`, code: 'conflict' })
      }
      let run
      try {
        run = store.createRun(input)
      } catch (error) {
        if (error instanceof ValidationError && /already exists/.test(error.message)) {
          const raced = store.getRun(runId)
          if (sameInputs(raced)) return sendJson(res, 200, { run: raced, duplicate: true })
          return sendJson(res, 409, { error: `run ${runId} already exists with different inputs`, code: 'conflict' })
        }
        throw error
      }
      return sendJson(res, 201, { run, revision: run.revision })
    } catch (error) {
      return sendStoreError(res, error)
    }
  }

  async function handleMutation(req, res, { runId, buildCommand, validateExtra }) {
    const body = await readJsonObject(req, res)
    if (body === null) return
    if (!nonEmptyString(body.requestId)) {
      return sendJson(res, 400, { error: 'requestId must be a non-empty string', code: 'invalid-request' })
    }
    if (!isNonNegativeInteger(body.expectedRevision)) {
      return sendJson(res, 400, { error: 'expectedRevision must be an integer >= 0', code: 'invalid-request' })
    }
    if (validateExtra) {
      const message = validateExtra(body)
      if (message) return sendJson(res, 400, { error: message, code: 'invalid-request' })
    }
    const command = {
      requestId: body.requestId,
      runId,
      expectedRevision: body.expectedRevision,
      ...buildCommand(body),
    }
    try {
      // 1. Duplicate requests resolve to the original operation before the
      //    busy guard or revision check, and are never dispatched again.
      let existing = null
      try {
        existing = store.getOperation(command.requestId)
      } catch (error) {
        if (!(error instanceof NotFoundError)) throw error
      }
      if (existing !== null) {
        const result = store.submitCommand(command)
        return sendJson(res, 200, {
          operation: result.operation,
          revision: result.run.revision,
          duplicate: true,
        })
      }
      // 2. Busy guard: only one active mutation per run. Operations that this
      //    process is not dispatching are stale (for example after a crash);
      //    they block new work until a reconcile settles them.
      const snapshot = store.snapshot(runId)
      const blocking = snapshot.operations.filter(operation =>
        operation.requestId !== command.requestId &&
        (operation.state === 'queued' || operation.state === 'running'))
      if (blocking.length > 0) {
        const activeInProcess = blocking.some(operation => activeRequests.has(operation.requestId))
        if (activeInProcess) {
          return sendJson(res, 409, { error: 'run is busy', code: 'busy' })
        }
        if (command.type !== 'reconcile') {
          return sendJson(res, 409, { error: 'run is busy; reconcile first', code: 'busy' })
        }
      }
      const contention = snapshot.run.workload === 'contention'
      if (command.type === 'decision') {
        if (contention !== isContentionEnding(command.decision)) {
          return sendJson(res, 400, { error: 'decision incompatible with workload', code: 'invalid-request' })
        }
        if (contention) {
          const target = snapshot.branches.find(b => b.branchId === command.branchId)
          const siblings = snapshot.branches.filter(b => b.checkpointId === target?.checkpointId)
          if (!target || target.state !== 'verified' || target.decisionIntent ||
              siblings.length !== 3 || siblings.some(b => !['verified', 'decided'].includes(b.state)) ||
              snapshot.operations.some(op => ['blocked', 'unknown'].includes(op.state))) {
            return sendJson(res, 409, { error: 'three verified children and an undecided target required', code: 'conflict' })
          }
        }
      }
      if (contention && command.type === 'fork' && (command.count !== 3 ||
          snapshot.branches.some(b => b.checkpointId === command.checkpointId))) {
        return sendJson(res, 400, { error: 'contention requires one fork of three children per checkpoint', code: 'invalid-request' })
      }
      // 3. Claim the revision and persist the command intent atomically.
      const result = store.submitCommand(command)
      if (result.duplicate) {
        return sendJson(res, 200, {
          operation: result.operation,
          revision: result.run.revision,
          duplicate: true,
        })
      }
      sendJson(res, 202, {
        operationId: result.operation.requestId,
        operation: result.operation,
        revision: result.run.revision,
        accepted: true,
      })
      // 4. Dispatch after the response has been written.
      scheduleDispatch(result.operation)
    } catch (error) {
      sendStoreError(res, error)
    }
  }

  function handleOperation(res, requestId) {
    try {
      const operation = store.getOperation(requestId)
      return sendJson(res, 200, { operation })
    } catch (error) {
      return sendStoreError(res, error)
    }
  }

  function handleSnapshot(res, runId) {
    try {
      const snapshot = store.snapshot(runId)
      return sendJson(res, 200, snapshot.run.workload === 'contention'
        ? redactReport({ ...snapshot, evidenceSource }, secret) : snapshot)
    } catch (error) {
      return sendStoreError(res, error)
    }
  }

  // Serves the same-origin console shell and its two static assets. The session
  // secret is embedded only in the HTML meta tag, never in a URL or header echo.
  async function handleConsole(req, res, pathname) {
    if (req.method !== 'GET') {
      return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
    }
    let file
    let contentType
    if (pathname === '/') {
      file = 'index.html'
      contentType = 'text/html; charset=utf-8'
    } else {
      const asset = CONSOLE_ASSETS.get(pathname)
      if (!asset) return sendJson(res, 404, { error: 'not found', code: 'not-found' })
      file = asset.file
      contentType = asset.contentType
    }
    let body
    try {
      body = await readFile(path.join(CONSOLE_DIR, file), 'utf8')
    } catch {
      return sendJson(res, 500, { error: 'console asset unavailable', code: 'internal' })
    }
    if (pathname === '/') {
      body = body.split(CONSOLE_SECRET_PLACEHOLDER).join(escapeHtml(secret))
    }
    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Length': Buffer.byteLength(body),
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
    })
    res.end(body)
  }

  function handleReport(res, runId) {
    try {
      const report = buildRunReport({ store, runId, evidenceSource, secret, now })
      return sendJson(res, 200, report)
    } catch (error) {
      return sendStoreError(res, error)
    }
  }

  function handleEvents(req, res, runId, url) {
    const afterParam = url.searchParams.get('after')
    let after = 0
    if (afterParam !== null) {
      if (!/^\d+$/.test(afterParam)) {
        return sendJson(res, 400, { error: 'after must be a non-negative integer', code: 'invalid-request' })
      }
      after = Number(afterParam)
      if (!Number.isSafeInteger(after)) {
        return sendJson(res, 400, { error: 'after must be a non-negative integer', code: 'invalid-request' })
      }
    }
    try {
      store.getRun(runId)
    } catch (error) {
      return sendStoreError(res, error)
    }
    if (closing) {
      return sendJson(res, 503, { error: 'server is closing', code: 'closing' })
    }

    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no',
    })
    res.flushHeaders?.()

    const conn = { res, closed: false, timer: null }
    openSse.add(conn)
    let cursor = after
    let aheadEmitted = false

    const cleanup = () => {
      if (conn.closed) return
      conn.closed = true
      if (conn.timer !== null) {
        clearTimeout(conn.timer)
        conn.timer = null
      }
      openSse.delete(conn)
    }
    req.on('close', cleanup)
    res.on('close', cleanup)
    res.on('error', cleanup)

    const write = text => {
      if (conn.closed || res.writableEnded) return
      try {
        res.write(text)
      } catch {
        cleanup()
      }
    }
    const endStream = () => {
      cleanup()
      try {
        if (!res.writableEnded) res.end()
      } catch {}
    }

    const tick = () => {
      if (conn.closed || closing) return
      let events
      try {
        events = store.events(runId, { after: cursor })
      } catch {
        endStream()
        return
      }
      if (events.length > 0) {
        aheadEmitted = false
        if (events[0].seq > cursor + 1) {
          write(`event: resync\ndata: ${JSON.stringify({ reason: 'gap', after: cursor })}\n\n`)
          cursor = events[0].seq - 1
        }
        for (const event of events) {
          write(`id: ${event.seq}\nevent: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`)
          cursor = event.seq
        }
      } else if (!aheadEmitted) {
        let latest = 0
        try {
          const all = store.events(runId, { after: 0 })
          if (all.length > 0) latest = all[all.length - 1].seq
        } catch {
          endStream()
          return
        }
        if (cursor > latest) {
          write(`event: resync\ndata: ${JSON.stringify({ reason: 'ahead', after: cursor })}\n\n`)
          aheadEmitted = true
        }
      }
      if (conn.closed || closing) return
      conn.timer = setTimeout(() => {
        conn.timer = null
        tick()
      }, pollMs)
    }

    tick()
  }

  async function handle(req, res) {
    let url
    try {
      url = new URL(req.url ?? '/', 'http://loopback.invalid')
    } catch {
      return sendJson(res, 400, { error: 'malformed request URL', code: 'invalid-request' })
    }
    const pathname = url.pathname

    // Exact Host check on every request.
    const hostHeader = typeof req.headers.host === 'string' ? req.headers.host.toLowerCase() : ''
    const allowedHosts = new Set([
      `${host}:${actualPort}`.toLowerCase(),
      `localhost:${actualPort}`.toLowerCase(),
    ])
    if (!allowedHosts.has(hostHeader)) {
      return sendJson(res, 403, { error: 'host header is not allowed', code: 'forbidden-host' })
    }
    // Exact Origin check when a browser supplies one. No CORS headers are ever sent.
    const origin = req.headers.origin
    if (origin !== undefined) {
      const allowedOrigins = new Set([
        `http://${host}:${actualPort}`,
        `http://localhost:${actualPort}`,
      ])
      if (typeof origin !== 'string' || !allowedOrigins.has(origin)) {
        return sendJson(res, 403, { error: 'origin is not allowed', code: 'forbidden-origin' })
      }
    }
    if (req.method === 'OPTIONS') {
      return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
    }

    if (pathname === '/' || CONSOLE_ASSETS.has(pathname)) {
      return handleConsole(req, res, pathname)
    }

    if (pathname === '/health') {
      if (req.method !== 'GET') {
        return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
      }
      return sendJson(res, 200, { ok: true })
    }

    const parts = pathname.split('/').slice(1)
    if (parts[0] !== 'v1') {
      return sendJson(res, 404, { error: 'not found', code: 'not-found' })
    }
    if (!authorized(req)) {
      return sendJson(res, 401, { error: 'missing or invalid session secret', code: 'unauthorized' })
    }

    const decode = value => {
      try {
        return decodeURIComponent(value)
      } catch {
        return null
      }
    }

    if (parts[1] === 'runs' && parts.length === 2) {
      if (req.method !== 'POST') {
        return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
      }
      return handleCreateRun(req, res)
    }

    if (parts[1] === 'operations' && parts.length === 3) {
      if (req.method !== 'GET') {
        return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
      }
      const requestId = decode(parts[2])
      if (!requestId) return sendJson(res, 400, { error: 'malformed operation id', code: 'invalid-request' })
      return handleOperation(res, requestId)
    }

    if (parts[1] === 'runs' && parts.length >= 3) {
      const runId = decode(parts[2])
      if (!runId) return sendJson(res, 400, { error: 'malformed run id', code: 'invalid-request' })

      if (parts.length === 3) {
        if (req.method !== 'GET') {
          return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
        }
        return handleSnapshot(res, runId)
      }

      if (parts.length === 4) {
        const action = parts[3]
        if (action === 'events') {
          if (req.method !== 'GET') {
            return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
          }
          return handleEvents(req, res, runId, url)
        }
        if (action === 'report') {
          if (req.method !== 'GET') {
            return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
          }
          return handleReport(res, runId)
        }
        if (req.method !== 'POST') {
          if (['captures', 'forks', 'reconcile', 'destroy'].includes(action)) {
            return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
          }
          return sendJson(res, 404, { error: 'not found', code: 'not-found' })
        }
        if (action === 'captures') {
          return handleMutation(req, res, {
            runId,
            validateExtra: body => (typeof body.name === 'string' ? null : 'name must be a string'),
            buildCommand: body => ({ type: 'capture', name: body.name }),
          })
        }
        if (action === 'forks') {
          return handleMutation(req, res, {
            runId,
            validateExtra: body => {
              if (typeof body.checkpointId !== 'string') return 'checkpointId must be a string'
              if (typeof body.count !== 'number') return 'count must be a number'
              return null
            },
            buildCommand: body => ({ type: 'fork', checkpointId: body.checkpointId, count: body.count }),
          })
        }
        if (action === 'reconcile') {
          return handleMutation(req, res, {
            runId,
            validateExtra: null,
            buildCommand: () => ({ type: 'reconcile' }),
          })
        }
        if (action === 'destroy') {
          return handleMutation(req, res, {
            runId,
            validateExtra: body => (typeof body.confirm === 'string' ? null : 'confirm must be a string'),
            buildCommand: body => ({ type: 'destroy', confirm: body.confirm }),
          })
        }
        return sendJson(res, 404, { error: 'not found', code: 'not-found' })
      }

      if (parts.length === 6 && parts[3] === 'branches' && parts[5] === 'decisions') {
        if (req.method !== 'POST') {
          return sendJson(res, 405, { error: 'method not allowed', code: 'method-not-allowed' })
        }
        const branch = decode(parts[4])
        if (!branch) return sendJson(res, 400, { error: 'malformed branch id', code: 'invalid-request' })
        return handleMutation(req, res, {
          runId,
          validateExtra: body => (typeof body.decision === 'string' ? null : 'decision must be a string'),
          buildCommand: body => ({ type: 'decision', branchId: branch, decision: body.decision }),
        })
      }
    }

    return sendJson(res, 404, { error: 'not found', code: 'not-found' })
  }

  const server = http.createServer((req, res) => {
    Promise.resolve()
      .then(() => handle(req, res))
      .catch(() => {
        if (!res.headersSent) {
          sendJson(res, 500, { error: 'internal error', code: 'internal' })
        } else {
          try {
            res.end()
          } catch {}
        }
      })
  })

  await new Promise((resolve, reject) => {
    const onError = error => {
      server.off('listening', onListening)
      reject(error)
    }
    const onListening = () => {
      server.off('error', onError)
      resolve()
    }
    server.once('error', onError)
    server.once('listening', onListening)
    server.listen(port, host)
  })

  const address = server.address()
  actualPort = typeof address === 'object' && address !== null ? address.port : port
  const url = `http://${host}:${actualPort}`

  async function close() {
    if (closePromise !== null) return closePromise
    closePromise = (async () => {
      closing = true
      for (const conn of [...openSse]) {
        if (conn.timer !== null) {
          clearTimeout(conn.timer)
          conn.timer = null
        }
        conn.closed = true
        openSse.delete(conn)
        try {
          if (!conn.res.writableEnded) conn.res.end()
        } catch {}
      }
      await new Promise((resolve, reject) => {
        let settled = false
        const done = error => {
          if (settled) return
          settled = true
          clearTimeout(fallback)
          if (error) reject(error)
          else resolve()
        }
        const fallback = setTimeout(() => {
          try {
            server.closeAllConnections?.()
          } catch {}
        }, 100)
        try {
          server.close(error => done(error))
        } catch (error) {
          done(error)
          return
        }
        server.closeIdleConnections?.()
      })
    })()
    return closePromise
  }

  return {
    server,
    host,
    port: actualPort,
    url,
    secret,
    close,
  }
}
