import { CONTENTION_ENDINGS, compareContentionStates } from '../domain/contention.mjs'
import { compareFramedReleased } from '../domain/framed.mjs'
import { CONTENTION_APPS } from '../domain/workload.mjs'
import { randomUUID } from 'node:crypto'
import { pathToFileURL } from 'node:url'

const EXIT_OK = 0
const EXIT_VERIFY = 1
const EXIT_USAGE = 2
const EXIT_API = 3
const EXIT_CONFLICT = 4
const EXIT_NOT_FOUND = 5

const DECISIONS = ['commit', 'rollback', 'extra', ...CONTENTION_ENDINGS]
const DEFAULT_IMAGE = 'fission-guest'
const DEFAULT_CLUSTER = 'local'
const DEFAULT_SOURCE_APP = 'source-app'
const DEFAULT_SOURCE_DB = 'source-db'

const USAGE = `Usage: fission <command> [options]

Commands:
  help                                     Show this help text
  init <runId> --debit <n>                 Create a run
      [--image <digest>] [--cluster <id>]
      [--source-app <id>] [--source-db <id>] [--request-id <id>]
  init <runId> --workload contention       Fixed debits 100 and 300, three children
      [--transport relay|framed]           Opt-in framed held-frame transport
  decide <branch> <${CONTENTION_ENDINGS.join('|')}> --run <runId>
  inspect <runId>                          Show run, checkpoint and branch state
  capture <runId> --name <name>            Capture a checkpoint
      [--expected-revision <n>] [--request-id <id>]
  fork <checkpointName> --copies <1..3> --run <runId>
      [--expected-revision <n>] [--request-id <id>]
  decide <branch> <commit|rollback|extra> --run <runId>
      [--expected-revision <n>] [--request-id <id>]
  verify <runId>                           Check outcome consistency
  reconcile <runId>                        Reconcile a blocked or uncertain run
      [--expected-revision <n>] [--request-id <id>]
  report <runId>                           Fetch the redacted report
  destroy <runId> --confirm <runId>        Destroy the run
      [--expected-revision <n>] [--request-id <id>]

Global options:
  --url <url>        Coordinator URL (default: FISSION_URL)
  --secret <secret>  Session secret (default: FISSION_SECRET)
  --json             Print one machine-readable JSON object

Exit codes:
  0  success
  1  verification/consistency failure (verify)
  2  usage or CLI error (unknown command/flag, missing or invalid arguments,
     destroy confirmation mismatch)
  3  network, API or authentication error
  4  conflict (revision-conflict, request-conflict, busy, immutable)
  5  not found (404)
`

class CliError extends Error {
  constructor(exitCode, message, code) {
    super(message)
    this.name = 'CliError'
    this.exitCode = exitCode
    this.code = code
  }
}

function usageError(message, code = 'usage') {
  return new CliError(EXIT_USAGE, message, code)
}

function scanOption(argv, name) {
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]
    if (token === name) return argv[i + 1]
    if (token.startsWith(`${name}=`)) return token.slice(name.length + 1)
  }
  return undefined
}

function splitGlobals(argv) {
  const globals = { json: false, url: undefined, secret: undefined, help: false }
  const rest = []
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]
    if (token === '--json') {
      globals.json = true
    } else if (token === '--help' || token === '-h') {
      globals.help = true
    } else if (token === '--url') {
      const value = argv[++i]
      if (value === undefined) throw usageError('--url requires a value')
      globals.url = value
    } else if (token.startsWith('--url=')) {
      globals.url = token.slice('--url='.length)
    } else if (token === '--secret') {
      const value = argv[++i]
      if (value === undefined) throw usageError('--secret requires a value')
      globals.secret = value
    } else if (token.startsWith('--secret=')) {
      globals.secret = token.slice('--secret='.length)
    } else {
      rest.push(token)
    }
  }
  return { globals, rest }
}

function parseCommandArgs(tokens, { valueFlags = [], boolFlags = [] } = {}) {
  const positionals = []
  const flags = {}
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]
    if (token.startsWith('--')) {
      const eq = token.indexOf('=')
      const name = eq === -1 ? token : token.slice(0, eq)
      const inline = eq === -1 ? undefined : token.slice(eq + 1)
      if (boolFlags.includes(name)) {
        if (inline !== undefined) throw usageError(`flag ${name} does not take a value`)
        flags[name] = true
      } else if (valueFlags.includes(name)) {
        let value = inline
        if (value === undefined) {
          value = tokens[++i]
          if (value === undefined) throw usageError(`flag ${name} requires a value`)
        }
        flags[name] = value
      } else {
        throw usageError(`unknown flag ${name}`)
      }
    } else if (token.startsWith('-') && token !== '-') {
      throw usageError(`unknown flag ${token}`)
    } else {
      positionals.push(token)
    }
  }
  return { positionals, flags }
}

function requirePositional(positionals, index, label) {
  const value = positionals[index]
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw usageError(`missing required argument <${label}>`)
  }
  return value
}

function requireFlag(flags, name, label) {
  const value = flags[name]
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw usageError(`missing required option ${name} <${label}>`)
  }
  return value
}

function parseIntFlag(value, name, { min, max }) {
  if (typeof value !== 'string' || !/^-?\d+$/.test(value.trim())) {
    throw usageError(`${name} must be an integer`)
  }
  const number = Number(value.trim())
  if (!Number.isSafeInteger(number) || number < min || number > max) {
    throw usageError(`${name} must be an integer between ${min} and ${max}`)
  }
  return number
}

function requireNoExtraPositionals(positionals, expected, command) {
  if (positionals.length > expected) {
    throw usageError(`unexpected argument ${JSON.stringify(positionals[expected])} for ${command}`)
  }
}

function sanitizeString(value, secret) {
  if (typeof value !== 'string' || secret.length === 0) return value
  return value.split(secret).join('[redacted]')
}

function sanitizeValue(value, secret) {
  if (typeof value === 'string') return sanitizeString(value, secret)
  if (Array.isArray(value)) return value.map(item => sanitizeValue(item, secret))
  if (value !== null && typeof value === 'object') {
    const out = {}
    for (const [key, item] of Object.entries(value)) out[key] = sanitizeValue(item, secret)
    return out
  }
  return value
}

function createClient({ url, secret, fetchImpl }) {
  if (typeof url !== 'string' || url.trim().length === 0) {
    throw usageError('missing --url or FISSION_URL')
  }
  if (typeof secret !== 'string' || secret.length === 0) {
    throw usageError('missing --secret or FISSION_SECRET')
  }
  const base = url.replace(/\/+$/, '')
  async function request(method, path, body) {
    const headers = {
      'X-Fission-Secret': secret,
      Accept: 'application/json',
    }
    let payload
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json'
      payload = JSON.stringify(body)
    }
    let res
    try {
      res = await fetchImpl(`${base}${path}`, { method, headers, body: payload })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      throw new CliError(EXIT_API, `network error: ${message}`, 'network')
    }
    let text
    try {
      text = await res.text()
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      throw new CliError(EXIT_API, `network error reading response: ${message}`, 'network')
    }
    let parsed = null
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text)
      } catch {
        parsed = null
      }
    }
    if (res.ok) {
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new CliError(EXIT_API, `unexpected response from server (HTTP ${res.status})`, 'invalid-response')
      }
      return { status: res.status, body: parsed }
    }
    const serverMessage = parsed && typeof parsed.error === 'string'
      ? parsed.error
      : `request failed with HTTP ${res.status}`
    const serverCode = parsed && typeof parsed.code === 'string' ? parsed.code : 'http-error'
    let exitCode = EXIT_API
    if (res.status === 404) exitCode = EXIT_NOT_FOUND
    else if (res.status === 409) exitCode = EXIT_CONFLICT
    else if (res.status === 401 || res.status === 403) exitCode = EXIT_API
    else if ([400, 405, 413, 415, 422].includes(res.status)) exitCode = EXIT_USAGE
    throw new CliError(exitCode, serverMessage, serverCode)
  }
  return { request }
}

function encodeSegment(value) {
  return encodeURIComponent(value)
}

function proofsEqual(a, b) {
  if (a === null || b === null || typeof a !== 'object' || typeof b !== 'object') return false
  if (Array.isArray(a) || Array.isArray(b)) return false
  const keys = new Set([...Object.keys(a), ...Object.keys(b)])
  for (const key of keys) {
    if (a[key] !== b[key]) return false
  }
  return true
}

function latestReadyCheckpoint(checkpoints) {
  let found = null
  for (const checkpoint of checkpoints) {
    if (checkpoint.status === 'ready') found = checkpoint
  }
  return found
}

async function resolveExpectedRevision(client, runId, flags) {
  if (flags['--expected-revision'] !== undefined) {
    return parseIntFlag(flags['--expected-revision'], '--expected-revision', {
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    })
  }
  const { body } = await client.request('GET', `/v1/runs/${encodeSegment(runId)}`)
  if (!body.run || !Number.isSafeInteger(body.run.revision)) {
    throw new CliError(EXIT_API, 'snapshot is missing run.revision', 'invalid-response')
  }
  return body.run.revision
}

function requestIdFrom(flags) {
  if (flags['--request-id'] !== undefined) {
    if (flags['--request-id'].trim().length === 0) throw usageError('--request-id must be non-empty')
    return flags['--request-id']
  }
  return randomUUID()
}

function mutationResult(command, body) {
  const operationId = body.operationId ?? body.operation?.requestId ?? null
  const revision = body.revision
  const duplicate = body.duplicate === true
  return { ok: true, command, operationId, revision, duplicate }
}

export async function main(argv, options = {}) {
  const {
    env = process.env,
    stdout = console.log,
    stderr = console.error,
    fetch: fetchImpl = fetch,
  } = options

  const secret = scanOption(argv, '--secret') ?? env.FISSION_SECRET ?? ''
  const jsonRequested = argv.includes('--json')
  const writeOut = text => stdout(sanitizeString(String(text), secret))
  const writeErr = text => stderr(sanitizeString(String(text), secret))
  const emitError = (message, code, json) => {
    const safe = sanitizeString(String(message), secret)
    if (json) writeErr(JSON.stringify({ ok: false, error: safe, code }))
    else writeErr(`error: ${safe}`)
  }
  const emitJson = value => writeOut(JSON.stringify(sanitizeValue(value, secret)))

  let json = jsonRequested
  try {
    const { globals, rest } = splitGlobals(argv)
    json = globals.json
    if (globals.help) {
      writeOut(USAGE)
      return EXIT_OK
    }
    if (rest.length === 0) {
      throw usageError('missing command (run "fission help" for usage)')
    }
    const command = rest[0]
    if (command === 'help') {
      writeOut(USAGE)
      return EXIT_OK
    }
    const tokens = rest.slice(1)
    const url = globals.url ?? env.FISSION_URL
    const activeSecret = globals.secret ?? env.FISSION_SECRET ?? ''
    const client = () => createClient({ url, secret: activeSecret, fetchImpl })

    if (command === 'init') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--workload', '--transport', '--debit', '--image', '--cluster', '--source-app', '--source-db', '--request-id'],
      })
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'init')
      const workload = flags['--workload'] ?? 'pair'
      if (!['pair', 'contention'].includes(workload)) throw usageError('unknown workload')
      const contention = workload === 'contention'
      const transportFlag = flags['--transport']
      if (transportFlag !== undefined && !contention) {
        throw usageError('--transport is only valid with --workload contention')
      }
      if (transportFlag !== undefined && !['relay', 'framed'].includes(transportFlag)) {
        throw usageError('--transport must be relay or framed')
      }
      const transport = contention ? (transportFlag ?? 'relay') : 'relay'
      if (contention && (flags['--source-app'] || (flags['--debit'] !== undefined && flags['--debit'] !== '100'))) {
        throw usageError('contention uses app-a and app-b with fixed debits 100 and 300')
      }
      const debit = parseIntFlag(contention ? '100' : requireFlag(flags, '--debit', 'n'), '--debit', { min: 1, max: 800 })
      const imageDigest = flags['--image'] ?? DEFAULT_IMAGE
      const clusterId = flags['--cluster'] ?? DEFAULT_CLUSTER
      const sourceApp = flags['--source-app'] ?? DEFAULT_SOURCE_APP
      const sourceDb = flags['--source-db'] ?? DEFAULT_SOURCE_DB
      if (imageDigest.trim().length === 0) throw usageError('--image must be non-empty')
      if (clusterId.trim().length === 0) throw usageError('--cluster must be non-empty')
      if (sourceApp.trim().length === 0) throw usageError('--source-app must be non-empty')
      if (sourceDb.trim().length === 0) throw usageError('--source-db must be non-empty')
      const requestId = requestIdFrom(flags)
      const { body } = await client().request('POST', '/v1/runs', {
        requestId,
        runId,
        imageDigest,
        clusterId,
        ...(contention ? {
          workload, transport,
          source: { 'app-a': 'source-app-a', 'app-b': 'source-app-b', db: sourceDb },
          sessions: CONTENTION_APPS.map(id => ({ id, appId: id, dbId: 'db' })),
        } : { source: { app: sourceApp, db: sourceDb } }),
        debit,
      })
      const run = body.run
      const revision = body.revision ?? run?.revision
      if (!run) throw new CliError(EXIT_API, 'create response is missing run', 'invalid-response')
      if (json) {
        emitJson({ ok: true, command: 'init', run, revision, duplicate: body.duplicate === true })
      } else {
        writeOut(`run ${run.id} phase ${run.phase} revision ${revision}${body.duplicate ? ' (duplicate)' : ''}`)
      }
      return EXIT_OK
    }

    if (command === 'inspect') {
      const { positionals } = parseCommandArgs(tokens, {})
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'inspect')
      const { body } = await client().request('GET', `/v1/runs/${encodeSegment(runId)}`)
      const run = body.run
      if (!run) throw new CliError(EXIT_API, 'snapshot is missing run', 'invalid-response')
      const checkpoint = latestReadyCheckpoint(body.checkpoints ?? [])
      const branches = body.branches ?? []
      if (json) {
        emitJson({
          ok: true,
          command: 'inspect',
          run,
          phase: run.phase,
          revision: run.revision,
          checkpoint,
          ...(run.workload === 'contention' ? { evidenceSource: body.evidenceSource, operations: body.operations,
            sourceProof: body.events.findLast(e => e.data?.proof)?.data.proof } : {}),
          branches,
        })
      } else {
        writeOut(`run ${run.id} phase ${run.phase} revision ${run.revision}`)
        if (run.workload === 'contention') {
          const proof = body.events.findLast(e => e.data?.proof)?.data.proof
          writeOut(`contention ${body.evidenceSource} transport ${run.transport ?? 'relay'} wait graph ${JSON.stringify(proof?.graph?.edges ?? null)}`)
          if (proof?.heldFrame) {
            writeOut(`held frame seq ${proof.heldFrame.seq} length ${proof.heldFrame.length} digest ${proof.heldFrame.digest}`)
          }
          const resumed = body.events?.findLast(e => e.type === 'source.resumed' && e.data?.released)
          if (resumed) writeOut(`released read ${resumed.data.readResult}`)
          for (const b of branches) writeOut(`${b.branchId} steps ${JSON.stringify(b.steps)}`)
        }
        if (checkpoint) {
          writeOut(
            `checkpoint epoch ${checkpoint.epoch} status ${checkpoint.status}` +
            ` mapping ${JSON.stringify(checkpoint.mapping)}` +
            ` receipts ${JSON.stringify(checkpoint.receipts)}` +
            ` sourceProof ${JSON.stringify(checkpoint.sourceProof)}`,
          )
        } else {
          writeOut('checkpoint none')
        }
        if (branches.length === 0) writeOut('branches none')
        else for (const branch of branches) writeOut(`branch ${branch.branchId} state ${branch.state}`)
      }
      return EXIT_OK
    }

    if (command === 'capture') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--name', '--expected-revision', '--request-id'],
      })
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'capture')
      const name = requireFlag(flags, '--name', 'name')
      const requestId = requestIdFrom(flags)
      const c = client()
      const expectedRevision = await resolveExpectedRevision(c, runId, flags)
      const { body } = await c.request('POST', `/v1/runs/${encodeSegment(runId)}/captures`, {
        requestId,
        expectedRevision,
        name,
      })
      if (json) emitJson(mutationResult('capture', body))
      else writeOut(`capture ${name} operation ${body.operationId ?? body.operation?.requestId} revision ${body.revision}`)
      return EXIT_OK
    }

    if (command === 'fork') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--copies', '--run', '--expected-revision', '--request-id'],
      })
      const checkpointName = requirePositional(positionals, 0, 'checkpointName')
      requireNoExtraPositionals(positionals, 1, 'fork')
      const runId = requireFlag(flags, '--run', 'runId')
      const count = parseIntFlag(requireFlag(flags, '--copies', '1..3'), '--copies', { min: 1, max: 3 })
      const requestId = requestIdFrom(flags)
      const c = client()
      const { body: snapshot } = await c.request('GET', `/v1/runs/${encodeSegment(runId)}`)
      const operations = snapshot.operations ?? []
      const events = snapshot.events ?? []
      const checkpoints = snapshot.checkpoints ?? []
      const captures = operations
        .filter(op => op.payload?.type === 'capture' && op.payload?.name === checkpointName)
        .sort((a, b) => b.revision - a.revision)
      if (captures.length === 0) {
        throw new CliError(EXIT_NOT_FOUND, `checkpoint "${checkpointName}" not found`, 'not-found')
      }
      const captureOp = captures[0]
      const started = events.find(event => event.op === captureOp.requestId && event.type === 'capture.started')
      if (!started || !Number.isSafeInteger(started.data?.epoch)) {
        throw new CliError(
          EXIT_API,
          `capture for checkpoint "${checkpointName}" has no started event`,
          'inconsistent',
        )
      }
      const epoch = started.data.epoch
      const checkpoint = checkpoints.find(row => row.epoch === epoch)
      if (!checkpoint || checkpoint.status !== 'ready') {
        throw new CliError(
          EXIT_API,
          `checkpoint "${checkpointName}" (epoch ${epoch}) is not ready`,
          'checkpoint-not-ready',
        )
      }
      const checkpointId = `${runId}:${epoch}`
      const expectedRevision = await resolveExpectedRevision(c, runId, flags)
      const { body } = await c.request('POST', `/v1/runs/${encodeSegment(runId)}/forks`, {
        requestId,
        expectedRevision,
        checkpointId,
        count,
      })
      if (json) emitJson(mutationResult('fork', body))
      else writeOut(`fork ${checkpointName} operation ${body.operationId ?? body.operation?.requestId} revision ${body.revision}`)
      return EXIT_OK
    }

    if (command === 'decide') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--run', '--expected-revision', '--request-id'],
      })
      const branchArg = requirePositional(positionals, 0, 'branch')
      const decision = requirePositional(positionals, 1, 'decision')
      requireNoExtraPositionals(positionals, 2, 'decide')
      if (!DECISIONS.includes(decision)) {
        throw usageError(`decision must be one of ${DECISIONS.join(', ')}`)
      }
      const runId = requireFlag(flags, '--run', 'runId')
      const requestId = requestIdFrom(flags)
      const c = client()
      const { body: snapshot } = await c.request('GET', `/v1/runs/${encodeSegment(runId)}`)
      const branches = snapshot.branches ?? []
      let branchId = null
      if (branches.some(branch => branch.branchId === branchArg)) {
        branchId = branchArg
      } else if (['A', 'B', 'C'].includes(branchArg)) {
        const index = { A: 1, B: 2, C: 3 }[branchArg]
        const forks = (snapshot.operations ?? [])
          .filter(op => op.payload?.type === 'fork')
          .sort((a, b) => b.revision - a.revision)
        if (forks.length > 0) {
          const candidate = `br-${forks[0].requestId}-${index}`
          if (branches.some(branch => branch.branchId === candidate)) branchId = candidate
        }
      }
      if (branchId === null) {
        throw new CliError(EXIT_NOT_FOUND, `branch ${branchArg} not found`, 'not-found')
      }
      const expectedRevision = await resolveExpectedRevision(c, runId, flags)
      const { body } = await c.request(
        'POST',
        `/v1/runs/${encodeSegment(runId)}/branches/${encodeSegment(branchId)}/decisions`,
        { requestId, expectedRevision, decision },
      )
      const operationId = body.operationId ?? body.operation?.requestId ?? null
      if (json) {
        emitJson({
          ok: true,
          command: 'decide',
          branchId,
          decision,
          operationId,
          revision: body.revision,
          duplicate: body.duplicate === true,
        })
      } else {
        writeOut(`branch ${branchId} decision ${decision} operation ${operationId} revision ${body.revision}`)
      }
      return EXIT_OK
    }

    if (command === 'verify') {
      const { positionals } = parseCommandArgs(tokens, {})
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'verify')
      const { body: snapshot } = await client().request('GET', `/v1/runs/${encodeSegment(runId)}`)
      const run = snapshot.run
      if (!run) throw new CliError(EXIT_API, 'snapshot is missing run', 'invalid-response')
      const checkpoints = snapshot.checkpoints ?? []
      const ready = latestReadyCheckpoint(checkpoints)
      const operations = snapshot.operations ?? []
      const branches = (snapshot.branches ?? []).map(branch => {
        let sourceProof = null
        if (typeof branch.checkpointId === 'string') {
          const checkpoint = checkpoints.find(row => `${runId}:${row.epoch}` === branch.checkpointId)
          if (checkpoint) sourceProof = checkpoint.sourceProof
        }
        if (sourceProof === null && ready) sourceProof = ready.sourceProof
        return {
          branchId: branch.branchId,
          state: branch.state,
          decision: branch.decisionIntent?.decision ?? null,
          finalObserver: branch.finalObserver ?? null,
          matchedProofMatchesSource: run.workload === 'contention'
            ? (run.transport === 'framed'
              ? (branch.matchedProof?.released === true &&
                compareFramedReleased(sourceProof, { proof: branch.matchedProof }).match)
              : compareContentionStates(sourceProof, branch.matchedProof).match)
            : proofsEqual(branch.matchedProof, sourceProof),
        }
      })
      const inconsistentBranch = branches.some(branch =>
        (run.workload === 'contention' && !branch.matchedProofMatchesSource) ||
        ['quarantined', 'unknown', 'deciding'].includes(branch.state))
      const inconsistentOperation = operations.some(op =>
        ['blocked', 'unknown'].includes(op.state))
      const consistent = run.phase !== 'blocked' && !inconsistentBranch && !inconsistentOperation
      const summary = {
        runId: run.id,
        phase: run.phase,
        revision: run.revision,
        checkpoint: ready ? { epoch: ready.epoch, status: ready.status } : null,
        branches,
        consistent,
      }
      if (json) {
        emitJson({ ok: true, command: 'verify', ...summary })
      } else {
        writeOut(`run ${summary.runId} phase ${summary.phase} revision ${summary.revision} consistent ${consistent}`)
        if (summary.checkpoint) writeOut(`checkpoint epoch ${summary.checkpoint.epoch} status ${summary.checkpoint.status}`)
        else writeOut('checkpoint none')
        if (branches.length === 0) writeOut('branches none')
        else {
          for (const branch of branches) {
            writeOut(
              `branch ${branch.branchId} state ${branch.state}` +
              ` decision ${branch.decision ?? '-'}` +
              ` finalObserver ${branch.finalObserver ?? '-'}` +
              ` proofMatchesSource ${branch.matchedProofMatchesSource}`,
            )
          }
        }
      }
      return consistent ? EXIT_OK : EXIT_VERIFY
    }

    if (command === 'reconcile') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--expected-revision', '--request-id'],
      })
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'reconcile')
      const requestId = requestIdFrom(flags)
      const c = client()
      const expectedRevision = await resolveExpectedRevision(c, runId, flags)
      const { body } = await c.request('POST', `/v1/runs/${encodeSegment(runId)}/reconcile`, {
        requestId,
        expectedRevision,
      })
      if (json) emitJson(mutationResult('reconcile', body))
      else writeOut(`reconcile operation ${body.operationId ?? body.operation?.requestId} revision ${body.revision}`)
      return EXIT_OK
    }

    if (command === 'report') {
      const { positionals } = parseCommandArgs(tokens, {})
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'report')
      const { body } = await client().request('GET', `/v1/runs/${encodeSegment(runId)}/report`)
      const serialized = JSON.stringify(sanitizeValue(body, activeSecret))
      if (activeSecret.length > 0 && serialized.includes(activeSecret)) {
        throw new CliError(EXIT_API, 'report contained the session secret; refusing to print', 'secret-leak')
      }
      if (json) {
        writeOut(serialized)
      } else {
        const attempts = body.attempts ?? {}
        writeOut(
          `report run ${body.run?.id} revision ${body.revision}` +
          ` redacted ${body.redacted} source ${body.evidenceSource}`,
        )
        writeOut(
          `checkpoints ${(attempts.checkpoints ?? []).length}` +
          ` branches ${(attempts.branches ?? []).length}` +
          ` operations ${(attempts.operations ?? []).length}` +
          ` events ${(body.events ?? []).length}` +
          ` resources ${(body.resources ?? []).length}`,
        )
        for (const branch of attempts.branches ?? []) {
          writeOut(`branch ${branch.branchId} state ${branch.state}`)
        }
        for (const unknown of body.unknowns ?? []) writeOut(`unknown ${unknown}`)
      }
      return EXIT_OK
    }

    if (command === 'destroy') {
      const { positionals, flags } = parseCommandArgs(tokens, {
        valueFlags: ['--confirm', '--expected-revision', '--request-id'],
      })
      const runId = requirePositional(positionals, 0, 'runId')
      requireNoExtraPositionals(positionals, 1, 'destroy')
      const confirm = flags['--confirm']
      if (typeof confirm !== 'string' || confirm !== runId) {
        throw usageError('destroy requires --confirm <runId> matching <runId>')
      }
      const requestId = requestIdFrom(flags)
      const c = client()
      const expectedRevision = await resolveExpectedRevision(c, runId, flags)
      const { body } = await c.request('POST', `/v1/runs/${encodeSegment(runId)}/destroy`, {
        requestId,
        expectedRevision,
        confirm,
      })
      if (json) emitJson(mutationResult('destroy', body))
      else writeOut(`destroy operation ${body.operationId ?? body.operation?.requestId} revision ${body.revision}`)
      return EXIT_OK
    }

    throw usageError(`unknown command ${JSON.stringify(command)}`)
  } catch (error) {
    const exitCode = error instanceof CliError ? error.exitCode : EXIT_API
    const code = error instanceof CliError ? error.code : 'error'
    const message = error instanceof Error ? error.message : String(error)
    emitError(message, code, json)
    return exitCode
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).then(code => {
    process.exitCode = code
  })
}
