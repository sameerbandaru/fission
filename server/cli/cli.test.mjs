import test from 'node:test'
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { openStore } from '../store/store.mjs'
import { createApiServer } from '../api/server.mjs'
import { expectedOutcomes } from '../domain/coordinator.mjs'
import { main } from './cli.mjs'

const SECRET = 'cli-test-secret-0123456789abcdef'
const CLI_PATH = fileURLToPath(new URL('./cli.mjs', import.meta.url))
const REPO_ROOT = fileURLToPath(new URL('../..', import.meta.url))

const SAMPLE_PROOF = {
  version: 1,
  appPid: 1234,
  nonce: 'a'.repeat(32),
  backendPid: 5678,
  xid: '100',
  tempUuid: '123e4567-e89b-42d3-a456-426614174000',
  balance: 900,
}

const SAMPLE_TOPOLOGY = {
  vms: { app: 'source-app', db: 'source-db' },
  disks: { app: 'dsk-source-app', db: 'dsk-source-db' },
  network: 'net-source',
}

function makeDispatch(store) {
  return async function dispatch(operation) {
    const { requestId, runId } = operation
    const command = operation.payload
    store.setOperationState(requestId, 'running')
    if (command.type === 'capture') {
      const begun = store.beginCapture({
        runId,
        requestId,
        proof: SAMPLE_PROOF,
        topology: SAMPLE_TOPOLOGY,
      })
      const epoch = begun.epoch
      const run = store.getRun(runId)
      store.publishCheckpoint({
        runId,
        epoch,
        requestId,
        sourceProof: SAMPLE_PROOF,
        receipts: {
          app: { role: 'app', epoch, generation: 1, sent: 5, received: 5 },
          db: { role: 'db', epoch, generation: 1, sent: 5, received: 5 },
        },
        mapping: {
          app: { point: 'pnt_app', sourceVm: run.source.app, disk: 'dsk_app', of: run.source.app },
          db: { point: 'pnt_db', sourceVm: run.source.db, disk: 'dsk_db', of: run.source.db },
        },
        topology: SAMPLE_TOPOLOGY,
      })
      store.setOperationState(requestId, 'succeeded')
      return
    }
    if (command.type === 'fork') {
      for (let i = 1; i <= command.count; i++) {
        store.saveBranch({
          branchId: `br-${requestId}-${i}`,
          runId,
          checkpointId: command.checkpointId,
          networkId: `net-branch-${i}`,
          mapping: {
            network: `net-branch-${i}`,
            ip: `10.0.0.${i}`,
            vms: { app: `br-${i}-app`, db: `br-${i}-db` },
            disks: { app: `br-${i}-app-disk`, db: `br-${i}-db-disk` },
            points: { app: 'pnt_app', db: 'pnt_db' },
          },
          matchedProof: SAMPLE_PROOF,
          state: 'verified',
        })
      }
      store.setOperationState(requestId, 'succeeded')
      return
    }
    if (command.type === 'decision') {
      const run = store.getRun(runId)
      const expected = expectedOutcomes(run.debit).outcomes[command.decision]
      store.beginDecision(command.branchId, {
        decision: command.decision,
        intent: { requestId },
      })
      store.completeDecision(command.branchId, {
        state: 'decided',
        receipt: { acknowledged: true },
        finalObserver: expected,
      })
      store.setOperationState(requestId, 'succeeded')
      return
    }
    if (command.type === 'reconcile') {
      store.setOperationState(requestId, 'succeeded')
      return
    }
    if (command.type === 'destroy') {
      store.setOperationState(requestId, 'succeeded')
      return
    }
    throw new Error(`unsupported operation type: ${command.type}`)
  }
}

async function startTestServer(t) {
  const dir = mkdtempSync(join(tmpdir(), 'fission-cli-'))
  const store = openStore(join(dir, 'store.sqlite'))
  const api = await createApiServer({
    store,
    secret: SECRET,
    dispatch: makeDispatch(store),
  })
  t.after(async () => {
    try {
      await api.close()
    } catch {}
    try {
      store.close()
    } catch {}
    rmSync(dir, { recursive: true, force: true })
  })
  const env = { FISSION_URL: api.url, FISSION_SECRET: SECRET }
  return { dir, store, api, env }
}

async function runCli(env, argv, options = {}) {
  const out = []
  const err = []
  const code = await main(argv, {
    env,
    stdout: line => out.push(String(line)),
    stderr: line => err.push(String(line)),
    ...options,
  })
  const stdout = out.join('\n')
  const stderr = err.join('\n')
  assert.ok(!stdout.includes(SECRET), `stdout leaked the secret for ${argv.join(' ')}`)
  assert.ok(!stderr.includes(SECRET), `stderr leaked the secret for ${argv.join(' ')}`)
  return { code, stdout, stderr }
}

async function apiJson(api, method, path, body) {
  const headers = { 'X-Fission-Secret': api.secret }
  let payload
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json'
    payload = JSON.stringify(body)
  }
  const res = await fetch(api.url + path, { method, headers, body: payload })
  const text = await res.text()
  let json = null
  try {
    json = JSON.parse(text)
  } catch {}
  return { status: res.status, json, text }
}

async function waitFor(fn, { timeout = 5000, interval = 10, label = 'condition' } = {}) {
  const start = Date.now()
  for (;;) {
    const value = await fn()
    if (value) return value
    if (Date.now() - start > timeout) throw new Error(`waitFor timed out: ${label}`)
    await new Promise(resolve => setTimeout(resolve, interval))
  }
}

async function waitForOperation(api, requestId) {
  return waitFor(async () => {
    const { status, json } = await apiJson(api, 'GET', `/v1/operations/${encodeURIComponent(requestId)}`)
    if (status !== 200) return null
    const state = json.operation?.state
    return state !== 'queued' && state !== 'running' ? json.operation : null
  }, { label: `operation ${requestId}` })
}

function parseJsonOutput(result) {
  return JSON.parse(result.stdout)
}

test('F83 contention init, workload guard and report redaction share the API', async t => {
  const { env, store, api } = await startTestServer(t)
  const init = await runCli(env, ['init', 'locks', '--workload', 'contention', '--json'])
  assert.equal(init.code, 0, init.stderr)
  const { run } = parseJsonOutput(init)
  assert.deepEqual(run.sessions.map(s => s.id), ['app-a', 'app-b'])
  assert.equal(run.debit, 100)
  assert.equal((await runCli(env, ['init', 'locks', '--workload', 'contention', '--debit', '125'])).code, 2)
  assert.equal((await runCli(env, ['init', 'locks', '--transport', 'framed'])).code, 2)
  assert.equal((await runCli(env, ['init', 'locks', '--workload', 'contention', '--transport', 'bogus'])).code, 2)
  const framed = await runCli(env, ['init', 'framed-locks', '--workload', 'contention', '--transport', 'framed', '--json'])
  assert.equal(framed.code, 0, framed.stderr)
  assert.equal(parseJsonOutput(framed).run.transport, 'framed')
  assert.equal(parseJsonOutput(framed).run.proofVersion, 2)
  const bad = await apiJson(api, 'POST', '/v1/runs/locks/branches/br-1/decisions',
    { decision: 'commit', expectedRevision: 0, requestId: 'wrong' })
  assert.equal(bad.status, 400)
  assert.equal(store.snapshot('locks').operations.length, 0)
  store.appendEvent('locks', 'source.ready', {
    proof: { graph: { sessions: { 1: { query: 'private-sql' } } }, ticket: 'private-ticket' },
  })
  for (const command of ['inspect', 'report']) {
    const result = await runCli(env, [command, 'locks', '--json'])
    assert.equal(result.code, 0, result.stderr)
    assert.doesNotMatch(result.stdout, /private-sql|private-ticket/)
    assert.match(result.stdout, /redacted/)
  }
})

test('CLI script: init through destroy against the test server', async (t) => {
  const { api, env } = await startTestServer(t)

  const init = await runCli(env, ['init', 'payments', '--debit', '100', '--json'])
  assert.equal(init.code, 0, init.stderr)
  const initJson = parseJsonOutput(init)
  assert.equal(initJson.ok, true)
  assert.equal(initJson.run.id, 'payments')
  assert.equal(initJson.revision, 0)

  const inspect = await runCli(env, ['inspect', 'payments', '--json'])
  assert.equal(inspect.code, 0, inspect.stderr)
  const inspectJson = parseJsonOutput(inspect)
  assert.equal(inspectJson.run.id, 'payments')
  assert.equal(inspectJson.phase, 'source')
  assert.equal(inspectJson.revision, 0)
  assert.equal(inspectJson.checkpoint, null)
  assert.deepEqual(inspectJson.branches, [])

  const capture = await runCli(env, ['capture', 'payments', '--name', 'before-commit', '--json'])
  assert.equal(capture.code, 0, capture.stderr)
  const captureJson = parseJsonOutput(capture)
  assert.equal(typeof captureJson.operationId, 'string')
  await waitForOperation(api, captureJson.operationId)
  await waitFor(async () => {
    const { json } = await apiJson(api, 'GET', '/v1/runs/payments')
    return json.checkpoints.some(row => row.epoch === 1 && row.status === 'ready')
  }, { label: 'checkpoint ready' })

  const fork = await runCli(env, ['fork', 'before-commit', '--copies', '3', '--run', 'payments', '--json'])
  assert.equal(fork.code, 0, fork.stderr)
  const forkJson = parseJsonOutput(fork)
  assert.equal(typeof forkJson.operationId, 'string')
  await waitForOperation(api, forkJson.operationId)
  await waitFor(async () => {
    const { json } = await apiJson(api, 'GET', '/v1/runs/payments')
    return json.branches.length === 3 && json.branches.every(branch => branch.state === 'verified')
  }, { label: 'branches verified' })

  const decideA = await runCli(env, ['decide', 'A', 'commit', '--run', 'payments', '--json'])
  assert.equal(decideA.code, 0, decideA.stderr)
  const decideAJson = parseJsonOutput(decideA)
  assert.equal(decideAJson.branchId, `br-${forkJson.operationId}-1`)
  await waitForOperation(api, decideAJson.operationId)

  const decideB = await runCli(env, ['decide', 'B', 'rollback', '--run', 'payments', '--json'])
  assert.equal(decideB.code, 0, decideB.stderr)
  const decideBJson = parseJsonOutput(decideB)
  assert.equal(decideBJson.branchId, `br-${forkJson.operationId}-2`)
  await waitForOperation(api, decideBJson.operationId)

  const decideC = await runCli(env, ['decide', 'C', 'extra', '--run', 'payments', '--json'])
  assert.equal(decideC.code, 0, decideC.stderr)
  const decideCJson = parseJsonOutput(decideC)
  assert.equal(decideCJson.branchId, `br-${forkJson.operationId}-3`)
  await waitForOperation(api, decideCJson.operationId)

  const verify = await runCli(env, ['verify', 'payments', '--json'])
  assert.equal(verify.code, 0, verify.stderr)
  const verifyJson = parseJsonOutput(verify)
  assert.equal(verifyJson.consistent, true)
  assert.equal(verifyJson.phase, 'ready')
  assert.deepEqual(verifyJson.checkpoint, { epoch: 1, status: 'ready' })
  assert.equal(verifyJson.branches.length, 3)
  for (const branch of verifyJson.branches) {
    assert.equal(branch.state, 'decided')
    assert.equal(branch.matchedProofMatchesSource, true)
  }
  assert.deepEqual(
    verifyJson.branches.map(branch => [branch.decision, branch.finalObserver]),
    [['commit', 900], ['rollback', 1000], ['extra', 700]],
  )

  const report = await runCli(env, ['report', 'payments', '--json'])
  assert.equal(report.code, 0, report.stderr)
  const reportJson = parseJsonOutput(report)
  assert.equal(reportJson.redacted, true)
  assert.equal(reportJson.run.id, 'payments')

  const reconcile = await runCli(env, ['reconcile', 'payments', '--json'])
  assert.equal(reconcile.code, 0, reconcile.stderr)
  const reconcileJson = parseJsonOutput(reconcile)
  assert.equal(typeof reconcileJson.operationId, 'string')
  await waitForOperation(api, reconcileJson.operationId)

  const destroy = await runCli(env, ['destroy', 'payments', '--confirm', 'payments', '--json'])
  assert.equal(destroy.code, 0, destroy.stderr)
  const destroyJson = parseJsonOutput(destroy)
  assert.equal(typeof destroyJson.operationId, 'string')
  await waitForOperation(api, destroyJson.operationId)

  // Non-JSON output is concise human-readable text.
  const humanInspect = await runCli(env, ['inspect', 'payments'])
  assert.equal(humanInspect.code, 0, humanInspect.stderr)
  assert.match(humanInspect.stdout, /run payments phase ready revision 7/)
})

test('stale revision exits 4 and does not dispatch a new operation', async (t) => {
  const { api, store, env } = await startTestServer(t)
  const init = await runCli(env, ['init', 'payments', '--debit', '100', '--json'])
  assert.equal(init.code, 0)
  const capture = await runCli(env, ['capture', 'payments', '--name', 'before-commit', '--json'])
  assert.equal(capture.code, 0, capture.stderr)
  await waitForOperation(api, parseJsonOutput(capture).operationId)

  const before = store.snapshot('payments')
  const operationsBefore = before.operations.length
  assert.equal(before.run.revision, 1)

  const stale = await runCli(env, [
    'capture', 'payments', '--name', 'stale', '--expected-revision', '0', '--json',
  ])
  assert.equal(stale.code, 4)
  const errorJson = JSON.parse(stale.stderr)
  assert.equal(errorJson.ok, false)
  assert.equal(errorJson.code, 'revision-conflict')
  assert.match(errorJson.error, /expected revision 0/)

  const after = store.snapshot('payments')
  assert.equal(after.run.revision, before.run.revision)
  assert.equal(after.operations.length, operationsBefore)
})

test('usage, auth, not-found and network errors map to documented exit codes', async (t) => {
  const { api, store, env } = await startTestServer(t)
  const init = await runCli(env, ['init', 'payments', '--debit', '100'])
  assert.equal(init.code, 0, init.stderr)

  const unknownCommand = await runCli(env, ['frobnicate', '--json'])
  assert.equal(unknownCommand.code, 2)
  assert.equal(JSON.parse(unknownCommand.stderr).code, 'usage')

  const unknownFlag = await runCli(env, ['inspect', 'payments', '--nope'])
  assert.equal(unknownFlag.code, 2)

  const missingName = await runCli(env, ['capture', 'payments', '--json'])
  assert.equal(missingName.code, 2)

  const missingDebit = await runCli(env, ['init', 'other', '--json'])
  assert.equal(missingDebit.code, 2)

  const badDebit = await runCli(env, ['init', 'other', '--debit', '801', '--json'])
  assert.equal(badDebit.code, 2)

  const badDecision = await runCli(env, ['decide', 'A', 'explode', '--run', 'payments'])
  assert.equal(badDecision.code, 2)

  const badCopies = await runCli(env, ['fork', 'before-commit', '--copies', '4', '--run', 'payments'])
  assert.equal(badCopies.code, 2)

  // Destroy confirmation mismatch fails before any API request.
  let calls = 0
  const countingFetch = (...args) => {
    calls += 1
    return fetch(...args)
  }
  const mismatch = await runCli(
    env,
    ['destroy', 'payments', '--confirm', 'wrong', '--json'],
    { fetch: countingFetch },
  )
  assert.equal(mismatch.code, 2)
  assert.equal(calls, 0)
  const missingConfirm = await runCli(
    env,
    ['destroy', 'payments', '--json'],
    { fetch: countingFetch },
  )
  assert.equal(missingConfirm.code, 2)
  assert.equal(calls, 0)
  assert.equal(store.snapshot('payments').operations.length, 0)

  const unknownRun = await runCli(env, ['inspect', 'ghost', '--json'])
  assert.equal(unknownRun.code, 5)
  assert.equal(JSON.parse(unknownRun.stderr).code, 'not-found')

  const wrongSecret = await runCli(
    { ...env, FISSION_SECRET: 'wrong-secret' },
    ['inspect', 'payments', '--json'],
  )
  assert.equal(wrongSecret.code, 3)
  assert.equal(JSON.parse(wrongSecret.stderr).code, 'unauthorized')

  const badNetwork = await runCli(
    { ...env, FISSION_URL: 'http://127.0.0.1:1' },
    ['inspect', 'payments', '--json'],
  )
  assert.equal(badNetwork.code, 3)
  assert.equal(JSON.parse(badNetwork.stderr).code, 'network')

  assert.equal(api.port > 0, true)
})

test('verify exits 1 when a branch is quarantined', async (t) => {
  const { store, env } = await startTestServer(t)
  const init = await runCli(env, ['init', 'payments', '--debit', '100', '--json'])
  assert.equal(init.code, 0, init.stderr)
  store.saveBranch({ branchId: 'br-quarantined', runId: 'payments', state: 'quarantined' })

  const verify = await runCli(env, ['verify', 'payments', '--json'])
  assert.equal(verify.code, 1)
  const json = parseJsonOutput(verify)
  assert.equal(json.consistent, false)
  assert.equal(json.branches[0].state, 'quarantined')
})

test('report contains no ticket or secret', async (t) => {
  const { store, env } = await startTestServer(t)
  const init = await runCli(env, ['init', 'payments', '--debit', '100', '--json'])
  assert.equal(init.code, 0, init.stderr)
  store.appendEvent('payments', 'test.planted', {
    ticket: 'tkt-planted-123',
    relay: 'ticket-value',
    note: `leaked ${SECRET}`,
  })

  const report = await runCli(env, ['report', 'payments', '--json'])
  assert.equal(report.code, 0, report.stderr)
  assert.ok(report.stdout.includes('[redacted]'))
  assert.ok(!report.stdout.includes('tkt-planted-123'))
  assert.ok(!report.stdout.includes(SECRET))
  const json = parseJsonOutput(report)
  const planted = json.events.find(event => event.type === 'test.planted')
  assert.equal(planted.data.ticket, '[redacted]')
  assert.equal(planted.data.note, 'leaked [redacted]')
  assert.equal(planted.data.relay, 'ticket-value')
})

test('child process: --help exits 0 and a stale revision exits nonzero', async (t) => {
  const { api, env } = await startTestServer(t)

  const help = spawnSync(process.execPath, [CLI_PATH, '--help'], {
    cwd: REPO_ROOT,
    encoding: 'utf8',
  })
  assert.equal(help.status, 0)
  assert.match(help.stdout, /Usage: fission/)
  assert.match(help.stdout, /Exit codes:/)
  assert.match(help.stdout, /init <runId>/)

  const init = await runCli(env, ['init', 'payments', '--debit', '100', '--json'])
  assert.equal(init.code, 0, init.stderr)
  const capture = await runCli(env, ['capture', 'payments', '--name', 'before-commit', '--json'])
  assert.equal(capture.code, 0, capture.stderr)
  await waitForOperation(api, parseJsonOutput(capture).operationId)

  const child = await new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, [
      CLI_PATH, 'capture', 'payments', '--name', 'child-stale',
      '--expected-revision', '0', '--json',
    ], {
      cwd: REPO_ROOT,
      env: { ...process.env, FISSION_URL: env.FISSION_URL, FISSION_SECRET: env.FISSION_SECRET },
    })
    let stdout = ''
    let stderr = ''
    proc.stdout.on('data', chunk => { stdout += chunk })
    proc.stderr.on('data', chunk => { stderr += chunk })
    proc.on('error', reject)
    proc.on('close', code => resolve({ code, stdout, stderr }))
  })
  assert.notEqual(child.code, 0)
  assert.equal(child.code, 4)
  assert.equal(JSON.parse(child.stderr).code, 'revision-conflict')
  assert.ok(!child.stderr.includes(SECRET))
  assert.ok(!child.stdout.includes(SECRET))
})
