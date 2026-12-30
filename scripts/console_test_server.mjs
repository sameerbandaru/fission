#!/usr/bin/env node
// Scripted, store-only coordinator used by scripts/test_console.py.
//
// Usage: node scripts/console_test_server.mjs --store <db path>
//          [--capture-delay-ms 600] [--decision-delay-ms 0]
//
// Run ids select scripted failure modes:
//   bad*      capture publishes non-reciprocal receipts
//   unknown*  decisions complete with an unknown outcome (lost reply)
//   mixed*    fork quarantines branch 2 (proof mismatch: nonce)
//   blocked*  capture and reconcile end blocked
//
// Prints exactly one JSON line to stdout: {"url":"http://127.0.0.1:<port>","secret":"<secret>"}
// Nothing else is written to stdout. The secret is never logged anywhere else.
// The process stays alive until stdin closes or SIGTERM/SIGINT arrives.

import { expectedContentionOutcome } from '../server/domain/contention.mjs'
import { openStore } from '../server/store/store.mjs'
import { createApiServer } from '../server/api/server.mjs'
import { expectedOutcomes } from '../server/domain/coordinator.mjs'

function parseArgs(argv) {
  const args = { store: null, captureDelayMs: 600, decisionDelayMs: 0 }
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]
    if (token === '--store') {
      args.store = argv[++i] ?? null
    } else if (token.startsWith('--store=')) {
      args.store = token.slice('--store='.length)
    } else if (token === '--capture-delay-ms') {
      args.captureDelayMs = Number(argv[++i])
    } else if (token.startsWith('--capture-delay-ms=')) {
      args.captureDelayMs = Number(token.slice('--capture-delay-ms='.length))
    } else if (token === '--decision-delay-ms') {
      args.decisionDelayMs = Number(argv[++i])
    } else if (token.startsWith('--decision-delay-ms=')) {
      args.decisionDelayMs = Number(token.slice('--decision-delay-ms='.length))
    } else {
      throw new Error(`unknown argument: ${token}`)
    }
  }
  if (typeof args.store !== 'string' || args.store.trim() === '') {
    throw new Error(
      'usage: node scripts/console_test_server.mjs --store <db path> [--capture-delay-ms 600] [--decision-delay-ms 0]',
    )
  }
  if (!Number.isFinite(args.captureDelayMs) || args.captureDelayMs < 0) {
    throw new Error('--capture-delay-ms must be a non-negative number')
  }
  if (!Number.isFinite(args.decisionDelayMs) || args.decisionDelayMs < 0) {
    throw new Error('--decision-delay-ms must be a non-negative number')
  }
  return args
}

const args = parseArgs(process.argv.slice(2))
const store = openStore(args.store)

const NONCE = 'a'.repeat(32)
const TEMP_UUID = '123e4567-e89b-42d3-a456-426614174000'
const SAMPLE_TOPOLOGY = {
  network: 'net_src',
  vms: { app: 'mch_app', db: 'mch_db' },
  disks: { app: 'dsk_app', db: 'dsk_db' },
  ip: '10.0.0.2',
}
const SAMPLE_MAPPING = {
  app: { point: 'pnt_app', sourceVm: 'mch_app', disk: 'dsk_app', of: 'mch_app' },
  db: { point: 'pnt_db', sourceVm: 'mch_db', disk: 'dsk_db', of: 'mch_db' },
}

function sampleProof(debit) {
  return {
    version: 1,
    appPid: 1,
    nonce: NONCE,
    backendPid: 2,
    xid: '123',
    tempUuid: TEMP_UUID,
    balance: 1000 - debit,
  }
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function epochFromCheckpointId(checkpointId) {
  if (typeof checkpointId !== 'string') return null
  const index = checkpointId.lastIndexOf(':')
  if (index === -1) return null
  const epoch = Number(checkpointId.slice(index + 1))
  return Number.isSafeInteger(epoch) && epoch > 0 ? epoch : null
}

function sampleContention() {
  return {
    blocker: { ...sampleProof(100), backendPid: 51, insideBalance: 900, queryState: 'done' },
    waiter: { ...sampleProof(300), backendPid: 52, xid: '752', queryState: 'running' },
    graph: { edges: [{ blocker: 51, waiter: 52 }] }, observerBalance: 1000,
  }
}

function sampleFramedContention(epoch = 1) {
  const digest = 'e'.repeat(64)
  const receipt = (role, sessionId, gen, sent, received, acked, undelivered, staged) => ({
    role, sessionId, phase: 'sealed', epoch, linkGeneration: gen, generation: gen,
    sentOffset: sent, receivedOffset: received, ackedOffset: acked,
    undelivered, staged, bytesFromLocal: 100, bytesToLocal: 94,
    releaseCount: 0, releasedReadyT: 0, duplicatesSuppressed: 0,
  })
  const held = { seq: 3, length: 6, digest }
  return {
    version: 2, transport: 'framed', transportVersion: 1, epoch,
    blocker: {
      ...sampleProof(100), sessionId: 'app-a', backendPid: 51, debitBalance: 900,
      readState: 'running', registeredReadHash: 'r'.repeat(64), insideBalance: 900,
    },
    waiter: {
      ...sampleProof(300), sessionId: 'app-b', backendPid: 52, xid: '752',
      queryState: 'running', registeredQueryHash: 'c'.repeat(64),
      registeredQueryAmount: 300, admissionClosed: true,
    },
    graph: {
      edges: [{ blocker: 51, waiter: 52 }],
      sessions: {
        51: { pid: 51, state: 'idle in transaction', waitEventType: 'Client', backendXid: '751', blockingPids: [] },
        52: { pid: 52, state: 'active', waitEventType: 'Lock', backendXid: '752', blockingPids: [51] },
      },
      summary: { edgeCount: 1, blockedPids: [52] },
    },
    observerBalance: 1000,
    heldFrame: { sessionId: 'app-a', ...held, messageType: 'Z', txState: 'T' },
    receipts: {
      transport: 'framed', transportVersion: 1, epoch,
      generations: { 'app-a': 1, 'app-b': 1 },
      endpoints: {
        'app-a': {
          app: receipt('app', 'app-a', 1, 10, 2, 10, [], held),
          db: receipt('db', 'app-a', 1, 3, 10, 2, [{ ...held }], null),
        },
        'app-b': {
          app: receipt('app', 'app-b', 1, 5, 5, 5, [], null),
          db: receipt('db', 'app-b', 1, 5, 5, 5, [], null),
        },
      },
    },
    delivery: { sessionId: 'app-b', messageType: 'S', frameSeq: 5 },
    errors: [],
  }
}

function sampleFramedReleased() {
  const proof = sampleFramedContention(1)
  proof.blocker.readState = 'done'
  proof.blocker.insideBalance = 900
  proof.heldFrame = null
  proof.receipts.generations = { 'app-a': 2, 'app-b': 2 }
  for (const sid of ['app-a', 'app-b']) {
    for (const role of ['app', 'db']) {
      const r = proof.receipts.endpoints[sid][role]
      r.linkGeneration = 2; r.generation = 2; r.phase = 'open'; r.epoch = 0
      r.undelivered = []; r.staged = null
    }
  }
  const a = proof.receipts.endpoints['app-a']
  a.app.receivedOffset = 3; a.app.bytesToLocal = 100; a.app.releaseCount = 1; a.app.releasedReadyT = 1
  a.db.ackedOffset = 3
  return { ...proof, released: true, readResult: 900, releaseCount: 1 }
}

async function dispatch(operation) {
  const { runId, requestId, payload } = operation
  const type = payload?.type
  // Record every dispatch before any delay or state change so tests can count
  // exactly how many times a branch or operation was dispatched.
  store.appendEvent(
    runId,
    'test.dispatched',
    { requestId, type, branchId: operation.payload?.branchId ?? null },
    { operationId: requestId },
  )

  if (type === 'capture') {
    store.setOperationState(requestId, 'running')
    await sleep(args.captureDelayMs)
    const run = store.getRun(runId)
    const framed = run.workload === 'contention' && run.transport === 'framed'
    const proof = framed ? sampleFramedContention(1)
      : (run.workload === 'contention' ? sampleContention() : sampleProof(run.debit))
    const framedTopology = {
      ...SAMPLE_TOPOLOGY, transport: 'framed', transportVersion: 1, proofVersion: 2,
      vms: { db: 'mch_db', 'app-a': 'mch_app_a', 'app-b': 'mch_app_b' },
      disks: { db: 'dsk_db', 'app-a': 'dsk_app_a', 'app-b': 'dsk_app_b' },
      sessions: [{ id: 'app-a', appId: 'app-a', dbId: 'db' }, { id: 'app-b', appId: 'app-b', dbId: 'db' }],
    }
    const begun = store.beginCapture({
      runId,
      requestId,
      proof,
      topology: framed ? framedTopology : SAMPLE_TOPOLOGY,
    })
    const epoch = begun.epoch
    // Runs whose id starts with "blocked" abort the capture as blocked so the
    // console's recovery flow can be exercised.
    if (runId.startsWith('blocked')) {
      store.abortCapture({
        runId,
        epoch,
        status: 'blocked',
        reason: 'simulated capture block',
        resumed: false,
      })
      store.setOperationState(requestId, 'blocked', { error: 'simulated capture block' })
      return
    }
    // Runs whose id starts with "bad" publish non-reciprocal receipts so the
    // console's fork gate can be exercised against an inconsistent capture.
    const receipts = runId.startsWith('bad')
      ? {
          app: { role: 'app', epoch, generation: 1, sent: 5, received: 6 },
          db: { role: 'db', epoch, generation: 1, sent: 5, received: 5 },
        }
      : {
          app: { role: 'app', epoch, generation: 1, sent: 5, received: 5 },
          db: { role: 'db', epoch, generation: 1, sent: 5, received: 5 },
        }
    let publishedReceipts = receipts
    let publishedMapping = SAMPLE_MAPPING
    let publishedTopology = SAMPLE_TOPOLOGY
    if (framed) {
      publishedReceipts = proof.receipts
      publishedMapping = {
        db: { point: 'pnt_db', sourceVm: 'mch_db', disk: 'dsk_db', of: 'mch_db' },
        'app-a': { point: 'pnt_app_a', sourceVm: 'mch_app_a', disk: 'dsk_app_a', of: 'mch_app_a' },
        'app-b': { point: 'pnt_app_b', sourceVm: 'mch_app_b', disk: 'dsk_app_b', of: 'mch_app_b' },
      }
      publishedTopology = framedTopology
      store.appendEvent(runId, 'source.observer', { observer: 1000 })
      store.appendEvent(runId, 'source.resumed', {
        epoch, released: true, readResult: 900, proof: sampleFramedReleased(),
      })
    } else if (run.workload === 'contention') {
      const app = receipts.app
      const db = receipts.db
      receipts.app = { 'app-a': app, 'app-b': app }
      receipts.db = { 'app-a': db, 'app-b': db }
      receipts.generations = { 'app-a': 1, 'app-b': 1 }
      publishedMapping = { 'app-a': SAMPLE_MAPPING.app, 'app-b': SAMPLE_MAPPING.app, db: SAMPLE_MAPPING.db }
      store.appendEvent(runId, 'source.observer', { observer: 1000 })
    }
    store.publishCheckpoint({
      runId,
      epoch,
      sourceProof: proof,
      receipts: publishedReceipts,
      mapping: publishedMapping,
      topology: publishedTopology,
      requestId,
    })
    store.setOperationState(requestId, 'succeeded')
    return
  }

  if (type === 'fork') {
    store.setOperationState(requestId, 'running')
    const run = store.getRun(runId)
    const framed = run.workload === 'contention' && run.transport === 'framed'
    const proof = framed ? sampleFramedReleased()
      : (run.workload === 'contention' ? sampleContention() : sampleProof(run.debit))
    const epoch = epochFromCheckpointId(payload.checkpointId)
    let mapping = SAMPLE_MAPPING
    if (epoch !== null) {
      try {
        const checkpoint = store.checkpoint(runId, epoch)
        if (checkpoint.mapping && typeof checkpoint.mapping === 'object') mapping = checkpoint.mapping
      } catch {}
    }
    for (let i = 1; i <= payload.count; i += 1) {
      const branchId = `br-${requestId}-${i}`
      // Runs whose id starts with "mixed" quarantine the second branch with a
      // missing matched proof while keeping verified siblings decidable.
      if (runId.startsWith('mixed') && i === 2) {
        store.saveBranch({
          branchId,
          runId,
          checkpointId: payload.checkpointId,
          networkId: `net_child_${i}`,
          mapping: null,
          matchedProof: null,
          state: 'quarantined',
        })
        store.appendEvent(runId, 'branch.quarantined', {
          branchId,
          reason: 'proof mismatch: nonce',
          mismatches: ['nonce'],
        })
        continue
      }
      store.saveBranch({
        branchId,
        runId,
        checkpointId: payload.checkpointId,
        networkId: `net_child_${i}`,
        mapping,
        matchedProof: proof,
        state: 'verified',
      })
      store.appendEvent(
        runId,
        'branch.verified',
        {
          branchId,
          checkpointId: payload.checkpointId,
          network: `net_child_${i}`,
          vms: mapping.vms,
          disks: mapping.disks,
          points: mapping.points,
        },
        { operationId: requestId },
      )
    }
    store.setOperationState(requestId, 'succeeded')
    return
  }

  if (type === 'decision') {
    store.setOperationState(requestId, 'running')
    await sleep(args.decisionDelayMs)
    const run = store.getRun(runId)
    if (run.workload === 'contention') {
      const { branchId, decision: ending } = payload
      const { steps } = store.reserveEnding(branchId, { ending })
      for (const step of steps) {
        store.beginStep(branchId, step.stepIndex, { intent: step.intent })
        store.completeStep(branchId, step.stepIndex, { receipt: { acknowledged: true } })
      }
      store.completeDecision(branchId, { state: 'decided', receipt: { ending },
        finalObserver: expectedContentionOutcome(ending) })
      store.setOperationState(requestId, 'succeeded')
      return
    }
    if (runId.startsWith('unknown')) {
      store.beginDecision(payload.branchId, { decision: payload.decision })
      store.completeDecision(payload.branchId, {
        state: 'unknown',
        reason: 'simulated lost reply',
      })
      store.setOperationState(requestId, 'unknown', { error: 'simulated lost reply' })
      return
    }
    store.beginDecision(payload.branchId, { decision: payload.decision })
    store.completeDecision(payload.branchId, {
      state: 'decided',
      receipt: { acknowledged: true },
      finalObserver: expectedOutcomes(run.debit).outcomes[payload.decision],
    })
    store.setOperationState(requestId, 'succeeded')
    return
  }

  if (type === 'reconcile') {
    if (runId.startsWith('blocked')) {
      store.setOperationState(requestId, 'blocked', { error: 'simulated unresolved resource' })
    } else {
      store.setOperationState(requestId, 'succeeded')
    }
    return
  }

  if (type === 'destroy') {
    store.setOperationState(requestId, 'succeeded')
    return
  }

  throw new Error(`unsupported operation type: ${String(type)}`)
}

let api = null
let shuttingDown = false

async function shutdown(code = 0) {
  if (shuttingDown) return
  shuttingDown = true
  try {
    if (api !== null) await api.close()
  } catch {}
  try {
    store.close()
  } catch {}
  process.exit(code)
}

try {
  api = await createApiServer({ store, dispatch, evidenceSource: 'simulated' })
  process.stdout.write(`${JSON.stringify({ url: api.url, secret: api.secret })}\n`)
} catch (error) {
  // Never print the secret; this only reports a startup failure.
  process.stderr.write(`console_test_server: ${error instanceof Error ? error.message : String(error)}\n`)
  try {
    store.close()
  } catch {}
  process.exit(1)
}

process.stdin.resume()
process.stdin.on('end', () => { shutdown(0) })
process.stdin.on('close', () => { shutdown(0) })
process.stdin.on('error', () => { shutdown(0) })
process.on('SIGTERM', () => { shutdown(0) })
process.on('SIGINT', () => { shutdown(0) })
