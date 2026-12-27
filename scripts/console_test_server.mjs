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
    const proof = sampleProof(run.debit)
    const begun = store.beginCapture({
      runId,
      requestId,
      proof,
      topology: SAMPLE_TOPOLOGY,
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
    store.publishCheckpoint({
      runId,
      epoch,
      sourceProof: proof,
      receipts,
      mapping: SAMPLE_MAPPING,
      topology: SAMPLE_TOPOLOGY,
      requestId,
    })
    store.setOperationState(requestId, 'succeeded')
    return
  }

  if (type === 'fork') {
    store.setOperationState(requestId, 'running')
    const run = store.getRun(runId)
    const proof = sampleProof(run.debit)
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
  api = await createApiServer({ store, dispatch })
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
