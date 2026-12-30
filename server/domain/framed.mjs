// F88: Pure validation for the opt-in framed contention transport and proof.
export const FRAMED_TRANSPORT_VERSION = 1
export const FRAMED_PROOF_VERSION = 2
export const FRAMED_SESSIONS = ['app-a', 'app-b']

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function nonNegInt(value) {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0
}

function positiveInt(value) {
  return typeof value === 'number' && Number.isInteger(value) && value > 0
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0
}

function sameArray(a, b) {
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
    a.every((item, index) => item === b[index])
}

function validateReceipt(label, receipt, { role, sessionId, epoch, generation, phases }, errors) {
  if (!isPlainObject(receipt)) {
    errors.push(`${label} receipt missing`)
    return null
  }
  if (receipt.role !== role) errors.push(`${label} role is ${String(receipt.role)}, expected ${role}`)
  if (receipt.sessionId !== sessionId) {
    errors.push(`${label} sessionId is ${String(receipt.sessionId)}, expected ${sessionId}`)
  }
  if (!phases.includes(receipt.phase)) {
    errors.push(`${label} phase is ${String(receipt.phase)}, expected one of ${phases.join('/')}`)
  }
  if (receipt.epoch !== epoch) {
    errors.push(`${label} epoch is ${String(receipt.epoch)}, expected ${epoch}`)
  }
  const gen = receipt.linkGeneration ?? receipt.generation
  if (gen !== generation) {
    errors.push(`${label} generation is ${String(gen)}, expected ${generation}`)
  }
  for (const field of ['sentOffset', 'receivedOffset', 'ackedOffset']) {
    if (!nonNegInt(receipt[field])) errors.push(`${label}.${field} must be a non-negative integer`)
  }
  if (!Array.isArray(receipt.undelivered)) errors.push(`${label}.undelivered must be an array`)
  if (!nonNegInt(receipt.bytesFromLocal) || !nonNegInt(receipt.bytesToLocal)) {
    errors.push(`${label} byte counters missing`)
  }
  return receipt
}

export function verifyFramedReceipts(receipts, options = {}) {
  const errors = []
  const heldSession = options.heldSession ?? 'app-a'
  const phases = options.phases ?? ['open', 'armed', 'sealed']
  if (!isPlainObject(receipts)) return { ok: false, errors: ['receipts missing'] }
  if (receipts.transport !== 'framed') errors.push('receipts transport must be framed')
  if (receipts.transportVersion !== FRAMED_TRANSPORT_VERSION) {
    errors.push('receipts transportVersion mismatch')
  }
  const epoch = options.epoch ?? receipts.epoch
  if (!nonNegInt(epoch)) errors.push('receipt epoch must be a non-negative integer')
  if (receipts.epoch !== epoch) errors.push('receipts epoch mismatch')
  const generations = options.generations ?? receipts.generations
  if (!isPlainObject(generations)) return { ok: false, errors: [...errors, 'generations missing'] }
  const endpoints = receipts.endpoints
  if (!isPlainObject(endpoints)) return { ok: false, errors: [...errors, 'receipt endpoints missing'] }
  if (!sameArray(Object.keys(endpoints).sort(), [...FRAMED_SESSIONS].sort())) {
    errors.push('receipt endpoints must cover exactly app-a and app-b')
  }
  const summary = { epoch, generations: { ...generations }, heldSession, directions: {} }
  for (const sid of FRAMED_SESSIONS) {
    const pair = endpoints[sid]
    if (!isPlainObject(pair)) {
      errors.push(`endpoint pair ${sid} missing`)
      continue
    }
    const generation = generations[sid]
    if (!positiveInt(generation)) {
      errors.push(`generation for ${sid} must be a positive integer`)
      continue
    }
    const app = validateReceipt(`${sid}.app`, pair.app, {
      role: 'app', sessionId: sid, epoch, generation, phases,
    }, errors)
    const db = validateReceipt(`${sid}.db`, pair.db, {
      role: 'db', sessionId: sid, epoch, generation, phases,
    }, errors)
    if (!app || !db) continue
    // app -> db direction
    const a2d = {
      S: app.sentOffset, D: db.receivedOffset, K: app.ackedOffset,
    }
    if (!(a2d.K <= a2d.D && a2d.D <= a2d.S)) {
      errors.push(`${sid} app->db violates K<=D<=S (${a2d.K}/${a2d.D}/${a2d.S})`)
    }
    if (!(a2d.K === a2d.D && a2d.D === a2d.S)) {
      errors.push(`${sid} app->db must have K=D=S at cut`)
    }
    if (app.undelivered.length !== 0) errors.push(`${sid} app->db sender has retained frames`)
    if (db.staged !== null && db.staged !== undefined) errors.push(`${sid} app->db receiver has staged frame`)
    // db -> app direction
    const d2a = {
      S: db.sentOffset, D: app.receivedOffset, K: db.ackedOffset,
    }
    if (!(d2a.K <= d2a.D && d2a.D <= d2a.S)) {
      errors.push(`${sid} db->app violates K<=D<=S (${d2a.K}/${d2a.D}/${d2a.S})`)
    }
    summary.directions[`${sid}:app->db`] = a2d
    summary.directions[`${sid}:db->app`] = d2a
    if (sid === heldSession) {
      if (!(d2a.K === d2a.D && d2a.S === d2a.D + 1)) {
        errors.push(`${sid} db->app must have K=D=S-1 with one held frame`)
      }
      if (db.undelivered.length !== 1) {
        errors.push(`${sid} db->app sender must retain exactly one frame`)
      } else {
        const sent = db.undelivered[0]
        if (sent.seq !== d2a.S) errors.push(`${sid} retained frame seq mismatch`)
        if (!isPlainObject(app.staged)) {
          errors.push(`${sid} receiver has no staged copy`)
        } else {
          if (app.staged.seq !== sent.seq) errors.push(`${sid} staged seq does not match sender`)
          if (app.staged.length !== sent.length) errors.push(`${sid} staged length does not match sender`)
          if (app.staged.digest !== sent.digest) errors.push(`${sid} staged digest does not match sender`)
          const byteGap = db.bytesFromLocal - app.bytesToLocal
          if (byteGap !== sent.length) {
            errors.push(`${sid} byte gap ${byteGap} does not match held frame length ${sent.length}`)
          }
          summary.heldFrame = {
            sessionId: sid, seq: app.staged.seq, length: app.staged.length, digest: app.staged.digest,
          }
        }
      }
    } else {
      if (!(d2a.K === d2a.D && d2a.D === d2a.S)) {
        errors.push(`${sid} db->app must have K=D=S at cut`)
      }
      if (db.undelivered.length !== 0) errors.push(`${sid} db->app sender has retained frames`)
      if (app.staged !== null && app.staged !== undefined) {
        errors.push(`${sid} db->app receiver has a staged frame`)
      }
    }
  }
  return { ok: errors.length === 0, errors, summary }
}

function validateFramedCore(proof, expected, errors) {
  if (!isPlainObject(proof)) {
    errors.push('proof must be an object')
    return false
  }
  if (proof.version !== FRAMED_PROOF_VERSION) errors.push('proof.version must be 2')
  if (proof.transport !== 'framed') errors.push('proof.transport must be framed')
  if (proof.transportVersion !== FRAMED_TRANSPORT_VERSION) errors.push('proof.transportVersion mismatch')
  const blocker = proof.blocker
  const waiter = proof.waiter
  if (!isPlainObject(blocker) || !isPlainObject(waiter)) {
    errors.push('blocker or waiter missing')
    return false
  }
  if (blocker.sessionId !== 'app-a' || waiter.sessionId !== 'app-b') {
    errors.push('blocker/waiter session ids mismatch')
  }
  if (blocker.debitBalance !== 900) errors.push('blocker debit proof must be 900')
  if (waiter.queryState !== 'running') errors.push('waiter query is not running')
  if (waiter.admissionClosed !== true) errors.push('waiter admission is not closed')
  if (waiter.registeredQueryAmount !== 300) errors.push('waiter registered amount must be 300')
  if (!nonEmptyString(blocker.registeredReadHash)) errors.push('registered read hash missing')
  if (!nonEmptyString(waiter.registeredQueryHash)) errors.push('registered query hash missing')
  for (const [label, session, fields] of [
    ['blocker', blocker, ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']],
    ['waiter', waiter, ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid']],
  ]) {
    for (const field of fields) {
      if (!nonEmptyString(String(session[field] ?? ''))) errors.push(`${label}.${field} missing`)
    }
  }
  const pairs = [
    ['blockerBackendPid', blocker.backendPid], ['waiterBackendPid', waiter.backendPid],
    ['blockerXid', blocker.xid], ['waiterXid', waiter.xid],
    ['blockerAppPid', blocker.appPid], ['waiterAppPid', waiter.appPid],
    ['blockerNonce', blocker.nonce], ['waiterNonce', waiter.nonce],
    ['blockerTempUuid', blocker.tempUuid], ['waiterTempUuid', waiter.tempUuid],
    ['registeredReadHash', blocker.registeredReadHash],
    ['registeredQueryHash', waiter.registeredQueryHash],
  ]
  for (const [key, value] of pairs) {
    if (expected[key] !== undefined && expected[key] !== value) {
      errors.push(`${key} mismatch: expected ${String(expected[key])}, got ${String(value)}`)
    }
  }
  if (proof.observerBalance !== 1000) errors.push('observer balance must be 1000')
  const graph = proof.graph
  if (!isPlainObject(graph)) {
    errors.push('graph missing')
  } else {
    const edge = { blocker: blocker.backendPid, waiter: waiter.backendPid }
    if (!Array.isArray(graph.edges) || graph.edges.length !== 1 ||
      !isPlainObject(graph.edges[0]) || graph.edges[0].blocker !== edge.blocker ||
      graph.edges[0].waiter !== edge.waiter) {
      errors.push('lock graph edges do not match the expected wait edge')
    }
    if (!isPlainObject(graph.summary) || graph.summary.edgeCount !== 1 ||
      !sameArray(graph.summary.blockedPids, [waiter.backendPid])) {
      errors.push('lock graph summary does not show exactly one blocked waiter')
    }
    const b = isPlainObject(graph.sessions) ? graph.sessions[String(blocker.backendPid)] : null
    const w = isPlainObject(graph.sessions) ? graph.sessions[String(waiter.backendPid)] : null
    if (!isPlainObject(b) || b.state !== 'idle in transaction' ||
      b.backendXid !== String(blocker.xid) || (Array.isArray(b.blockingPids) && b.blockingPids.length !== 0)) {
      errors.push('blocker lock-graph state is invalid')
    }
    if (!isPlainObject(w) || w.state !== 'active' || w.waitEventType !== 'Lock' ||
      w.backendXid !== String(waiter.xid) || !sameArray(w.blockingPids, [blocker.backendPid])) {
      errors.push('waiter lock-graph state is invalid')
    }
  }
  const identities = proof.identities
  if (!isPlainObject(identities) || !isPlainObject(identities.blocker) ||
    !isPlainObject(identities.waiter)) {
    errors.push('identities missing')
  } else {
    if (identities.waiter.queryHash !== waiter.registeredQueryHash) {
      errors.push('waiter query hash does not match lock graph')
    }
    if (identities.blocker.backendPid !== blocker.backendPid ||
      identities.blocker.backendXid !== String(blocker.xid)) {
      errors.push('blocker identity mismatch')
    }
    if (identities.waiter.backendPid !== waiter.backendPid ||
      identities.waiter?.backendXid !== String(waiter.xid)) {
      errors.push('waiter identity mismatch')
    }
  }
  const extra = proof.extraWriters
  if (!isPlainObject(extra) || extra.clean !== true ||
    !Array.isArray(extra.sessions) || extra.sessions.length !== 0 ||
    !Array.isArray(extra.locks) || extra.locks.length !== 0) {
    errors.push('extra database clients or conflicting locks detected')
  }
  if (proof.delivery !== undefined && proof.delivery !== null) {
    if (!isPlainObject(proof.delivery) || proof.delivery.sessionId !== 'app-b' ||
      !nonNegInt(proof.delivery.frameSeq)) {
      errors.push('waiter delivery marker is invalid')
    }
  }
  if (Array.isArray(proof.errors) && proof.errors.length > 0) {
    errors.push(...proof.errors.map(message => `guest: ${String(message)}`))
  }
  return true
}

export function verifyFramedCutProof(proof, expected = {}) {
  const errors = []
  if (!validateFramedCore(proof, expected, errors)) return { ok: false, errors }
  if (proof.blocker.readState !== 'running') {
    errors.push('blocker registered read is not outstanding')
  }
  const receipts = verifyFramedReceipts(proof.receipts, {
    epoch: expected.epoch ?? proof.receipts?.epoch,
    generations: expected.generations ?? proof.receipts?.generations,
    phases: expected.phases ?? ['open', 'armed', 'sealed'],
  })
  errors.push(...receipts.errors)
  const held = proof.heldFrame
  if (!isPlainObject(held)) {
    errors.push('heldFrame missing')
  } else if (isPlainObject(receipts.summary?.heldFrame)) {
    const h = receipts.summary.heldFrame
    if (held.seq !== h.seq || held.length !== h.length || held.digest !== h.digest ||
      held.sessionId !== h.sessionId) {
      errors.push('heldFrame does not match the staged receipt')
    }
    if (held.messageType !== 'Z' || held.txState !== 'T') {
      errors.push('heldFrame must be ReadyForQuery(T)')
    }
  }
  return { ok: errors.length === 0, errors, receipts: receipts.summary }
}

export function compareFramedCutStates(before, after) {
  const mismatches = []
  for (const [label, key, fields] of [
    ['blocker', 'blocker', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'debitBalance',
      'registeredReadHash']],
    ['waiter', 'waiter', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid',
      'registeredQueryHash', 'registeredQueryAmount']],
  ]) {
    const a = isPlainObject(before?.[key]) ? before[key] : {}
    const b = isPlainObject(after?.[key]) ? after[key] : {}
    for (const field of fields) {
      if (a[field] !== b[field]) {
        mismatches.push(`${label}.${field} changed: ${String(a[field])} -> ${String(b[field])}`)
      }
    }
  }
  for (const field of ['seq', 'length', 'digest', 'sessionId']) {
    if (before?.heldFrame?.[field] !== after?.heldFrame?.[field]) {
      mismatches.push(`heldFrame.${field} changed`)
    }
  }
  if (before?.observerBalance !== after?.observerBalance) mismatches.push('observer balance changed')
  const eb = before?.expectedEdge
  const ea = after?.expectedEdge
  if (!isPlainObject(eb) || !isPlainObject(ea) || eb.blocker !== ea.blocker || eb.waiter !== ea.waiter) {
    mismatches.push('expected wait edge changed')
  }
  return { match: mismatches.length === 0, mismatches }
}

export function verifyFramedReleasedState(state, expected = {}) {
  const errors = []
  if (!isPlainObject(state)) return { ok: false, errors: ['released state missing'] }
  if (!isPlainObject(state.proof)) return { ok: false, errors: ['released proof missing'] }
  const proof = state.proof
  if (!validateFramedCore(proof, expected, errors)) return { ok: false, errors }
  if (proof.blocker.readState !== 'done') errors.push('blocker registered read did not complete')
  if (state.readResult !== 900) errors.push('registered read result must be 900')
  if (state.observerBalance !== 1000) errors.push('observer must remain 1000')
  if (proof.heldFrame !== null && proof.heldFrame !== undefined) {
    errors.push('released proof must not retain a heldFrame')
  }
  const receipts = state.receipts
  if (!isPlainObject(receipts)) {
    errors.push('released receipts missing')
  } else {
    if (receipts.transport !== 'framed' || receipts.transportVersion !== FRAMED_TRANSPORT_VERSION) {
      errors.push('released receipt transport version mismatch')
    }
    if (!nonNegInt(receipts.epoch)) {
      errors.push('released receipts epoch missing')
    } else if (expected.epoch !== undefined && receipts.epoch !== expected.epoch) {
      errors.push(`released receipts epoch ${String(receipts.epoch)} != expected ${String(expected.epoch)}`)
    }
    const epochs = new Set()
    for (const sid of FRAMED_SESSIONS) {
      const pair = receipts.endpoints?.[sid]
      if (!isPlainObject(pair) || !isPlainObject(pair.app) || !isPlainObject(pair.db)) {
        errors.push(`released receipts missing ${sid}`)
        continue
      }
      const gen = receipts.generations?.[sid]
      if (!positiveInt(gen)) errors.push(`released receipts missing generation for ${sid}`)
      const app = pair.app
      const db = pair.db
      for (const [role, receipt] of [['app', app], ['db', db]]) {
        if (!isPlainObject(receipt)) {
          errors.push(`${sid}.${role} released receipt missing`)
          continue
        }
        if (receipt.role !== role || receipt.sessionId !== sid ||
          (receipt.linkGeneration ?? receipt.generation) !== gen) {
          errors.push(`${sid}.${role} released receipt identity mismatch`)
        }
        if (receipt.phase !== 'open') errors.push(`${sid}.${role} released receipt is not open`)
        if (!nonNegInt(receipt.epoch)) errors.push(`${sid}.${role} released epoch missing`)
        else epochs.add(receipt.epoch)
        for (const field of ['sentOffset', 'receivedOffset', 'ackedOffset']) {
          if (!nonNegInt(receipt[field])) errors.push(`${sid}.${role}.${field} invalid`)
        }
        if (!Array.isArray(receipt.undelivered)) errors.push(`${sid}.${role}.undelivered missing`)
        if (receipt.staged !== null && receipt.staged !== undefined) {
          errors.push(`${sid}.${role} still has staged frame`)
        }
        if (Array.isArray(receipt.undelivered) && receipt.undelivered.length !== 0) {
          errors.push(`${sid}.${role} still retains frames`)
        }
        const expectedRelease = sid === 'app-a' && role === 'app' ? 1 : 0
        if (receipt.releaseCount !== expectedRelease) {
          errors.push(sid === 'app-a' && role === 'app'
            ? `held frame must be released exactly once (releaseCount=${String(receipt.releaseCount)})`
            : `${sid}.${role} releaseCount must be ${expectedRelease}`)
        }
        const expectedReady = sid === 'app-a' && role === 'app' ? 1 : 0
        if (receipt.releasedReadyT !== expectedReady) {
          errors.push(sid === 'app-a' && role === 'app'
            ? `held frame must be released exactly once (releasedReadyT=${String(receipt.releasedReadyT)})`
            : `${sid}.${role} releasedReadyT must be ${expectedReady}`)
        }
      }
      if (!isPlainObject(app) || !isPlainObject(db)) continue
      if (app.sentOffset !== db.receivedOffset || app.ackedOffset !== app.sentOffset) {
        errors.push(`${sid} app->db offsets not aligned after release`)
      }
      if (db.sentOffset !== app.receivedOffset || db.ackedOffset !== db.sentOffset) {
        errors.push(`${sid} db->app offsets not aligned after release`)
      }
    }
    if (epochs.size > 1) errors.push('released receipts have inconsistent epochs')
    if (nonNegInt(receipts.epoch) && epochs.size === 1 && !epochs.has(receipts.epoch)) {
      errors.push('released receipt epochs do not match receipts.epoch')
    }
  }
  return { ok: errors.length === 0, errors }
}

export function sanitizeFramedProof(proof) {
  const copy = JSON.parse(JSON.stringify(proof))
  if (isPlainObject(copy.graph) && isPlainObject(copy.graph.sessions)) {
    for (const session of Object.values(copy.graph.sessions)) {
      if (isPlainObject(session)) delete session.query
    }
  }
  return copy
}

export function compareFramedOffsets(before, after) {
  const mismatches = []
  const a = before?.endpoints
  const b = after?.endpoints
  if (!isPlainObject(a) || !isPlainObject(b)) return { match: false, mismatches: ['receipts missing'] }
  for (const sid of FRAMED_SESSIONS) {
    for (const role of ['app', 'db']) {
      const x = a[sid]?.[role]
      const y = b[sid]?.[role]
      if (!isPlainObject(x) || !isPlainObject(y)) {
        mismatches.push(`${sid}.${role} receipt missing`)
        continue
      }
      for (const field of ['sentOffset', 'receivedOffset', 'ackedOffset', 'bytesFromLocal', 'bytesToLocal']) {
        if (x[field] !== y[field]) mismatches.push(`${sid}.${role}.${field} changed`)
      }
      if (JSON.stringify(x.undelivered) !== JSON.stringify(y.undelivered)) {
        mismatches.push(`${sid}.${role}.undelivered changed`)
      }
      if (JSON.stringify(x.staged) !== JSON.stringify(y.staged)) {
        mismatches.push(`${sid}.${role}.staged changed`)
      }
    }
  }
  return { match: mismatches.length === 0, mismatches }
}

export function compareFramedReleased(before, released) {
  const mismatches = []
  const after = released?.proof
  if (!isPlainObject(before) || !isPlainObject(after)) {
    return { match: false, mismatches: ['proof missing'] }
  }
  for (const [label, key, fields] of [
    ['blocker', 'blocker', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'debitBalance',
      'registeredReadHash']],
    ['waiter', 'waiter', ['appPid', 'nonce', 'backendPid', 'xid', 'tempUuid',
      'registeredQueryHash', 'registeredQueryAmount']],
  ]) {
    for (const field of fields) {
      if (before[key]?.[field] !== after[key]?.[field]) {
        mismatches.push(`${label}.${field} changed`)
      }
    }
  }
  if (before.observerBalance !== after.observerBalance) mismatches.push('observer balance changed')
  if (!isPlainObject(before.expectedEdge) || !isPlainObject(after.expectedEdge) ||
    before.expectedEdge.blocker !== after.expectedEdge.blocker ||
    before.expectedEdge.waiter !== after.expectedEdge.waiter) {
    mismatches.push('expected wait edge changed')
  }
  return { match: mismatches.length === 0, mismatches }
}
