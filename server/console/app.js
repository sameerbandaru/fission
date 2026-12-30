/* FISSION coordinator console — vanilla JS, no build step.
 *
 * Every render reads the server snapshot. In-memory state only holds the
 * selected run id, the SSE cursor, connection/health flags and in-flight
 * button guards. The session secret is read once from the meta tag and sent
 * only in the X-Fission-Secret request header.
 */
(() => {
  'use strict'

  const DEFAULT_IMAGE_DIGEST = 'fission-guest'
  const DEFAULT_CLUSTER_ID = 'local'
  const DEFAULT_SOURCE = { app: 'source-app', db: 'source-db' }
  const OPENING_AMOUNT = 1000
  const RUN_STORAGE_KEY = 'fission.runId'
  const APPS = ['app-a', 'app-b']
  const isContention = snapshot => snapshot?.run?.workload === 'contention'
  const rolesFor = snapshot => isContention(snapshot) ? [...APPS, 'db'] : ['app', 'db']
  const endings = { 'a-commit-b-commit': 600, 'a-rollback-b-commit': 700, 'cancel-b-a-commit': 900 }
  const decisionsFor = snapshot => isContention(snapshot) ? Object.keys(endings) : DECISIONS
  const sourceReading = snapshot => snapshot?.events?.findLast(e => e.type === 'source.observer')?.data?.observer
  function lockFacts(proof) {
    const edge = proof?.graph?.edges?.[0]
    const facts = { 'Wait edge': edge ? `PID ${edge.blocker} blocks PID ${edge.waiter}` : null }
    for (const [id, session] of [['A', proof?.blocker], ['B', proof?.waiter]]) {
      for (const field of ['appPid', 'backendPid', 'xid', 'queryState', 'nonce', 'tempUuid']) {
        facts[id + ' · ' + field] = session?.[field]
      }
    }
    return facts
  }
  function syncWorkload() {
    const locked = $('workload').value === 'contention'
    $('lock-hint').hidden = !locked
    $('debit-label').textContent = locked ? 'A debit (fixed)' : 'Debit (1–800)'
    els.debit.disabled = locked
    if ($('transport')) {
      $('transport').disabled = !locked
      if (!locked) $('transport').value = 'relay'
    }
    if (locked) els.debit.value = '100'
  }
  const MAPPING_FIELDS = ['point', 'sourceVm', 'disk', 'of']
  const RECEIPT_FIELDS = ['epoch', 'generation', 'sent', 'received']
  const PROOF_FIELDS = ['version', 'appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance']
  const MATCHED_PROOF_FIELDS = ['nonce', 'appPid', 'backendPid', 'xid', 'tempUuid', 'balance']
  const DECISIONS = ['commit', 'rollback', 'extra']
  const MAX_RETRY_MS = 5000
  const INITIAL_RETRY_MS = 500

  const secretMeta = document.querySelector('meta[name="fission-secret"]')
  const secret = secretMeta ? secretMeta.getAttribute('content') || '' : ''

  const $ = id => document.getElementById(id)

  const els = {
    connectionStatus: $('connection-status'),
    apiBase: $('api-base'),
    globalError: $('global-error'),
    healthStatus: $('health-status'),
    pfRun: $('pf-run'),
    pfImage: $('pf-image'),
    pfCluster: $('pf-cluster'),
    pfDebit: $('pf-debit'),
    pfOpening: $('pf-opening'),
    pfInside: $('pf-inside'),
    pfProof: $('pf-proof'),
    sourceForm: $('source-form'),
    runId: $('run-id'),
    debit: $('debit'),
    initBtn: $('init-btn'),
    initError: $('init-error'),
    runPhase: $('run-phase'),
    runRevision: $('run-revision'),
    proofBalanceBig: $('proof-balance-big'),
    observerOpening: $('observer-opening'),
    proofSource: $('proof-source'),
    proofVersion: $('proof-version'),
    proofAppPid: $('proof-appPid'),
    proofNonce: $('proof-nonce'),
    proofBackendPid: $('proof-backendPid'),
    proofXid: $('proof-xid'),
    proofTempUuid: $('proof-tempUuid'),
    proofBalance: $('proof-balance'),
    captureForm: $('capture-form'),
    captureName: $('capture-name'),
    captureBtn: $('capture-btn'),
    captureError: $('capture-error'),
    captureState: $('capture-state'),
    checkpointStatus: $('checkpoint-status'),
    checkpointEpoch: $('checkpoint-epoch'),
    topologyNetwork: $('topology-network'),
    receiptApp: $('receipt-app'),
    receiptDb: $('receipt-db'),
    reciprocalBox: $('reciprocal-box'),
    reciprocalLine: $('reciprocal-line'),
    reciprocalVerdict: $('reciprocal-verdict'),
    mappingApp: $('mapping-app'),
    mappingDb: $('mapping-db'),
    forkForm: $('fork-form'),
    copies: $('copies'),
    forkBtn: $('fork-btn'),
    forkError: $('fork-error'),
    forkReason: $('fork-reason'),
    branches: $('branches'),
    branchesEmpty: $('branches-empty'),
    unknownBanner: $('unknown-banner'),
    staleNotice: $('stale-notice'),
    evidenceUnknowns: $('evidence-unknowns'),
    operationErrors: $('operation-errors'),
    branchFailures: $('branch-failures'),
    decisionsEmpty: $('decisions-empty'),
    decisionsList: $('decisions-list'),
    decisionConfirm: $('decision-confirm'),
    confirmSummary: $('confirm-summary'),
    confirmDecide: $('confirm-decide'),
    cancelDecide: $('cancel-decide'),
    decisionError: $('decision-error'),
    comparisonBody: $('comparison-body'),
    recoveryPhase: $('recovery-phase'),
    recoveryResult: $('recovery-result'),
    recoveryError: $('recovery-error'),
    recoveryIssues: $('recovery-issues'),
    reconcileButton: $('reconcile-button'),
    reconcileInlineError: $('reconcile-inline-error'),
    teardownScope: $('teardown-scope'),
    destroyForm: $('destroy-form'),
    destroyConfirm: $('destroy-confirm-input'),
    destroyButton: $('destroy-button'),
    destroyError: $('destroy-error'),
    destroyStatus: $('destroy-status'),
    destroyOpError: $('destroy-op-error'),
  }

  const state = {
    runId: null,
    snapshot: null,
    lastSeq: 0,
    connected: false,
    health: 'checking',
    busy: { init: false, capture: false, fork: false, decision: false, reconcile: false, destroy: false },
    decisionChoices: {},
    pendingConfirm: null,
    staleNotice: '',
    retryMs: INITIAL_RETRY_MS,
    reconnectTimer: null,
    refreshTimer: null,
    refreshInFlight: null,
    refreshAgain: false,
    streamAbort: null,
  }

  // -------------------------------------------------------------------------
  // Small pure helpers
  // -------------------------------------------------------------------------

  function isPlainObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value)
  }

  function formatValue(value) {
    if (value === undefined || value === null) return 'unknown'
    if (typeof value === 'string') return value.trim() === '' ? 'unknown' : value
    if (typeof value === 'number') return Number.isFinite(value) ? String(value) : 'unknown'
    if (typeof value === 'boolean') return String(value)
    return 'unknown'
  }

  function formatNumber(value) {
    return typeof value === 'number' && Number.isFinite(value) ? String(value) : 'unknown'
  }

  function parseWholeNumber(raw) {
    const text = String(raw ?? '').trim()
    if (!/^-?\d+$/.test(text)) return null
    const value = Number(text)
    return Number.isSafeInteger(value) ? value : null
  }

  function newRequestId() {
    try {
      if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
        return crypto.randomUUID()
      }
    } catch {}
    const bytes = new Uint8Array(16)
    try {
      if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
        crypto.getRandomValues(bytes)
      } else {
        for (let i = 0; i < bytes.length; i += 1) bytes[i] = Math.floor(Math.random() * 256)
      }
    } catch {
      for (let i = 0; i < bytes.length; i += 1) bytes[i] = Math.floor(Math.random() * 256)
    }
    return Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('')
  }

  function messageOf(error) {
    if (error instanceof Error && error.message) return error.message
    return String(error)
  }

  function isNetworkError(error) {
    return error instanceof TypeError || (error instanceof Error && /fetch|network/i.test(error.message))
  }

  // -------------------------------------------------------------------------
  // Snapshot projections (pure)
  // -------------------------------------------------------------------------

  function latestCheckpoint(snapshot) {
    const checkpoints = Array.isArray(snapshot?.checkpoints) ? snapshot.checkpoints : []
    let latest = null
    for (const checkpoint of checkpoints) {
      if (!isPlainObject(checkpoint)) continue
      if (latest === null || checkpoint.epoch > latest.epoch) latest = checkpoint
    }
    return latest
  }

  function latestReadyCheckpoint(snapshot) {
    const checkpoints = Array.isArray(snapshot?.checkpoints) ? snapshot.checkpoints : []
    let latest = null
    for (const checkpoint of checkpoints) {
      if (!isPlainObject(checkpoint) || checkpoint.status !== 'ready') continue
      if (latest === null || checkpoint.epoch > latest.epoch) latest = checkpoint
    }
    return latest
  }

  function latestCaptureOp(snapshot) {
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    let latest = null
    for (const operation of operations) {
      if (!isPlainObject(operation) || !isPlainObject(operation.payload)) continue
      if (operation.payload.type !== 'capture') continue
      if (latest === null || operation.revision > latest.revision) latest = operation
    }
    return latest
  }

  function latestCaptureStarted(snapshot) {
    const events = Array.isArray(snapshot?.events) ? snapshot.events : []
    for (let index = events.length - 1; index >= 0; index -= 1) {
      const event = events[index]
      if (event && event.type === 'capture.started' && isPlainObject(event.data) && isPlainObject(event.data.proof)) {
        return event
      }
    }
    return null
  }

  function sourceProofInfo(snapshot) {
    if (isContention(snapshot)) {
      const event = snapshot.events.findLast(e => ['source.ready', 'source.resumed', 'capture.started'].includes(e.type) && e.data?.proof)
      if (event) return { proof: event.data.proof, source: event.type }
    }
    const started = latestCaptureStarted(snapshot)
    if (started) {
      return {
        proof: started.data.proof,
        source: `capture.started event · epoch ${formatValue(started.data.epoch)}`,
      }
    }
    const checkpoints = Array.isArray(snapshot?.checkpoints) ? snapshot.checkpoints.slice() : []
    checkpoints.sort((a, b) => (a?.epoch ?? 0) - (b?.epoch ?? 0))
    for (let index = checkpoints.length - 1; index >= 0; index -= 1) {
      const checkpoint = checkpoints[index]
      if (isPlainObject(checkpoint) && isPlainObject(checkpoint.sourceProof)) {
        return { proof: checkpoint.sourceProof, source: `checkpoint epoch ${checkpoint.epoch}` }
      }
    }
    return { proof: null, source: 'none' }
  }

  function evaluateReceipts(receipts) {
    const missing = {
      present: false,
      complete: false,
      positive: false,
      match: false,
      rolesOk: false,
      line: 'Receipts unknown — waiting for both roles.',
      verdict: 'UNKNOWN',
      detail: 'receipts are missing',
    }
    if (!isPlainObject(receipts)) return missing
    const app = isPlainObject(receipts.app) ? receipts.app : null
    const db = isPlainObject(receipts.db) ? receipts.db : null
    if (!app || !db) {
      return { ...missing, present: true, detail: 'receipts are missing for one role' }
    }
    const values = { app: {}, db: {} }
    let complete = true
    let positive = true
    for (const [role, receipt] of [['app', app], ['db', db]]) {
      for (const field of RECEIPT_FIELDS) {
        const raw = receipt[field]
        if (typeof raw === 'number' && Number.isFinite(raw)) {
          values[role][field] = raw
          if (!(Number.isSafeInteger(raw) && raw > 0)) positive = false
        } else {
          values[role][field] = null
          complete = false
        }
      }
    }
    const rolesOk = app.role === 'app' && db.role === 'db'
    const show = (role, field) => (values[role][field] === null ? 'unknown' : String(values[role][field]))
    const appSent = values.app.sent
    const dbReceived = values.db.received
    const dbSent = values.db.sent
    const appReceived = values.app.received
    const dir1 = appSent === dbReceived ? '=' : '≠'
    const dir2 = dbSent === appReceived ? '=' : '≠'
    const line = `app sent ${show('app', 'sent')} ${dir1} db received ${show('db', 'received')}; ` +
      `db sent ${show('db', 'sent')} ${dir2} app received ${show('app', 'received')}`

    if (!complete) {
      return {
        present: true,
        complete: false,
        positive,
        match: false,
        rolesOk,
        line,
        verdict: 'UNKNOWN',
        detail: 'receipts are incomplete; epoch, generation, sent and received are required for both roles',
      }
    }
    const match = rolesOk && appSent === dbReceived && dbSent === appReceived
    if (!match) {
      let detail
      if (!rolesOk) {
        detail = 'receipt roles are invalid; expected app and db'
      } else if (appSent !== dbReceived && dbSent !== appReceived) {
        detail = `receipts are not reciprocal: app sent ${appSent} ≠ db received ${dbReceived}; ` +
          `db sent ${dbSent} ≠ app received ${appReceived}`
      } else if (appSent !== dbReceived) {
        detail = `receipts are not reciprocal: app sent ${appSent} ≠ db received ${dbReceived}`
      } else {
        detail = `receipts are not reciprocal: db sent ${dbSent} ≠ app received ${appReceived}`
      }
      return { present: true, complete: true, positive, match: false, rolesOk, line, verdict: 'MISMATCH', detail }
    }
    if (!positive) {
      return {
        present: true,
        complete: true,
        positive: false,
        match: true,
        rolesOk,
        line,
        verdict: 'INVALID',
        detail: 'receipt counters must be positive integers',
      }
    }
    return { present: true, complete: true, positive: true, match: true, rolesOk, line, verdict: 'MATCH', detail: '' }
  }

  function checkMapping(mapping, ROLES) {
    const missing = []
    if (!isPlainObject(mapping)) {
      return { ok: false, missing: ['mapping'] }
    }
    for (const role of ROLES) {
      const entry = mapping[role]
      if (!isPlainObject(entry)) {
        missing.push(role)
        continue
      }
      for (const field of MAPPING_FIELDS) {
        if (typeof entry[field] !== 'string' || entry[field].trim() === '') {
          missing.push(`${role}.${field}`)
        }
      }
    }
    return { ok: missing.length === 0, missing }
  }

  // Pure fork gate. Exported on window for tests and reused by the button.
  function forkEligibility(snapshot) {
    if (!isPlainObject(snapshot) || !isPlainObject(snapshot.run)) {
      return { eligible: false, reasons: ['no run loaded'] }
    }
    const reasons = []
    const run = snapshot.run
    const operations = Array.isArray(snapshot.operations) ? snapshot.operations : []
    if (run.phase === 'blocked') {
      reasons.push('run phase is blocked; reconcile before forking')
    }
    const busy = operations.filter(op => isPlainObject(op) && (op.state === 'queued' || op.state === 'running'))
    if (busy.length > 0) {
      const op = busy[busy.length - 1]
      const kind = isPlainObject(op.payload) && typeof op.payload.type === 'string' ? op.payload.type : 'operation'
      reasons.push(`pending ${kind} (${op.state}); wait for it to finish`)
    }
    const ready = latestReadyCheckpoint(snapshot)
    if (ready === null) {
      reasons.push('no ready checkpoint')
    } else {
      const newest = latestCheckpoint(snapshot)
      if (newest !== null && newest.epoch > ready.epoch && busy.length === 0) {
        reasons.push(`latest checkpoint epoch ${newest.epoch} is ${formatValue(newest.status)}, not ready`)
      }
      if (isContention(snapshot) && snapshot.branches.some(b => b.checkpointId === snapshot.run.id + ':' + ready.epoch)) {
        reasons.push('three children already requested for this checkpoint')
      }
      const receiptCheck = checkReceipts(snapshot, ready)
      if (!receiptCheck.present) {
        reasons.push('checkpoint receipts are missing')
      } else if (!receiptCheck.complete) {
        reasons.push('checkpoint receipts are incomplete')
      } else if (!receiptCheck.positive) {
        reasons.push('receipt counters must be positive integers')
      } else if (!receiptCheck.match) {
        reasons.push(receiptCheck.detail)
      }
      const mappingCheck = checkMapping(ready.mapping, rolesFor(snapshot))
      if (!mappingCheck.ok) {
        reasons.push(`checkpoint mapping is incomplete: ${mappingCheck.missing.join(', ')}`)
      }
    }
    return { eligible: reasons.length === 0, reasons }
  }

  // Resolves `${runId}:${epoch}` from the latest capture operation whose
  // capture.started event maps to a ready checkpoint. Prefers the named
  // checkpoint, then falls back to the latest capture operation.
  function resolveCheckpointId(snapshot, runId, preferredName) {
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    const events = Array.isArray(snapshot?.events) ? snapshot.events : []
    const checkpoints = Array.isArray(snapshot?.checkpoints) ? snapshot.checkpoints : []
    const captures = operations
      .filter(op => isPlainObject(op) && isPlainObject(op.payload) && op.payload.type === 'capture')
      .sort((a, b) => b.revision - a.revision)
    const named = preferredName ? captures.filter(op => op.payload.name === preferredName) : []
    const candidates = named.length > 0 ? named : captures
    for (const op of candidates) {
      const started = events.find(event =>
        event && event.type === 'capture.started' && event.op === op.requestId)
      const epoch = started?.data?.epoch
      if (!Number.isSafeInteger(epoch)) continue
      const checkpoint = checkpoints.find(row => row && row.epoch === epoch)
      if (checkpoint && checkpoint.status === 'ready') {
        return { checkpointId: `${runId}:${epoch}`, checkpoint, operation: op }
      }
    }
    return null
  }

  function latestOperationOfType(snapshot, type) {
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    let latest = null
    for (const operation of operations) {
      if (!isPlainObject(operation) || !isPlainObject(operation.payload)) continue
      if (operation.payload.type !== type) continue
      if (latest === null || operation.revision > latest.revision) latest = operation
    }
    return latest
  }

  function activeOperation(snapshot) {
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    return operations.some(op => isPlainObject(op) && (op.state === 'queued' || op.state === 'running'))
  }

  function anyBusy() {
    return Object.values(state.busy).some(Boolean)
  }

  function latestBranchEvent(snapshot, branchId, type) {
    const events = Array.isArray(snapshot?.events) ? snapshot.events : []
    for (let index = events.length - 1; index >= 0; index -= 1) {
      const event = events[index]
      if (!isPlainObject(event) || event.type !== type || !isPlainObject(event.data)) continue
      if (event.data.branchId === branchId) return event
    }
    return null
  }

  function branchFailure(snapshot, branch) {
    if (!isPlainObject(branch)) return null
    if (branch.state === 'quarantined') {
      const event = latestBranchEvent(snapshot, branch.branchId, 'branch.quarantined')
      const reason = typeof event?.data?.reason === 'string' && event.data.reason.trim() !== ''
        ? event.data.reason
        : 'proof mismatch (reason not recorded)'
      const mismatches = Array.isArray(event?.data?.mismatches)
        ? event.data.mismatches
        : []
      return { reason, mismatches: mismatches.filter(item => typeof item === 'string') }
    }
    if (branch.state === 'unknown') {
      const event = latestBranchEvent(snapshot, branch.branchId, 'branch.decision.unknown')
      const reason = typeof event?.data?.reason === 'string' && event.data.reason.trim() !== ''
        ? event.data.reason
        : 'decision outcome is unknown (reason not recorded)'
      return { reason, mismatches: [] }
    }
    return null
  }

  function branchDecision(branch) {
    const decision = branch?.decisionIntent?.decision
    return (DECISIONS.includes(decision) || Object.hasOwn(endings, decision)) ? decision : null
  }

  function expectedOutcome(debit, decision) {
    if (typeof debit !== 'number' || !Number.isFinite(debit)) return null
    if (Object.hasOwn(endings, decision)) return endings[decision]
    if (decision === 'commit') return 1000 - debit
    if (decision === 'rollback') return 1000
    if (decision === 'extra') return 800 - debit
    return null
  }

  function branchOutcome(branch, expected, observed) {
    const branchState = branch?.state
    if (branchState === 'decided') {
      if (expected === null || observed === 'unknown') return { key: 'unknown', label: 'UNKNOWN' }
      return String(expected) === observed ? { key: 'pass', label: 'PASS' } : { key: 'fail', label: 'FAIL' }
    }
    if (branchState === 'unknown') return { key: 'unknown', label: 'UNKNOWN' }
    if (branchState === 'deciding') return { key: 'pending', label: 'PENDING' }
    if (branchState === 'quarantined') return { key: 'quarantined', label: 'QUARANTINED' }
    return { key: 'not-decided', label: 'NOT DECIDED' }
  }

  function formatReceipt(receipt) {
    if (!isPlainObject(receipt)) return 'none'
    const parts = []
    if (receipt.acknowledged !== undefined) parts.push(`acknowledged ${formatValue(receipt.acknowledged)}`)
    if (receipt.recovered !== undefined) parts.push(`recovered ${formatValue(receipt.recovered)}`)
    if (receipt.reconciled !== undefined) parts.push(`reconciled ${formatValue(receipt.reconciled)}`)
    if (receipt.observer !== undefined) parts.push(`observer ${formatNumber(receipt.observer)}`)
    return parts.length > 0 ? parts.join(' · ') : 'recorded'
  }

  function stoppedState(snapshot) {
    const reasons = []
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    if (!run) return { stopped: false, reasons }
    if (run.phase === 'blocked') reasons.push('run phase is blocked')
    if (isContention(snapshot) && snapshot.branches.some(b => b.state === 'quarantined')) {
      reasons.push('contention comparison requires all three verified children')
    }
    if (isContention(snapshot) && run.transport === 'framed' &&
      snapshot.branches.some(b => b.state === 'verified' && b.matchedProof?.released !== true)) {
      reasons.push('framed witness must be released before decisions')
    }
    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches : []
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      if (branch.state === 'unknown') reasons.push(`branch ${formatValue(branch.branchId)} outcome is unknown`)
      else if (branch.state === 'deciding') reasons.push(`branch ${formatValue(branch.branchId)} is deciding`)
    }
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    for (const operation of operations) {
      if (!isPlainObject(operation)) continue
      if (operation.state !== 'unknown' && operation.state !== 'blocked') continue
      const kind = isPlainObject(operation.payload) && typeof operation.payload.type === 'string'
        ? operation.payload.type
        : 'operation'
      const error = typeof operation.error === 'string' && operation.error.trim() !== ''
        ? `: ${operation.error}`
        : ''
      reasons.push(`${kind} operation is ${operation.state}${error}`)
    }
    return { stopped: reasons.length > 0, reasons }
  }

  function branchLineage(snapshot, branch) {
    const mapping = isPlainObject(branch.mapping) ? branch.mapping : {}
    const checkpointId = typeof branch.checkpointId === 'string' ? branch.checkpointId : null
    const checkpoints = Array.isArray(snapshot?.checkpoints) ? snapshot.checkpoints : []
    const checkpoint = checkpoints.find(cp =>
      isPlainObject(cp) && checkpointId !== null &&
      (`${formatValue(cp.runId)}:${formatValue(cp.epoch)}` === checkpointId)) || null
    const cpMapping = isPlainObject(checkpoint?.mapping) ? checkpoint.mapping : {}
    const cpTopology = isPlainObject(checkpoint?.topology) ? checkpoint.topology : {}
    if (isContention(snapshot)) {
      return [`Network ${formatValue(mapping.network ?? branch.networkId)}`, ...rolesFor(snapshot).map(id =>
        [id, cpMapping[id]?.sourceVm, cpMapping[id]?.point, mapping.disks?.[id], mapping.vms?.[id]].map(formatValue).join(' → '))].join(' · ')
    }
    const cpEntry = role => (isPlainObject(cpMapping[role]) ? cpMapping[role] : {})
    const points = {
      app: formatValue(mapping.points?.app ?? cpEntry('app').point),
      db: formatValue(mapping.points?.db ?? cpEntry('db').point),
    }
    const sourceVms = {
      app: formatValue(cpEntry('app').sourceVm ?? cpTopology.vms?.app ?? snapshot?.run?.source?.app),
      db: formatValue(cpEntry('db').sourceVm ?? cpTopology.vms?.db ?? snapshot?.run?.source?.db),
    }
    const childVms = { app: formatValue(mapping.vms?.app), db: formatValue(mapping.vms?.db) }
    const childDisks = { app: formatValue(mapping.disks?.app), db: formatValue(mapping.disks?.db) }
    const network = formatValue(mapping.network ?? branch.networkId)
    return `checkpoint ${formatValue(branch.checkpointId)} → points app ${points.app}, db ${points.db} → ` +
      `source VMs app ${sourceVms.app}, db ${sourceVms.db} → child network ${network}; ` +
      `child VMs app ${childVms.app}, db ${childVms.db}; child disks app ${childDisks.app}, db ${childDisks.db}`
  }

  function buildTeardownScope(snapshot) {
    const ROLES = rolesFor(snapshot)
    const items = []
    const notes = []
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    if (!run) return { items, notes }
    const seen = new Set()
    const add = (kind, id, logicalName, lifecycle, source) => {
      if (id === null || id === undefined || id === '') return
      const key = `${kind}\u0000${id}`
      if (seen.has(key)) return
      seen.add(key)
      items.push({ kind, id: String(id), logicalName, lifecycle, source })
    }
    const resources = Array.isArray(snapshot?.resources) ? snapshot.resources : []
    for (const resource of resources) {
      if (!isPlainObject(resource)) continue
      add(formatValue(resource.kind), resource.providerId, formatValue(resource.logicalName), formatValue(resource.lifecycle), 'owned resource record')
    }
    if (resources.length === 0) notes.push('no owned resource records in the store')

    const checkpoint = latestCheckpoint(snapshot)
    const topology = isPlainObject(checkpoint?.topology) ? checkpoint.topology : null
    if (topology) {
      const epoch = formatValue(checkpoint.epoch)
      add('network', topology.network, 'source-network', 'active', `checkpoint epoch ${epoch} topology`)
      for (const role of ROLES) {
        const diskId = isPlainObject(topology.disks) ? topology.disks[role] : null
        add('disk', diskId, `source-${role}-disk`, 'active', `checkpoint epoch ${epoch} topology`)
      }
      for (const role of ROLES) {
        const sourceVm = typeof run.source?.[role] === 'string' && run.source[role].length > 0
          ? run.source[role]
          : null
        const machine = isPlainObject(topology.vms) ? topology.vms[role] : null
        add('vm', sourceVm, `source-${role}-vm`, 'active', `run.source · topology machine ${formatValue(machine)}`)
        if (typeof machine === 'string' && machine !== sourceVm) {
          add('vm', machine, `source-${role}-machine`, 'active', `checkpoint epoch ${epoch} topology`)
        }
      }
    } else {
      notes.push('source topology is unknown — no checkpoint topology recorded')
    }

    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches : []
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      const mapping = isPlainObject(branch.mapping) ? branch.mapping : {}
      const network = mapping.network ?? branch.networkId
      add('network', network, `branch-${branch.branchId}-network`, 'active', `branch ${branch.branchId}`)
      const vms = isPlainObject(mapping.vms) ? mapping.vms : {}
      const disks = isPlainObject(mapping.disks) ? mapping.disks : {}
      let mapped = 0
      for (const role of ROLES) {
        if (typeof vms[role] === 'string' && vms[role] !== '') {
          add('vm', vms[role], `branch-${branch.branchId}-${role}-vm`, 'active', `branch ${branch.branchId}`)
          mapped += 1
        }
        if (typeof disks[role] === 'string' && disks[role] !== '') {
          add('disk', disks[role], `branch-${branch.branchId}-${role}-disk`, 'active', `branch ${branch.branchId}`)
          mapped += 1
        }
      }
      if (mapped < ROLES.length * 2) {
        notes.push(`branch ${formatValue(branch.branchId)} child VM/disk mapping is unknown`)
      }
    }
    return { items, notes }
  }

  window.forkEligibility = forkEligibility
  window.fissionSnapshot = () => state.snapshot
  // Read-only test hooks: every SSE event seq in arrival order, plus the
  // stream cursor and connection flag.
  window.__fissionEventSeqs = []
  window.__fissionStreamState = () => ({ lastSeq: state.lastSeq, connected: state.connected })

  // -------------------------------------------------------------------------
  // HTTP
  // -------------------------------------------------------------------------

  async function api(path, { method = 'GET', body, signal } = {}) {
    const headers = { 'X-Fission-Secret': secret, Accept: 'application/json' }
    let payload
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json'
      payload = JSON.stringify(body)
    }
    const res = await fetch(path, { method, headers, body: payload, signal, cache: 'no-store' })
    let data = null
    try {
      data = await res.json()
    } catch {}
    if (!res.ok) {
      const error = new Error(isPlainObject(data) && typeof data.error === 'string'
        ? data.error
        : `request failed with HTTP ${res.status}`)
      error.status = res.status
      error.code = isPlainObject(data) && typeof data.code === 'string' ? data.code : 'http-error'
      throw error
    }
    return data
  }

  // -------------------------------------------------------------------------
  // Connection status, health and SSE
  // -------------------------------------------------------------------------

  function renderStatus() {
    els.connectionStatus.textContent = state.connected
      ? (isContention(state.snapshot) ? 'Connected' : 'Live') : 'Disconnected — reconnecting'
    els.connectionStatus.dataset.state = state.connected ? 'live' : 'disconnected'
  }

  function renderHealth() {
    if (state.health === 'ok') {
      els.healthStatus.textContent = 'Healthy'
      els.healthStatus.dataset.state = 'ok'
    } else if (state.health === 'down') {
      els.healthStatus.textContent = 'Unreachable'
      els.healthStatus.dataset.state = 'down'
    } else {
      els.healthStatus.textContent = 'Checking…'
      els.healthStatus.dataset.state = 'checking'
    }
  }

  function setConnected(connected) {
    if (state.connected === connected) {
      renderStatus()
      return
    }
    state.connected = connected
    renderStatus()
    render()
  }

  function clearReconnectTimer() {
    if (state.reconnectTimer !== null) {
      clearTimeout(state.reconnectTimer)
      state.reconnectTimer = null
    }
  }

  async function checkHealth() {
    state.health = 'checking'
    renderHealth()
    try {
      const res = await fetch('/health', { cache: 'no-store' })
      state.health = res.ok ? 'ok' : 'down'
    } catch {
      state.health = 'down'
    }
    renderHealth()
    return state.health === 'ok'
  }

  function scheduleReconnect() {
    if (state.reconnectTimer !== null) return
    const delay = state.retryMs
    state.retryMs = Math.min(state.retryMs * 2, MAX_RETRY_MS)
    state.reconnectTimer = setTimeout(async () => {
      state.reconnectTimer = null
      const healthy = await checkHealth()
      if (healthy) {
        state.retryMs = INITIAL_RETRY_MS
        setConnected(true)
        if (state.runId) connectEvents(state.runId)
      } else {
        scheduleReconnect()
      }
    }, delay)
  }

  async function reconnectNow() {
    clearReconnectTimer()
    state.retryMs = INITIAL_RETRY_MS
    const healthy = await checkHealth()
    if (healthy) {
      setConnected(true)
      if (state.runId) connectEvents(state.runId)
    } else {
      scheduleReconnect()
    }
  }

  function handleOffline() {
    stopStream()
    state.health = 'down'
    renderHealth()
    setConnected(false)
    scheduleReconnect()
  }

  function handleOnline() {
    if (!state.connected || state.streamAbort === null) reconnectNow()
  }

  function stopStream() {
    if (state.streamAbort !== null) {
      const controller = state.streamAbort
      state.streamAbort = null
      try {
        controller.abort()
      } catch {}
    }
  }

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

  function handleSseMessage(message) {
    if (message === null) return
    if (message.event === 'resync') {
      // Cursor is not advanced on resync; refetch immediately and continue.
      refreshSnapshot()
      return
    }
    if (message.id !== null && message.id !== '') {
      const seq = Number(message.id)
      if (Number.isSafeInteger(seq) && seq >= 0) {
        window.__fissionEventSeqs.push(seq)
        if (seq <= state.lastSeq) return
        if (seq > state.lastSeq + 1) refreshSnapshot()
        state.lastSeq = seq
      }
    }
    scheduleRefresh()
  }

  async function readEventStream(response) {
    const reader = response.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    try {
      while (true) {
        const { value, done } = await reader.read()
        if (done) break
        buffer += decoder.decode(value, { stream: true })
        buffer = buffer.replace(/\r\n/g, '\n')
        let separator
        while ((separator = buffer.indexOf('\n\n')) !== -1) {
          const block = buffer.slice(0, separator)
          buffer = buffer.slice(separator + 2)
          handleSseMessage(parseSseBlock(block))
        }
      }
    } finally {
      try {
        await reader.cancel()
      } catch {}
    }
  }

  async function connectEvents(runId) {
    if (!runId) return
    stopStream()
    clearReconnectTimer()
    const controller = new AbortController()
    state.streamAbort = controller
    try {
      const res = await fetch(`/v1/runs/${encodeURIComponent(runId)}/events?after=${state.lastSeq}`, {
        method: 'GET',
        headers: { 'X-Fission-Secret': secret, Accept: 'text/event-stream' },
        cache: 'no-store',
        signal: controller.signal,
      })
      if (controller.signal.aborted || state.streamAbort !== controller) return
      if (res.status === 404) {
        handleRunGone(runId)
        return
      }
      if (!res.ok || !res.body) {
        if (res.status === 401 || res.status === 403) {
          showGlobalError(`Event stream rejected (HTTP ${res.status}).`)
        }
        const error = new Error(`event stream failed with HTTP ${res.status}`)
        error.status = res.status
        throw error
      }
      state.retryMs = INITIAL_RETRY_MS
      state.health = 'ok'
      renderHealth()
      setConnected(true)
      await readEventStream(res)
      if (controller.signal.aborted || state.streamAbort !== controller) return
      throw new Error('event stream ended')
    } catch (error) {
      if (controller.signal.aborted || state.streamAbort !== controller) return
      state.streamAbort = null
      state.health = 'down'
      renderHealth()
      setConnected(false)
      scheduleReconnect()
    }
  }

  // -------------------------------------------------------------------------
  // Snapshot refresh
  // -------------------------------------------------------------------------

  function scheduleRefresh(delay = 60) {
    if (state.refreshTimer !== null) return
    state.refreshTimer = setTimeout(() => {
      state.refreshTimer = null
      refreshSnapshot()
    }, delay)
  }

  async function refreshSnapshot() {
    const runId = state.runId
    if (!runId) return false
    if (state.refreshInFlight !== null) {
      state.refreshAgain = true
      return state.refreshInFlight
    }
    state.refreshInFlight = (async () => {
      try {
        const snapshot = await api(`/v1/runs/${encodeURIComponent(runId)}`)
        if (state.runId !== runId) return false
        state.snapshot = snapshot
        invalidateStaleConfirm(snapshot, { announce: true })
        // Snapshot events are authoritative for the cursor; SSE duplicates
        // with a sequence number at or below it are ignored.
        const events = Array.isArray(snapshot.events) ? snapshot.events : []
        for (const event of events) {
          if (isPlainObject(event) && Number.isSafeInteger(event.seq) && event.seq > state.lastSeq) {
            state.lastSeq = event.seq
          }
        }
        render()
        return true
      } catch (error) {
        if (error && error.status === 404) {
          handleRunGone(runId)
          return false
        }
        if (error && (error.status === 401 || error.status === 403)) {
          showGlobalError(`Session rejected (HTTP ${error.status}): ${messageOf(error)}`)
        }
        return false
      } finally {
        state.refreshInFlight = null
        if (state.refreshAgain) {
          state.refreshAgain = false
          refreshSnapshot()
        }
      }
    })()
    return state.refreshInFlight
  }

  // -------------------------------------------------------------------------
  // Run selection
  // -------------------------------------------------------------------------

  function handleRunGone(runId) {
    stopStream()
    clearReconnectTimer()
    if (state.runId === runId) {
      state.runId = null
      state.snapshot = null
      state.lastSeq = 0
      state.pendingConfirm = null
      state.staleNotice = ''
      state.decisionChoices = {}
      els.destroyConfirm.value = ''
    }
    try {
      localStorage.removeItem(RUN_STORAGE_KEY)
    } catch {}
    try {
      history.replaceState(null, '', location.pathname + location.search)
    } catch {}
    showGlobalError(`Run "${runId}" was not found on this coordinator. Enter a run id and choose Init to create a new run.`)
    render()
  }

  async function openRun(runId, { updateLocation = false } = {}) {
    stopStream()
    clearReconnectTimer()
    if (state.refreshTimer !== null) {
      clearTimeout(state.refreshTimer)
      state.refreshTimer = null
    }
    state.runId = runId
    state.snapshot = null
    state.lastSeq = 0
    state.retryMs = INITIAL_RETRY_MS
    state.decisionChoices = {}
    state.pendingConfirm = null
    state.staleNotice = ''
    els.destroyConfirm.value = ''
    hideGlobalError()
    clearInline(els.initError)
    clearInline(els.captureError)
    clearInline(els.forkError)
    clearInline(els.decisionError)
    clearInline(els.reconcileInlineError)
    clearInline(els.destroyError)
    els.runId.value = runId
    if (updateLocation) {
      try {
        localStorage.setItem(RUN_STORAGE_KEY, runId)
      } catch {}
      try {
        history.replaceState(null, '', `#run=${encodeURIComponent(runId)}`)
      } catch {
        location.hash = `run=${encodeURIComponent(runId)}`
      }
    }
    render()
    await refreshSnapshot()
    // handleRunGone clears state.runId when the snapshot is 404.
    if (state.runId !== runId) return
    connectEvents(runId)
  }

  function runIdFromLocation() {
    const hash = location.hash || ''
    const match = /^#run=(.+)$/.exec(hash)
    if (match) {
      try {
        return decodeURIComponent(match[1])
      } catch {
        return match[1]
      }
    }
    try {
      const stored = localStorage.getItem(RUN_STORAGE_KEY)
      if (typeof stored === 'string' && stored.trim() !== '') return stored.trim()
    } catch {}
    return null
  }

  // -------------------------------------------------------------------------
  // Errors
  // -------------------------------------------------------------------------

  function showGlobalError(message) {
    els.globalError.textContent = message
    els.globalError.hidden = false
  }

  function hideGlobalError() {
    els.globalError.textContent = ''
    els.globalError.hidden = true
  }

  function setInline(el, message) {
    el.textContent = message
    el.hidden = false
  }

  function clearInline(el) {
    el.textContent = ''
    el.hidden = true
  }

  // -------------------------------------------------------------------------
  // Rendering (always from the server snapshot)
  // -------------------------------------------------------------------------

  function renderPreflight(snapshot) {
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    if (run && $('workload').dataset.run !== run.id) {
      $('workload').dataset.run = run.id
      $('workload').value = run.workload ?? 'pair'
      if ($('transport')) $('transport').value = run.transport ?? 'relay'
      syncWorkload()
    }
    els.copies.disabled = isContention(snapshot)
    if (isContention(snapshot)) els.copies.value = '3'
    document.querySelector('.brand-sub').textContent = isContention(snapshot)
      ? `Row lock${(run?.transport ?? 'relay') === 'framed' ? ' · framed' : ''} · ${snapshot.evidenceSource}`
      : 'Live coordinator console · loopback only'
    els.pfRun.textContent = run ? formatValue(run.id) : 'none'
    els.pfImage.textContent = run ? formatValue(run.imageDigest) : 'unknown'
    els.pfCluster.textContent = run ? formatValue(run.clusterId) : 'unknown'
    els.pfDebit.textContent = run ? formatValue(run.debit) : 'unknown'
    els.pfOpening.textContent = run ? formatValue(run.openingAmount) : String(OPENING_AMOUNT)
    const inside = run && Number.isFinite(run.openingAmount) && Number.isFinite(run.debit)
      ? run.openingAmount - run.debit
      : null
    els.pfInside.textContent = inside === null ? 'unknown' : String(inside)
    const info = snapshot ? sourceProofInfo(snapshot) : { proof: null }
    els.pfProof.textContent = info.proof ? 'yes' : 'no'
    els.pfProof.dataset.state = info.proof ? 'ok' : 'none'
    els.runPhase.textContent = run ? formatValue(run.phase) : 'none'
    els.runRevision.textContent = run && Number.isFinite(run.revision) ? String(run.revision) : '—'
  }

  function renderEvidence(snapshot) {
    const info = snapshot ? sourceProofInfo(snapshot) : { proof: null, source: 'none' }
    const proof = isPlainObject(info.proof) ? info.proof : {}
    const locks = $('lock-proof')
    locks.hidden = !isContention(snapshot)
    document.querySelector('[data-testid="evidence-proof"]').hidden = !locks.hidden
    if (!locks.hidden) {
      locks.replaceChildren()
      const run = isPlainObject(snapshot?.run) ? snapshot.run : {}
      const facts = { Transport: run.transport ?? 'relay', 'Proof version': run.proofVersion ?? 1 }
      if ((run.transport ?? 'relay') === 'framed') {
        const events = Array.isArray(snapshot?.events) ? snapshot.events : []
        const checkpointProof = Array.isArray(snapshot?.checkpoints)
          ? snapshot.checkpoints.findLast(c => c?.sourceProof?.heldFrame)?.sourceProof
          : null
        const held = proof.heldFrame ?? checkpointProof?.heldFrame ??
          events.findLast(e => e?.data?.proof?.heldFrame)?.data?.proof?.heldFrame
        const resumed = events.findLast(e => e.type === 'source.resumed' && e.data?.released)
        const releasedBranch = Array.isArray(snapshot?.branches)
          ? snapshot.branches.find(b => b?.matchedProof?.released)
          : null
        facts['Held direction'] = held ? 'db → app-a' : 'released/none'
        facts['Held sequence'] = held?.seq
        facts['Held byte length'] = held?.length
        facts['Held digest'] = held?.digest
        facts['Release count'] = resumed ? 1 : releasedBranch?.matchedProof?.releaseCount ?? 0
        facts['Read result'] = resumed?.data?.readResult ?? releasedBranch?.matchedProof?.readResult ?? null
      }
      for (const [key, value] of Object.entries({ ...facts, ...lockFacts(proof) })) {
        const fact = document.createElement('div')
        fact.className = 'fact'
        fact.textContent = key + ' · ' + formatValue(value)
        locks.append(fact)
      }
      els.proofBalanceBig.textContent = formatValue(proof.blocker?.insideBalance ?? proof.blocker?.debitBalance)
      els.observerOpening.textContent = formatValue(proof.observerBalance)
      els.proofSource.textContent = `${snapshot.evidenceSource} · contention · ${info.source}`
      return
    }
    els.proofSource.textContent = info.proof
      ? `Live server observations · ${info.source}`
      : 'Live server observations · none recorded yet'
    els.proofVersion.textContent = formatValue(proof.version)
    els.proofAppPid.textContent = formatValue(proof.appPid)
    els.proofNonce.textContent = formatValue(proof.nonce)
    els.proofBackendPid.textContent = formatValue(proof.backendPid)
    els.proofXid.textContent = formatValue(proof.xid)
    els.proofTempUuid.textContent = formatValue(proof.tempUuid)
    els.proofBalance.textContent = formatValue(proof.balance)
    const known = typeof proof.balance === 'number' && Number.isFinite(proof.balance)
    els.proofBalanceBig.textContent = formatValue(proof.balance)
    els.proofBalanceBig.dataset.known = known ? 'true' : 'false'
    const opening = isPlainObject(snapshot?.run) && Number.isFinite(snapshot.run.openingAmount)
      ? snapshot.run.openingAmount
      : OPENING_AMOUNT
    els.observerOpening.textContent = String(opening)
  }

  function renderReceiptRow(row, role, receipts) {
    const entry = isPlainObject(receipts) && isPlainObject(receipts[role]) ? receipts[role] : null
    for (const field of RECEIPT_FIELDS) {
      const cell = row.querySelector(`[data-col="${field}"]`)
      if (cell) cell.textContent = entry ? formatNumber(entry[field]) : 'unknown'
    }
    row.dataset.complete = entry ? 'true' : 'false'
  }

  function renderMappingRow(row, role, mapping) {
    const entry = isPlainObject(mapping) && isPlainObject(mapping[role]) ? mapping[role] : {}
    const point = formatValue(entry.point)
    const sourceVm = formatValue(entry.sourceVm)
    const disk = formatValue(entry.disk)
    const of = formatValue(entry.of)
    const trace = row.querySelector('.trace')
    if (trace) {
      trace.textContent = `point ${point} → source VM ${sourceVm} → boot disk ${disk} (of ${of})`
    }
    const complete = MAPPING_FIELDS.every(field => typeof entry[field] === 'string' && entry[field].trim() !== '')
    row.dataset.complete = complete ? 'true' : 'false'
  }

  function evaluateFramedReceipts(receipts, checkpoint) {
    const base = {
      present: true, complete: true, positive: true, match: false, rolesOk: true,
      line: 'framed receipts unknown', verdict: 'UNKNOWN', detail: '',
    }
    if (!isPlainObject(receipts) || receipts.transport !== 'framed' ||
      !isPlainObject(receipts.endpoints) || !isPlainObject(receipts.generations)) {
      return { ...base, detail: 'framed receipts are missing' }
    }
    const errors = []
    for (const id of APPS) {
      const app = receipts.endpoints?.[id]?.app
      const db = receipts.endpoints?.[id]?.db
      if (!isPlainObject(app) || !isPlainObject(db)) {
        errors.push(id + ' endpoint missing')
        continue
      }
      if (app.role !== 'app' || db.role !== 'db') errors.push(id + ' roles invalid')
      const gen = receipts.generations[id]
      if (app.epoch !== checkpoint?.epoch || db.epoch !== checkpoint?.epoch) {
        errors.push(id + ' epoch mismatch')
      }
      if ((app.linkGeneration ?? app.generation) !== gen ||
        (db.linkGeneration ?? db.generation) !== gen) {
        errors.push(id + ' generation mismatch')
      }
      if (!(app.ackedOffset === app.sentOffset && app.sentOffset === db.receivedOffset)) {
        errors.push(id + ' app->db offsets invalid')
      }
      if (!(db.ackedOffset === app.receivedOffset && db.sentOffset >= app.receivedOffset)) {
        errors.push(id + ' db->app offsets invalid')
      }
      if (id === 'app-a') {
        if (db.sentOffset !== app.receivedOffset + 1 || db.undelivered?.length !== 1 ||
          !isPlainObject(app.staged) || app.staged.seq !== db.sentOffset ||
          app.staged.seq !== db.undelivered[0]?.seq ||
          app.staged.digest !== db.undelivered[0]?.digest ||
          app.staged.length !== db.undelivered[0]?.length) {
          errors.push('app-a held frame does not match')
        }
      } else if (db.sentOffset !== app.receivedOffset) {
        errors.push(id + ' db->app offsets not aligned')
      }
    }
    const match = errors.length === 0
    return {
      ...base, match,
      line: `framed four-endpoint receipts · ${errors.length === 0 ? 'held frame matched' : errors[0]}`,
      verdict: match ? 'MATCH' : 'MISMATCH',
      detail: errors.join('; '),
    }
  }

  function checkReceipts(snapshot, checkpoint) {
    const receipts = checkpoint?.receipts
    if (!isContention(snapshot)) return evaluateReceipts(receipts)
    if (receipts?.transport === 'framed') return evaluateFramedReceipts(receipts, checkpoint)
    const checks = APPS.map(id => {
      const app = receipts?.app?.[id]
      const db = receipts?.db?.[id]
      const check = evaluateReceipts({ app, db })
      if (!check.match || [app, db].some(r => r.epoch !== checkpoint.epoch ||
          r.generation !== receipts.generations?.[id])) {
        return { ...check, match: false, verdict: 'MISMATCH', detail: id + ' has inconsistent endpoint receipts' }
      }
      return check
    })
    return checks.find(c => !c.match || !c.positive) ?? { ...checks[0], line: checks.map((c, i) => APPS[i] + ' · ' + c.line).join(' / ') }
  }

  function renderCapture(snapshot) {
    const captureOp = snapshot ? latestCaptureOp(snapshot) : null
    const captureState = captureOp ? formatValue(captureOp.state) : 'idle'
    els.captureState.textContent = captureState
    els.captureState.dataset.state = captureState

    const checkpoint = snapshot ? latestCheckpoint(snapshot) : null
    const status = checkpoint ? formatValue(checkpoint.status) : 'none'
    els.checkpointStatus.textContent = status
    els.checkpointStatus.dataset.state = status
    els.checkpointEpoch.textContent = checkpoint ? formatValue(checkpoint.epoch) : 'unknown'

    const started = snapshot ? latestCaptureStarted(snapshot) : null
    const topology = isPlainObject(checkpoint?.topology)
      ? checkpoint.topology
      : (isPlainObject(started?.data?.topology) ? started.data.topology : null)
    els.topologyNetwork.textContent = topology ? formatValue(topology.network) : 'unknown'

    const receipts = checkpoint ? checkpoint.receipts : null
    document.querySelectorAll('[data-lock-row]').forEach(row => row.remove())
    const locked = isContention(snapshot)
    for (const [role, row] of [['app', els.receiptApp], ['db', els.receiptDb]]) {
      row.hidden = locked
      if (!locked) renderReceiptRow(row, role, receipts)
    }
    if (locked) {
      for (const id of APPS) for (const role of ['app', 'db']) {
        const row = els.receiptApp.cloneNode(true)
        row.removeAttribute('id')
        row.hidden = false
        row.dataset.lockRow = id
        row.cells[0].textContent = id + ' / ' + role
        const framedEntry = receipts?.transport === 'framed' ? receipts?.endpoints?.[id]?.[role] : null
        const entry = framedEntry
          ? {
              epoch: framedEntry.epoch,
              generation: framedEntry.linkGeneration ?? framedEntry.generation,
              sent: framedEntry.sentOffset,
              received: framedEntry.receivedOffset,
              role: framedEntry.role,
            }
          : receipts?.[role]?.[id]
        renderReceiptRow(row, role, { [role]: entry })
        els.receiptApp.parentNode.append(row)
      }
    }
    const receiptCheck = checkReceipts(snapshot, checkpoint)
    els.reciprocalLine.textContent = receiptCheck.line
    els.reciprocalVerdict.textContent = receiptCheck.verdict
    els.reciprocalBox.dataset.verdict = receiptCheck.verdict.toLowerCase()

    const mapping = checkpoint ? checkpoint.mapping : null
    els.mappingApp.hidden = locked
    if (locked) for (const id of APPS) {
      const row = els.mappingApp.cloneNode(true)
      row.removeAttribute('id')
      row.hidden = false
      row.dataset.lockRow = id
      row.querySelector('.role-tag').textContent = id
      renderMappingRow(row, id, mapping)
      els.mappingDb.before(row)
    }
    renderMappingRow(els.mappingApp, 'app', mapping)
    renderMappingRow(els.mappingDb, 'db', mapping)
  }

  function renderBranches(snapshot) {
    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches : []
    els.branches.textContent = ''
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      const item = document.createElement('li')
      item.dataset.branchId = formatValue(branch.branchId)
      item.dataset.state = formatValue(branch.state)
      const id = document.createElement('code')
      id.className = 'branch-id'
      id.textContent = formatValue(branch.branchId)
      const badge = document.createElement('span')
      badge.className = 'branch-state'
      badge.textContent = formatValue(branch.state)
      const meta = document.createElement('span')
      meta.className = 'branch-meta'
      meta.textContent = `checkpoint ${formatValue(branch.checkpointId)} · network ${formatValue(branch.networkId)}`
      item.append(id, badge, meta)
      els.branches.append(item)
    }
    els.branchesEmpty.hidden = branches.length > 0
  }

  function renderIssueList(container, entries) {
    container.textContent = ''
    if (!Array.isArray(entries) || entries.length === 0) {
      const li = document.createElement('li')
      li.textContent = 'none'
      li.dataset.severity = 'none'
      container.append(li)
      return
    }
    for (const entry of entries) {
      const li = document.createElement('li')
      li.textContent = entry.text
      if (entry.severity) li.dataset.severity = entry.severity
      if (entry.testid) li.dataset.testid = entry.testid
      if (entry.attrs) {
        for (const [key, value] of Object.entries(entry.attrs)) li.setAttribute(key, value)
      }
      container.append(li)
    }
  }

  function renderBanner(snapshot) {
    const stop = stoppedState(snapshot)
    if (!stop.stopped) {
      els.unknownBanner.textContent = ''
      els.unknownBanner.hidden = true
      els.unknownBanner.dataset.state = 'clear'
      return
    }
    els.unknownBanner.textContent =
      `Sequence stopped: ${stop.reasons.join('; ')}. Reconcile before taking further actions.`
    els.unknownBanner.hidden = false
    els.unknownBanner.dataset.state = 'stopped'
  }

  function renderEvidenceIssues(snapshot) {
    const unknowns = []
    const info = snapshot ? sourceProofInfo(snapshot) : { proof: null, source: 'none' }
    const proof = isPlainObject(info.proof) ? info.proof : null
    if (!proof) {
      unknowns.push('source proof is unknown — no capture recorded')
    } else {
      for (const field of isContention(snapshot) ? ['blocker', 'waiter', 'graph'] : PROOF_FIELDS) {
        if (isContention(snapshot) ? !proof[field] : formatValue(proof[field]) === 'unknown') unknowns.push(`source proof ${field} is unknown`)
      }
    }
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    if (run && run.phase === 'blocked') unknowns.push('run phase is blocked')
    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches : []
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      if (branch.state === 'unknown') unknowns.push(`branch ${formatValue(branch.branchId)} outcome is unknown`)
      if (branch.state === 'deciding') unknowns.push(`branch ${formatValue(branch.branchId)} is deciding`)
      const matched = isPlainObject(branch.matchedProof) ? branch.matchedProof : null
      if (!matched) {
        unknowns.push(`branch ${formatValue(branch.branchId)} matched proof is unknown`)
      } else {
        const missing = (isContention(snapshot) ? ['blocker', 'waiter', 'graph'] : MATCHED_PROOF_FIELDS).filter(field => isContention(snapshot) ? !matched[field] : formatValue(matched[field]) === 'unknown')
        if (missing.length > 0) {
          unknowns.push(`branch ${formatValue(branch.branchId)} matched proof unknown: ${missing.join(', ')}`)
        }
      }
    }
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    for (const operation of operations) {
      if (!isPlainObject(operation)) continue
      if (operation.state !== 'unknown' && operation.state !== 'blocked') continue
      const kind = isPlainObject(operation.payload) && typeof operation.payload.type === 'string'
        ? operation.payload.type
        : 'operation'
      unknowns.push(`${kind} operation ${formatValue(operation.requestId)} is ${operation.state}`)
    }
    renderIssueList(els.evidenceUnknowns, unknowns.map(text => ({
      text,
      severity: 'unknown',
      testid: 'evidence-unknown',
    })))

    const failures = []
    for (const operation of operations) {
      if (!isPlainObject(operation)) continue
      if (operation.state !== 'failed' && operation.state !== 'blocked' && operation.state !== 'unknown') continue
      const kind = isPlainObject(operation.payload) && typeof operation.payload.type === 'string'
        ? operation.payload.type
        : 'operation'
      const error = typeof operation.error === 'string' && operation.error.trim() !== ''
        ? operation.error
        : 'no error recorded'
      failures.push({
        text: `${kind} ${operation.state}: ${error}`,
        severity: operation.state,
        testid: 'operation-error',
        attrs: { 'data-request-id': formatValue(operation.requestId) },
      })
    }
    renderIssueList(els.operationErrors, failures)

    const branchIssues = []
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      const failure = branchFailure(snapshot, branch)
      if (!failure) continue
      const mismatchText = failure.mismatches.length > 0
        ? ` · mismatches: ${failure.mismatches.join(', ')}`
        : ''
      branchIssues.push({
        text: `branch ${formatValue(branch.branchId)} ${formatValue(branch.state)}: ${failure.reason}${mismatchText}`,
        severity: formatValue(branch.state),
        testid: 'branch-failure',
      })
    }
    renderIssueList(els.branchFailures, branchIssues)
  }

  function buildDecisionRow(snapshot, branch, controlsDisabled) {
    const branchId = formatValue(branch.branchId)
    const row = document.createElement('div')
    row.className = 'decision-row'
    row.dataset.testid = `decision-row-${branchId}`
    row.dataset.branchId = branchId
    row.dataset.state = formatValue(branch.state)

    const head = document.createElement('div')
    head.className = 'decision-head'
    const idCode = document.createElement('code')
    idCode.className = 'branch-id'
    idCode.textContent = branchId
    const badge = document.createElement('span')
    badge.className = 'branch-state'
    badge.textContent = formatValue(branch.state)
    head.append(idCode, badge)

    const proof = isPlainObject(branch.matchedProof) ? branch.matchedProof : {}
    const proofGrid = document.createElement('dl')
    proofGrid.className = 'proof-grid'
    proofGrid.setAttribute('aria-label', `Matched proof for ${branchId}`)
    const fields = isContention(snapshot) ? lockFacts(proof) : proof
    for (const field of isContention(snapshot) ? Object.keys(fields) : MATCHED_PROOF_FIELDS) {
      const wrap = document.createElement('div')
      wrap.className = 'fact'
      const dt = document.createElement('dt')
      dt.textContent = field
      const dd = document.createElement('dd')
      const code = document.createElement('code')
      code.dataset.testid = `matched-proof-${branchId}-${field}`
      code.textContent = formatValue(fields[field])
      dd.append(code)
      wrap.append(dt, dd)
      proofGrid.append(wrap)
    }

    const decision = branchDecision(branch)
    const expected = expectedOutcome(snapshot?.run?.debit, decision)
    const observed = formatNumber(branch.finalObserver)
    const outcome = branchOutcome(branch, expected, observed)

    const meta = document.createElement('dl')
    meta.className = 'facts decision-meta'
    const metaRows = [
      ['Decision', decision ?? 'none'],
      ['Receipt', formatReceipt(branch.decisionReceipt)],
      ['Final observer', branch.finalObserver === null || branch.finalObserver === undefined ? 'unknown' : observed],
      ['Expected observer', expected === null ? 'unknown' : String(expected)],
    ]
    for (const step of branch.steps ?? []) {
      metaRows.push([step.stepId, step.state + ' · ' + (step.receipt ? JSON.stringify(step.receipt) : 'no receipt')])
    }
    for (const [label, value] of metaRows) {
      const wrap = document.createElement('div')
      wrap.className = 'fact'
      const dt = document.createElement('dt')
      dt.textContent = label
      const dd = document.createElement('dd')
      dd.textContent = value
      wrap.append(dt, dd)
      meta.append(wrap)
    }

    const outcomeLine = document.createElement('p')
    outcomeLine.className = 'decision-outcome'
    outcomeLine.dataset.testid = `decision-outcome-${branchId}`
    outcomeLine.dataset.match = outcome.key
    outcomeLine.textContent =
      `Observed ${observed} · expected ${expected === null ? 'unknown' : expected} · ${outcome.label}`

    row.append(head, proofGrid, meta, outcomeLine)

    const failure = branchFailure(snapshot, branch)
    if (failure) {
      const failureLine = document.createElement('p')
      failureLine.className = 'decision-failure'
      failureLine.dataset.testid = `branch-failure-${branchId}`
      const mismatchText = failure.mismatches.length > 0
        ? ` · mismatches: ${failure.mismatches.join(', ')}`
        : ''
      failureLine.textContent = `Failure: ${failure.reason}${mismatchText}`
      row.append(failureLine)
    }

    if (branch.state === 'verified') {
      const controls = document.createElement('div')
      controls.className = 'decision-controls'
      const select = document.createElement('select')
      select.dataset.testid = `decision-select-${branchId}`
      select.setAttribute('aria-label', `Decision for ${branchId}`)
      for (const action of decisionsFor(snapshot)) {
        const option = document.createElement('option')
        option.value = action
        option.textContent = action
        select.append(option)
      }
      const chosen = decisionsFor(snapshot).includes(state.decisionChoices[branchId])
        ? state.decisionChoices[branchId]
        : decisionsFor(snapshot)[0]
      select.value = chosen
      select.disabled = controlsDisabled
      select.addEventListener('change', () => {
        state.decisionChoices[branchId] = select.value
      })
      const button = document.createElement('button')
      button.type = 'button'
      button.className = 'btn primary'
      button.dataset.testid = `decide-button-${branchId}`
      button.textContent = 'Decide'
      button.disabled = controlsDisabled
      button.addEventListener('click', () => {
        const decision = select.value
        if (!decisionsFor(snapshot).includes(decision)) return
        state.decisionChoices[branchId] = decision
        state.staleNotice = ''
        state.pendingConfirm = { branchId, decision }
        render()
      })
      controls.append(select, button)
      row.append(controls)
    }
    return row
  }

  // Clears a pending decision confirmation when its branch is no longer
  // verified or already has a decision intent. With announce=true a visible
  // stale notice explains that the action was not sent.
  function invalidateStaleConfirm(snapshot, { announce = false } = {}) {
    const pending = state.pendingConfirm
    if (pending === null) return
    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches : []
    const branch = branches.find(item => isPlainObject(item) && item.branchId === pending.branchId)
    const intentSet = branch !== undefined && branch.decisionIntent !== null && branch.decisionIntent !== undefined
    if (branch && branch.state === 'verified' && !intentSet) return
    state.pendingConfirm = null
    if (announce) {
      const stateText = branch ? formatValue(branch.state) : 'missing'
      state.staleNotice =
        `State changed — branch ${pending.branchId} is now ${stateText}` +
        `${intentSet ? ' and already has a decision' : ''}. ` +
        `The pending ${pending.decision} action was not sent.`
    }
  }

  function renderDecisions(snapshot) {
    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches.slice() : []
    branches.sort((a, b) => String(a?.branchId ?? '').localeCompare(String(b?.branchId ?? '')))
    const stop = stoppedState(snapshot)
    const controlsDisabled = !state.connected || anyBusy() || activeOperation(snapshot) || stop.stopped

    if (state.pendingConfirm !== null) {
      const pending = state.pendingConfirm
      const branch = branches.find(item => isPlainObject(item) && item.branchId === pending.branchId)
      const intentSet = branch !== undefined && branch.decisionIntent !== null && branch.decisionIntent !== undefined
      if (!branch || branch.state !== 'verified' || intentSet || !decisionsFor(snapshot).includes(pending.decision) || stop.stopped) {
        state.pendingConfirm = null
      }
    }
    if (state.pendingConfirm !== null) {
      const pending = state.pendingConfirm
      const expected = expectedOutcome(snapshot?.run?.debit, pending.decision)
      els.confirmSummary.textContent =
        `Confirm ${pending.decision} on ${pending.branchId} — expected observer ${expected === null ? 'unknown' : expected}`
      els.decisionConfirm.hidden = false
      els.confirmDecide.disabled = controlsDisabled
      els.cancelDecide.disabled = false
    } else {
      els.decisionConfirm.hidden = true
      els.confirmSummary.textContent = ''
    }

    els.decisionsList.textContent = ''
    els.decisionsEmpty.hidden = branches.length > 0
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      els.decisionsList.append(buildDecisionRow(snapshot, branch, controlsDisabled))
    }
  }

  function buildComparisonRow({ node, state: stateName, action, expected, observed, matchKey, matchLabel, lineage }) {
    const tr = document.createElement('tr')
    tr.dataset.testid = `comparison-row-${node}`
    tr.dataset.node = node === 'source' ? 'source' : 'branch'
    tr.dataset.match = matchKey
    const cells = [
      ['node', node, null],
      ['state', stateName, null],
      ['action', action, null],
      ['expected', expected, null],
      ['observed', observed, null],
      ['match', matchLabel, null],
      ['lineage', lineage, 'lineage'],
    ]
    for (const [col, text, extraClass] of cells) {
      const td = document.createElement('td')
      td.dataset.col = col
      td.dataset.label = col
      if (extraClass) td.className = extraClass
      td.textContent = text
      tr.append(td)
    }
    return tr
  }

  function renderComparison(snapshot) {
    els.comparisonBody.textContent = ''
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    if (!run) return
    const reading = isContention(snapshot) ? sourceReading(snapshot) : run.openingAmount
    const opening = formatNumber(reading)
    const sourceMatch = reading === OPENING_AMOUNT
      ? { key: 'pass', label: 'PASS' }
      : { key: 'unknown', label: 'UNKNOWN' }
    els.comparisonBody.append(buildComparisonRow({
      node: 'source',
      state: formatValue(run.phase),
      action: 'open transaction',
      expected: String(OPENING_AMOUNT),
      observed: opening,
      matchKey: sourceMatch.key,
      matchLabel: sourceMatch.label,
      lineage: isContention(snapshot) ? JSON.stringify(run.source) : `source observer opening amount ${opening} · source VMs app ${formatValue(run.source?.app)}, db ${formatValue(run.source?.db)}`,
    }))

    const branches = Array.isArray(snapshot?.branches) ? snapshot.branches.slice() : []
    branches.sort((a, b) => String(a?.branchId ?? '').localeCompare(String(b?.branchId ?? '')))
    for (const branch of branches) {
      if (!isPlainObject(branch)) continue
      const decision = branchDecision(branch)
      const expected = expectedOutcome(run.debit, decision)
      const observed = formatNumber(branch.finalObserver)
      const outcome = branchOutcome(branch, expected, observed)
      els.comparisonBody.append(buildComparisonRow({
        node: formatValue(branch.branchId),
        state: formatValue(branch.state),
        action: decision ?? 'none',
        expected: expected === null ? 'unknown' : String(expected),
        observed,
        matchKey: outcome.key,
        matchLabel: outcome.label,
        lineage: branchLineage(snapshot, branch),
      }))
    }
  }

  function renderRecovery(snapshot) {
    const run = isPlainObject(snapshot?.run) ? snapshot.run : null
    const phase = run ? formatValue(run.phase) : 'none'
    els.recoveryPhase.textContent = phase
    els.recoveryPhase.dataset.state = phase
    const reconcileOp = latestOperationOfType(snapshot, 'reconcile')
    const resultState = reconcileOp ? formatValue(reconcileOp.state) : 'none'
    els.recoveryResult.textContent = resultState
    els.recoveryResult.dataset.state = resultState
    const errorText = reconcileOp && typeof reconcileOp.error === 'string' && reconcileOp.error.trim() !== ''
      ? reconcileOp.error
      : 'none'
    els.recoveryError.textContent = errorText
    els.recoveryError.dataset.state = reconcileOp && reconcileOp.error ? resultState : 'none'

    const issues = []
    const operations = Array.isArray(snapshot?.operations) ? snapshot.operations : []
    for (const operation of operations) {
      if (!isPlainObject(operation)) continue
      if (operation.state !== 'blocked' && operation.state !== 'unknown' && operation.state !== 'failed') continue
      const kind = isPlainObject(operation.payload) && typeof operation.payload.type === 'string'
        ? operation.payload.type
        : 'operation'
      const error = typeof operation.error === 'string' && operation.error.trim() !== ''
        ? operation.error
        : 'no error recorded'
      issues.push({
        text: `${kind} ${formatValue(operation.requestId)} is ${operation.state}: ${error}`,
        severity: operation.state,
        testid: 'recovery-issue',
      })
    }
    renderIssueList(els.recoveryIssues, issues)
  }

  function renderTeardown(snapshot) {
    const scope = buildTeardownScope(snapshot)
    els.teardownScope.textContent = ''
    if (scope.items.length === 0 && scope.notes.length === 0) {
      const li = document.createElement('li')
      li.textContent = 'unknown — no run loaded'
      els.teardownScope.append(li)
    }
    for (const item of scope.items) {
      const li = document.createElement('li')
      li.dataset.testid = 'teardown-scope-item'
      const tag = document.createElement('span')
      tag.className = 'tag'
      tag.textContent = item.kind
      const id = document.createElement('code')
      id.textContent = item.id
      const meta = document.createElement('span')
      meta.textContent = `${item.logicalName} · lifecycle ${item.lifecycle} · ${item.source}`
      li.append(tag, id, meta)
      els.teardownScope.append(li)
    }
    for (const note of scope.notes) {
      const li = document.createElement('li')
      li.dataset.severity = 'unknown'
      li.dataset.testid = 'teardown-scope-note'
      li.textContent = note
      els.teardownScope.append(li)
    }
    const destroyOp = latestOperationOfType(snapshot, 'destroy')
    const destroyState = destroyOp ? formatValue(destroyOp.state) : 'none'
    els.destroyStatus.textContent = destroyState
    els.destroyStatus.dataset.state = destroyState
    const destroyError = destroyOp && typeof destroyOp.error === 'string' && destroyOp.error.trim() !== ''
      ? destroyOp.error
      : 'none'
    els.destroyOpError.textContent = destroyError
  }

  function renderControls() {
    const snapshot = state.snapshot
    const connected = state.connected
    const active = activeOperation(snapshot)
    const stop = stoppedState(snapshot)
    const eligibility = forkEligibility(snapshot)
    const busy = anyBusy() || active

    els.initBtn.disabled = !connected || state.busy.init || stop.stopped
    $('export-report').disabled = !connected || !snapshot || !state.runId
    els.captureBtn.disabled = !connected || state.busy.capture || !snapshot || !state.runId || active || stop.stopped
    els.forkBtn.disabled = !connected || state.busy.fork || !eligibility.eligible || stop.stopped
    // Reconcile stays available while a queued/running operation is present:
    // stale operations after a coordinator crash can only be cleared this way.
    // If the operation is genuinely active the server answers 409 busy, which
    // is shown inline.
    els.reconcileButton.disabled = !connected || state.busy.reconcile || !snapshot || !state.runId
    const typed = els.destroyConfirm.value
    els.destroyButton.disabled = !connected || !snapshot || !state.runId || busy || typed !== state.runId

    if (!connected) {
      els.forkReason.textContent = 'Disconnected — reconnecting. Actions are disabled until the coordinator returns.'
      els.forkReason.dataset.state = 'blocked'
    } else if (!snapshot) {
      els.forkReason.textContent = eligibility.reasons.join('; ')
      els.forkReason.dataset.state = 'blocked'
    } else if (eligibility.eligible) {
      els.forkReason.textContent = 'Ready — checkpoint receipts are reciprocal and the VM and disk mappings are complete.'
      els.forkReason.dataset.state = 'ready'
    } else {
      els.forkReason.textContent = `Fork disabled: ${eligibility.reasons.join('; ')}`
      els.forkReason.dataset.state = 'blocked'
    }
  }

  function renderStaleNotice() {
    if (state.staleNotice) {
      els.staleNotice.textContent = state.staleNotice
      els.staleNotice.hidden = false
    } else {
      els.staleNotice.textContent = ''
      els.staleNotice.hidden = true
    }
  }

  function render() {
    renderStatus()
    renderHealth()
    renderPreflight(state.snapshot)
    renderEvidence(state.snapshot)
    renderEvidenceIssues(state.snapshot)
    renderCapture(state.snapshot)
    renderBranches(state.snapshot)
    renderBanner(state.snapshot)
    renderStaleNotice()
    renderDecisions(state.snapshot)
    renderComparison(state.snapshot)
    renderRecovery(state.snapshot)
    renderTeardown(state.snapshot)
    renderControls()
  }

  // -------------------------------------------------------------------------
  // Actions
  // -------------------------------------------------------------------------

  async function onInit(event) {
    if (event) event.preventDefault()
    if (state.busy.init || !state.connected) return
    clearInline(els.initError)
    hideGlobalError()
    const runId = els.runId.value.trim()
    if (runId === '') {
      setInline(els.initError, 'Run id is required.')
      els.runId.focus()
      return
    }
    const debit = parseWholeNumber(els.debit.value)
    if (debit === null || debit < 1 || debit > 800) {
      setInline(els.initError, 'Debit must be a whole number between 1 and 800.')
      els.debit.focus()
      return
    }
    state.busy.init = true
    renderControls()
    try {
      await api('/v1/runs', {
        method: 'POST',
        body: {
          requestId: newRequestId(),
          runId,
          imageDigest: DEFAULT_IMAGE_DIGEST,
          clusterId: DEFAULT_CLUSTER_ID,
          ...($('workload').value === 'contention' ? {
            workload: 'contention',
            transport: $('transport')?.value ?? 'relay',
            source: { 'app-a': 'source-app-a', 'app-b': 'source-app-b', db: 'source-db' },
            sessions: APPS.map(id => ({ id, appId: id, dbId: 'db' })),
          } : { source: { ...DEFAULT_SOURCE } }),
          debit,
        },
      })
      await openRun(runId, { updateLocation: true })
      checkHealth()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.initError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.initError, messageOf(error))
      }
    } finally {
      state.busy.init = false
      render()
    }
  }

  async function onCapture(event) {
    if (event) event.preventDefault()
    if (state.busy.capture || !state.connected) return
    clearInline(els.captureError)
    if (!state.runId || !isPlainObject(state.snapshot) || !isPlainObject(state.snapshot.run)) {
      setInline(els.captureError, 'Load a run before capturing.')
      return
    }
    const name = els.captureName.value.trim()
    if (name === '') {
      setInline(els.captureError, 'Checkpoint name is required.')
      els.captureName.focus()
      return
    }
    const snapshot = state.snapshot
    const busy = snapshot.operations.some(op => isPlainObject(op) && (op.state === 'queued' || op.state === 'running'))
    if (busy) {
      setInline(els.captureError, 'Run is busy; wait for the current operation to finish.')
      return
    }
    state.busy.capture = true
    renderControls()
    try {
      await api(`/v1/runs/${encodeURIComponent(state.runId)}/captures`, {
        method: 'POST',
        body: {
          requestId: newRequestId(),
          expectedRevision: snapshot.run.revision,
          name,
        },
      })
      await refreshSnapshot()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.captureError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.captureError, messageOf(error))
        await refreshSnapshot()
      }
    } finally {
      state.busy.capture = false
      render()
    }
  }

  async function onFork(event) {
    if (event) event.preventDefault()
    if (state.busy.fork || !state.connected) return
    clearInline(els.forkError)
    const snapshot = state.snapshot
    const eligibility = forkEligibility(snapshot)
    if (!eligibility.eligible) {
      setInline(els.forkError, `Fork unavailable: ${eligibility.reasons.join('; ')}`)
      return
    }
    const count = parseWholeNumber(els.copies.value)
    if (count === null || count < 1 || count > 3) {
      setInline(els.forkError, 'Copies must be a whole number between 1 and 3.')
      els.copies.focus()
      return
    }
    const resolved = resolveCheckpointId(snapshot, state.runId, els.captureName.value.trim())
    if (resolved === null) {
      setInline(els.forkError, 'No ready checkpoint matches the latest capture operation.')
      return
    }
    state.busy.fork = true
    renderControls()
    try {
      await api(`/v1/runs/${encodeURIComponent(state.runId)}/forks`, {
        method: 'POST',
        body: {
          requestId: newRequestId(),
          expectedRevision: snapshot.run.revision,
          checkpointId: resolved.checkpointId,
          count,
        },
      })
      await refreshSnapshot()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.forkError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.forkError, messageOf(error))
        await refreshSnapshot()
      }
    } finally {
      state.busy.fork = false
      render()
    }
  }

  function cancelDecision() {
    state.pendingConfirm = null
    state.staleNotice = ''
    render()
  }

  async function confirmDecision() {
    const pending = state.pendingConfirm
    if (pending === null || state.busy.decision || !state.connected) return
    const snapshot = state.snapshot
    if (!state.runId || !isPlainObject(snapshot?.run)) return
    if (stoppedState(snapshot).stopped || activeOperation(snapshot) || anyBusy()) return
    const branch = (Array.isArray(snapshot.branches) ? snapshot.branches : [])
      .find(item => isPlainObject(item) && item.branchId === pending.branchId)
    const intentSet = branch !== undefined && branch.decisionIntent !== null && branch.decisionIntent !== undefined
    if (!branch || branch.state !== 'verified' || intentSet) {
      invalidateStaleConfirm(snapshot, { announce: true })
      render()
      return
    }
    clearInline(els.decisionError)
    state.pendingConfirm = null
    state.staleNotice = ''
    state.busy.decision = true
    render()
    try {
      await api(
        `/v1/runs/${encodeURIComponent(state.runId)}/branches/${encodeURIComponent(pending.branchId)}/decisions`,
        {
          method: 'POST',
          body: {
            requestId: newRequestId(),
            expectedRevision: snapshot.run.revision,
            decision: pending.decision,
          },
        },
      )
      await refreshSnapshot()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.decisionError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.decisionError, messageOf(error))
        await refreshSnapshot()
      }
    } finally {
      state.busy.decision = false
      render()
    }
  }

  async function onReconcile() {
    if (state.busy.reconcile || !state.connected) return
    clearInline(els.reconcileInlineError)
    const snapshot = state.snapshot
    if (!state.runId || !isPlainObject(snapshot?.run)) {
      setInline(els.reconcileInlineError, 'Load a run before reconciling.')
      return
    }
    state.busy.reconcile = true
    render()
    try {
      await api(`/v1/runs/${encodeURIComponent(state.runId)}/reconcile`, {
        method: 'POST',
        body: {
          requestId: newRequestId(),
          expectedRevision: snapshot.run.revision,
        },
      })
      await refreshSnapshot()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.reconcileInlineError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.reconcileInlineError, messageOf(error))
        await refreshSnapshot()
      }
    } finally {
      state.busy.reconcile = false
      render()
    }
  }

  async function onDestroy(event) {
    if (event) event.preventDefault()
    if (state.busy.destroy || !state.connected) return
    clearInline(els.destroyError)
    const snapshot = state.snapshot
    const runId = state.runId
    if (!runId || !isPlainObject(snapshot?.run)) {
      setInline(els.destroyError, 'Load a run before destroying.')
      return
    }
    const typed = els.destroyConfirm.value
    if (typed !== runId) {
      setInline(els.destroyError, 'Type the exact run id to confirm destroy.')
      els.destroyConfirm.focus()
      return
    }
    if (activeOperation(snapshot) || anyBusy()) {
      setInline(els.destroyError, 'Run is busy; wait for the current operation to finish.')
      return
    }
    state.busy.destroy = true
    render()
    try {
      await api(`/v1/runs/${encodeURIComponent(runId)}/destroy`, {
        method: 'POST',
        body: {
          requestId: newRequestId(),
          expectedRevision: snapshot.run.revision,
          confirm: typed,
        },
      })
      await refreshSnapshot()
    } catch (error) {
      if (isNetworkError(error)) {
        setInline(els.destroyError, 'Network error — the coordinator is unreachable. Reconnecting…')
        state.health = 'down'
        renderHealth()
        setConnected(false)
        scheduleReconnect()
      } else {
        setInline(els.destroyError, messageOf(error))
        await refreshSnapshot()
      }
    } finally {
      state.busy.destroy = false
      render()
    }
  }

  // -------------------------------------------------------------------------
  // Boot
  // -------------------------------------------------------------------------

  async function exportReport() {
    const runId = state.runId
    if (!runId || !state.connected) return
    clearInline($('report-error'))
    try {
      const report = await api(`/v1/runs/${encodeURIComponent(runId)}/report`)
      const json = JSON.stringify(report, null, 2)
      if (report?.redacted !== true || report.run?.id !== runId || (secret && json.includes(secret))) {
        throw new Error('Could not verify the redacted report.')
      }
      const url = URL.createObjectURL(new Blob([json], { type: 'application/json' }))
      const link = document.createElement('a')
      link.href = url
      link.download = `fission-${runId.replace(/[^a-zA-Z0-9_-]/g, '_')}-r${report.revision}.json`
      link.click()
      setTimeout(() => URL.revokeObjectURL(url), 1000)
    } catch (error) {
      setInline($('report-error'), messageOf(error))
    }
  }

  function bindEvents() {
    $('export-report').addEventListener('click', exportReport)
    $('workload').addEventListener('change', syncWorkload)
    els.sourceForm.addEventListener('submit', onInit)
    els.captureForm.addEventListener('submit', onCapture)
    els.forkForm.addEventListener('submit', onFork)
    els.confirmDecide.addEventListener('click', confirmDecision)
    els.cancelDecide.addEventListener('click', cancelDecision)
    els.reconcileButton.addEventListener('click', onReconcile)
    els.destroyForm.addEventListener('submit', onDestroy)
    els.destroyConfirm.addEventListener('input', renderControls)
    window.addEventListener('offline', handleOffline)
    window.addEventListener('online', handleOnline)
    window.addEventListener('hashchange', () => {
      const match = /^#run=(.+)$/.exec(location.hash || '')
      if (!match) return
      let runId = match[1]
      try {
        runId = decodeURIComponent(runId)
      } catch {}
      if (runId && runId !== state.runId) openRun(runId)
    })
  }

  async function boot() {
    els.apiBase.textContent = location.origin
    bindEvents()
    render()
    const healthy = await checkHealth()
    setConnected(healthy)
    if (!healthy) scheduleReconnect()
    const initial = runIdFromLocation()
    if (initial) {
      els.runId.value = initial
      await openRun(initial)
    } else {
      render()
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot, { once: true })
  } else {
    boot()
  }
})()
