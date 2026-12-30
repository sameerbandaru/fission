// F92: Authorized live framed-contention verification runner.
// Requires explicit FISSION_F92_AUTHORIZED=1, --run-id, matching --confirm-live,
// and live Virtax/image env vars. Never prints secrets. Writes sanitized evidence.
import { randomBytes } from 'node:crypto'
import { existsSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { connect } from 'virtax'
import { createApiServer } from '../server/api/server.mjs'
import { main } from '../server/cli/cli.mjs'
import { createCoordinator } from '../server/coordinator.mjs'
import {
  compareFramedReleased,
  sanitizeFramedProof,
  verifyFramedCutProof,
  verifyFramedReleasedState,
} from '../server/domain/framed.mjs'
import { collectFramedReleasedState } from '../server/operations/framed-capture.mjs'
import { openStore } from '../server/store/store.mjs'
import { createAdapter } from '../server/virtax/adapter.mjs'
import { compareSnapshots, snapshot as inventorySnapshot, validateSnapshot } from './inventory.mjs'

const REQUIRED_ENV = ['VIRTAX_API', 'VIRTAX_API_KEY', 'FISSION_PHASE7_IMAGE']
const ENDINGS = [
  ['a-commit-b-commit', 600],
  ['a-rollback-b-commit', 700],
  ['cancel-b-a-commit', 900],
]

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function messageOf(error) {
  return error instanceof Error ? error.message : String(error)
}

export function parseArgs(argv) {
  const args = {
    dryRun: false,
    runId: null,
    confirmLive: null,
    report: 'docs/evidence/F92-live-virtax-framed.json',
    isolationPort: 18900,
  }
  for (let index = 0; index < argv.length; index += 1) {
    const token = argv[index]
    if (token === '--dry-run') args.dryRun = true
    else if (token === '--run-id') args.runId = argv[++index] ?? null
    else if (token === '--confirm-live') args.confirmLive = argv[++index] ?? null
    else if (token === '--report') args.report = argv[++index] ?? null
    else if (token === '--isolation-port') args.isolationPort = Number(argv[++index])
    else throw new Error(`unknown argument: ${token}`)
  }
  if (!Number.isInteger(args.isolationPort) || args.isolationPort < 1024 || args.isolationPort > 65000) {
    throw new Error('--isolation-port must be an integer between 1024 and 65000')
  }
  return args
}

export function validateConfig(args, env = process.env) {
  const errors = []
  const missingEnv = REQUIRED_ENV.filter(name => typeof env[name] !== 'string' || env[name].trim() === '')
  if (!args.dryRun) {
    if (env.FISSION_F92_AUTHORIZED !== '1') {
      errors.push('live run requires explicit FISSION_F92_AUTHORIZED=1 (owner authorization)')
    }
    if (typeof args.runId !== 'string' || args.runId.trim() === '') {
      errors.push('live run requires --run-id <id>')
    }
    if (args.confirmLive !== args.runId) {
      errors.push('--confirm-live must equal --run-id')
    }
    for (const name of missingEnv) errors.push(`missing environment variable ${name}`)
    if (typeof args.report !== 'string' || args.report.trim() === '') {
      errors.push('--report path is required')
    } else if (existsSync(args.report)) {
      errors.push(`evidence path already exists and will not be overwritten: ${args.report}`)
    }
  }
  return {
    ok: errors.length === 0,
    errors,
    missingEnv,
    plan: {
      live: !args.dryRun,
      runId: args.runId,
      imageConfigured: !missingEnv.includes('FISSION_PHASE7_IMAGE'),
      virtaxApiConfigured: !missingEnv.includes('VIRTAX_API'),
      apiKeyConfigured: !missingEnv.includes('VIRTAX_API_KEY'),
      registryCredentialConfigured: typeof env.FISSION_REGISTRY_CREDENTIAL === 'string' &&
        env.FISSION_REGISTRY_CREDENTIAL.length > 0,
      report: args.report,
      isolationPort: args.isolationPort,
      requiredEnv: REQUIRED_ENV,
    },
  }
}

function runIdOrThrow(args) {
  if (typeof args.runId === 'string' && args.runId.trim() !== '') return args.runId.trim()
  return `f92-${randomBytes(4).toString('hex')}`
}

async function execJson(client, vm, script, timeout = 20) {
  const result = await client.machine.exec(vm, ['python3', '-c', script], { timeout })
  if (result.code !== 0) {
    throw new Error(`guest exec failed on ${vm}: ${Buffer.from(result.errors ?? []).toString().trim()}`)
  }
  return JSON.parse(Buffer.from(result.output ?? []).toString().trim())
}

async function execShell(client, vm, script, timeout = 20) {
  const result = await client.machine.exec(vm, ['sh', '-c', script], { timeout })
  if (result.code !== 0) {
    throw new Error(`guest shell failed on ${vm}: ${Buffer.from(result.errors ?? []).toString().trim()}`)
  }
}

async function publicExposure(client) {
  const [ports, hosts] = await Promise.all([client.port.list(), client.host.list()])
  return {
    publicPorts: Array.isArray(ports) ? ports.length : null,
    publicHosts: Array.isArray(hosts) ? hosts.length : null,
    portIds: Array.isArray(ports) ? ports.map(p => p.id) : [],
    hostIds: Array.isArray(hosts) ? hosts.map(h => h.id) : [],
  }
}

async function runIsolation(client, groups, basePort) {
  const ips = groups.map(g => g.ip)
  for (let i = 0; i < groups.length; i += 1) {
    const port = basePort + i
    const script = [
      'import socket',
      `s = socket.create_server(("0.0.0.0", ${port}))`,
      's.settimeout(60)',
      'for _ in range(2):',
      '    try:',
      '        c, _ = s.accept()',
      `        c.sendall(b"group${i}")`,
      '        c.close()',
      '    except Exception:',
      '        break',
      's.close()',
    ].join('\n')
    const b64 = Buffer.from(script).toString('base64')
    await execShell(client, groups[i].dbVm,
      `echo ${b64} | base64 -d > /tmp/iso_${i}.py && (nohup python3 /tmp/iso_${i}.py >/dev/null 2>&1 &)`)
  }
  await new Promise(resolve => setTimeout(resolve, 500))
  const tests = []
  for (let i = 0; i < groups.length; i += 1) {
    for (const app of ['app-a', 'app-b']) {
      const targets = groups.map((g, j) => [g.ip, basePort + j, `group${j}`])
      const script = [
        'import socket, json',
        `targets = ${JSON.stringify(targets)}`,
        'answers = []',
        'for ip, port, label in targets:',
        '    try:',
        '        s = socket.create_connection((ip, port), timeout=1.5)',
        '        answers.append(s.recv(64).decode())',
        '        s.close()',
        '    except Exception as exc:',
        '        answers.append(type(exc).__name__)',
        'print(json.dumps(answers))',
      ].join('\n')
      const answers = await execJson(client, groups[i].vms[app], script)
      tests.push({ i, app, answers })
      if (answers[i] !== `group${i}`) {
        throw new Error(`isolation positive control failed for group ${i} ${app}: ${JSON.stringify(answers)}`)
      }
      for (let j = 0; j < groups.length; j += 1) {
        if (j === i) continue
        if (answers[j] === `group${j}` || answers[j] === `group${i}`) {
          throw new Error(`isolation negative control failed ${i}->${j}: ${JSON.stringify(answers)}`)
        }
      }
    }
  }
  return {
    ips,
    basePort,
    tests,
    method: 'Each DB listens on basePort + group index inside its private network; each app connects to every group IP. Own group answers, cross-group connections are rejected.',
  }
}

async function liveRun(args, env) {
  const runId = runIdOrThrow(args)
  const image = env.FISSION_PHASE7_IMAGE
  const registryCredential = env.FISSION_REGISTRY_CREDENTIAL ?? null
  const client = await connect({ endpoint: env.VIRTAX_API, apiKey: env.VIRTAX_API_KEY })
  const storePath = env.FISSION_STORE ?? join(tmpdir(), `${runId}-${Date.now()}.db`)
  const store = openStore(storePath)
  let api = null
  const commands = []
  let run = null
  let baseline = null
  const ownedIds = []
  const report = {
    task: 'F92',
    evidenceSource: 'live-virtax',
    date: new Date().toISOString(),
    scope: 'One integrated framed contention run: one genuine held PostgreSQL response frame on app-a with app-b blocked on app-a row lock, three isolated children, four independent releases, ordered endings.',
    build: null,
    commands,
    baseline: null,
    active: null,
    isolation: null,
    sourceProof: null,
    sourceRelease: null,
    beforeDecisions: [],
    decisions: [],
    final: null,
    report: null,
    cleanup: null,
    billing: {
      hostStatus: env.FISSION_F92_HOST_STATUS ?? 'unknown',
      reportedUsd: env.FISSION_F92_USD ?? null,
      usageComplete: false,
      note: 'Record host billing and spend separately; this runner never provisions or releases the boxd host.',
    },
    ok: false,
    failures: [],
  }
  let failurePath = null
  try {
    baseline = await inventorySnapshot(client, new Date())
    validateSnapshot(baseline)
    report.build = baseline.cluster.build
    report.baseline = baseline
    const baselineExposure = await publicExposure(client)
    report.baselinePublic = baselineExposure
    for (const kind of ['machines', 'disks', 'networks', 'points']) {
      if (baseline.resources[kind].length !== 0) {
        throw new Error(`baseline is not empty (${kind}=${baseline.resources[kind].length}); refusing live run`)
      }
    }
    if (baselineExposure.publicPorts !== 0 || baselineExposure.publicHosts !== 0) {
      throw new Error('baseline has public ports or hosts; refusing live run')
    }
    const adapter = createAdapter(client, { log: () => {} })
    const coordinator = createCoordinator({
      store, adapter, image, registryCredential, evidenceSource: 'live-virtax',
    })
    api = await createApiServer({
      store, dispatch: coordinator.dispatch, createRun: coordinator.provisionRun,
      evidenceSource: 'live-virtax',
    })
    const cliEnv = { FISSION_URL: api.url, FISSION_SECRET: api.secret }
    const cli = async (...cliArgs) => {
      commands.push(cliArgs.join(' '))
      let out = null
      let err = null
      const code = await main([...cliArgs, '--json'], {
        env: cliEnv,
        stdout: line => { out = line },
        stderr: line => { err = line },
      })
      if (code !== 0) throw new Error(`CLI ${cliArgs[0]} failed (${code}): ${err ?? ''}`)
      return JSON.parse(out)
    }
    const waitOp = async (operationId, expected = 'succeeded') => {
      const until = Date.now() + 300000
      for (;;) {
        const operation = store.getOperation(operationId)
        if (!['queued', 'running'].includes(operation.state)) {
          if (expected === 'succeeded' && operation.state !== 'succeeded') {
            throw new Error(`operation ${operationId} ${operation.state}: ${operation.error ?? ''}`)
          }
          return operation
        }
        if (Date.now() > until) throw new Error(`operation ${operationId} deadline exceeded`)
        await new Promise(resolve => setTimeout(resolve, 100))
      }
    }
    const mutate = async (...cliArgs) => {
      const out = await cli(...cliArgs)
      const operationId = out.operationId ?? out.operation?.requestId
      if (typeof operationId !== 'string') throw new Error(`CLI ${cliArgs[0]} returned no operationId`)
      const operation = await waitOp(operationId)
      return { out, operation, snapshot: store.snapshot(runId) }
    }

    await cli('init', runId, '--workload', 'contention', '--transport', 'framed',
      '--image', image, '--cluster', baseline.cluster.build)
    run = store.getRun(runId)
    const sourceReady = store.events(runId).find(event => event.type === 'source.ready')
    if (!sourceReady?.data?.proof) throw new Error('source.ready proof missing')
    const sourceProof = sourceReady.data.proof
    const sourceCheck = verifyFramedCutProof(sourceProof, { phases: ['open'] })
    if (!sourceCheck.ok) throw new Error(`source proof rejected: ${sourceCheck.errors.join('; ')}`)
    const topology = sourceReady.data.topology
    report.sourceProof = sanitizeFramedProof(sourceProof)
    ownedIds.push(topology.network, ...Object.values(topology.vms), ...Object.values(topology.disks))

    const cut = await mutate('capture', runId, '--name', 'framed-cut')
    const checkpoint = cut.snapshot.checkpoints.at(-1)
    if (!checkpoint || checkpoint.status !== 'ready') throw new Error('framed checkpoint not ready')
    const cutCheck = verifyFramedCutProof(checkpoint.sourceProof, { phases: ['sealed'] })
    if (!cutCheck.ok) throw new Error(`cut proof rejected: ${cutCheck.errors.join('; ')}`)
    const resumed = store.events(runId).findLast(event => event.type === 'source.resumed')
    if (resumed?.data?.released !== true || resumed.data.readResult !== 900) {
      throw new Error('source release evidence missing')
    }
    const sourceLike = { transport: 'framed', resources: { vms: { ...run.source } } }
    const sourceReleased = await collectFramedReleasedState({ adapter, source: sourceLike })
    if (!sourceReleased.verification.ok) {
      throw new Error(`source released state rejected: ${sourceReleased.verification.errors.join('; ')}`)
    }
    const sourceCompare = compareFramedReleased(sourceProof, sourceReleased.state)
    if (!sourceCompare.match) throw new Error(`source release drifted: ${sourceCompare.mismatches.join('; ')}`)
    if (sourceReleased.state.readResult !== 900) throw new Error('source read result is not 900')
    const sourceAppA = await adapter.contentionRpc(run.source['app-a'], 'status')
    if (sourceAppA.queryState !== 'done' || sourceAppA.queryResult !== 900) {
      throw new Error('source app-a read did not complete with 900')
    }
    report.sourceRelease = {
      readResult: 900,
      proof: sanitizeFramedProof(sourceReleased.state.proof),
      receipts: sourceReleased.state.receipts,
    }

    const fork = await mutate('fork', 'framed-cut', '--copies', '3', '--run', runId)
    const branches = fork.snapshot.branches.slice().sort((a, b) => a.branchId.localeCompare(b.branchId))
    if (branches.length !== 3 || branches.some(b => b.state !== 'verified')) {
      throw new Error('fork did not verify three children')
    }
    for (const branch of branches) {
      ownedIds.push(branch.networkId, ...Object.values(branch.mapping.vms), ...Object.values(branch.mapping.disks))
    }
    const active = await adapter.inventorySnapshot(new Date())
    validateSnapshot(active)
    const activeExposure = await publicExposure(client)
    if (activeExposure.publicPorts !== 0 || activeExposure.publicHosts !== 0) {
      throw new Error('public exposure appeared during the run')
    }
    const running = active.resources.machines.filter(m => m.phase === 'running')
    const networks = active.resources.networks
    const points = active.resources.points
    const expectedVms = [topology.vms, ...branches.map(b => b.mapping.vms)].flatMap(v => Object.values(v))
    const expectedNetworks = [topology.network, ...branches.map(b => b.mapping.network)]
    if (running.length !== 12 || !expectedVms.every(id => running.some(m => m.id === id))) {
      throw new Error(`expected 12 running VMs, observed ${running.length}`)
    }
    if (networks.length !== 4 || !expectedNetworks.every(id => networks.some(n => n.id === id))) {
      throw new Error(`expected 4 networks, observed ${networks.length}`)
    }
    if (points.length !== 3 || points.some(p => p.ready !== true)) {
      throw new Error(`expected 3 ready points, observed ${points.length}`)
    }
    report.active = active
    report.activePublic = activeExposure

    for (const branch of branches) {
      const child = await collectFramedReleasedState({
        adapter, source: { transport: 'framed', resources: { vms: branch.mapping.vms } },
      })
      if (!child.verification.ok) {
        throw new Error(`child ${branch.branchId} rejected: ${child.verification.errors.join('; ')}`)
      }
      const compare = compareFramedReleased(sourceProof, child.state)
      if (!compare.match) {
        throw new Error(`child ${branch.branchId} drifted: ${compare.mismatches.join('; ')}`)
      }
      const appA = await adapter.contentionRpc(branch.mapping.vms['app-a'], 'status')
      const appB = await adapter.contentionRpc(branch.mapping.vms['app-b'], 'status')
      const balance = await adapter.contentionRpc(branch.mapping.vms.db, 'balance')
      const receipt = child.state.receipts.endpoints['app-a'].app
      if (appA.queryState !== 'done' || appA.queryResult !== 900 ||
        appB.queryState !== 'running' || balance !== 1000 ||
        receipt.releaseCount !== 1 || receipt.releasedReadyT !== 1) {
        throw new Error(`child ${branch.branchId} pre-decision state invalid`)
      }
      report.beforeDecisions.push({
        branchId: branch.branchId,
        network: branch.mapping.network,
        vms: branch.mapping.vms,
        disks: branch.mapping.disks,
        points: branch.mapping.points,
        readResult: 900,
        releaseCount: receipt.releaseCount,
        observerBalance: balance,
        proof: sanitizeFramedProof(child.state.proof),
      })
    }

    const groups = [
      { label: 'source', dbVm: topology.vms.db, vms: topology.vms, ip: topology.ip },
      ...branches.map((branch, index) => ({
        label: `group${index + 1}`, dbVm: branch.mapping.vms.db,
        vms: branch.mapping.vms, ip: branch.mapping.ip,
      })),
    ]
    report.isolation = {
      ...(await runIsolation(client, groups, args.isolationPort)),
      publicPorts: activeExposure.publicPorts,
      publicHosts: activeExposure.publicHosts,
    }

    const resolved = []
    for (let index = 0; index < branches.length; index += 1) {
      const branch = branches[index]
      const [ending, expectedBalance] = ENDINGS[index]
      const decided = await mutate('decide', branch.branchId, ending, '--run', runId)
      const childBalance = await adapter.contentionRpc(branch.mapping.vms.db, 'balance')
      const proof = branch.matchedProof
      const graph = await adapter.contentionRpc(
        branch.mapping.vms.db, 'lock_graph',
        [proof.blocker.backendPid, proof.waiter.backendPid],
      )
      const backends = [
        await adapter.contentionRpc(branch.mapping.vms.db, 'backend_state', String(proof.blocker.backendPid)),
        await adapter.contentionRpc(branch.mapping.vms.db, 'backend_state', String(proof.waiter.backendPid)),
      ]
      const sourceBalance = await adapter.contentionRpc(run.source.db, 'balance')
      const sourceState = await adapter.contentionRpc(
        run.source.db, 'contention_state',
        sourceProof.blocker.backendPid, sourceProof.waiter.backendPid,
        sourceProof.blocker.xid, sourceProof.waiter.xid,
        sourceProof.waiter.registeredQueryHash, 'account',
      )
      if (childBalance !== expectedBalance) {
        throw new Error(`child ${branch.branchId} observer ${childBalance} != ${expectedBalance}`)
      }
      if (!isPlainObject(graph) || graph.summary?.edgeCount !== 0) {
        throw new Error(`child ${branch.branchId} still has a wait edge`)
      }
      if (backends.some(b => !b.exists || b.state !== 'idle' ||
        (b.backendXid !== null && b.backendXid !== undefined))) {
        throw new Error(`child ${branch.branchId} backend not idle without XID: ${JSON.stringify(backends)}`)
      }
      if (sourceBalance !== 1000 || !sourceState?.ok) {
        throw new Error(`source drifted after ${ending}: balance=${sourceBalance}, ok=${sourceState?.ok}`)
      }
      for (let sibling = 0; sibling < branches.length; sibling += 1) {
        const other = branches[sibling]
        const otherBalance = await adapter.contentionRpc(other.mapping.vms.db, 'balance')
        if (sibling <= index) {
          const want = ENDINGS[sibling][1]
          if (otherBalance !== want) {
            throw new Error(`resolved sibling ${other.branchId} observer ${otherBalance} != ${want}`)
          }
        } else if (otherBalance !== 1000) {
          throw new Error(`unresolved sibling ${other.branchId} observer ${otherBalance} != 1000`)
        }
      }
      resolved.push({ branchId: branch.branchId, ending, expectedBalance, observer: childBalance, state: decided.operation.state })
      report.decisions.push({
        branchId: branch.branchId, ending, expectedBalance, observer: childBalance,
        graphEdgeCount: graph.summary.edgeCount,
        backends: backends.map(b => ({ pid: b.pid, state: b.state, backendXid: b.backendXid ?? null })),
        sourceBalance, sourceEdgeCount: sourceState.graph?.summary?.edgeCount,
      })
    }

    const verify = await cli('verify', runId)
    if (verify.consistent !== true) throw new Error('CLI verify did not report consistent')
    const finalSnapshot = store.snapshot(runId)
    const finalSourceBalance = await adapter.contentionRpc(run.source.db, 'balance')
    const finalSourceState = await adapter.contentionRpc(
      run.source.db, 'contention_state',
      sourceProof.blocker.backendPid, sourceProof.waiter.backendPid,
      sourceProof.blocker.xid, sourceProof.waiter.xid,
      sourceProof.waiter.registeredQueryHash, 'account',
    )
    const finalChildren = []
    for (const branch of branches) {
      const balance = await adapter.contentionRpc(branch.mapping.vms.db, 'balance')
      const proof = branch.matchedProof
      const graph = await adapter.contentionRpc(
        branch.mapping.vms.db, 'lock_graph',
        [proof.blocker.backendPid, proof.waiter.backendPid],
      )
      const backends = [
        await adapter.contentionRpc(branch.mapping.vms.db, 'backend_state', String(proof.blocker.backendPid)),
        await adapter.contentionRpc(branch.mapping.vms.db, 'backend_state', String(proof.waiter.backendPid)),
      ]
      finalChildren.push({
        branchId: branch.branchId, balance,
        graphEdgeCount: graph.summary?.edgeCount,
        backends: backends.map(b => ({ pid: b.pid, state: b.state, backendXid: b.backendXid ?? null })),
      })
    }
    if (finalSourceBalance !== 1000 || !finalSourceState?.ok) {
      throw new Error('final source state is not blocked at 1000')
    }
    report.final = {
      at: new Date().toISOString(),
      source: { balance: finalSourceBalance, edgeCount: finalSourceState.graph?.summary?.edgeCount, proof: sanitizeFramedProof(sourceReleased.state.proof) },
      match: true,
      children: finalChildren,
    }
    const exported = await cli('report', runId)
    if (exported.run?.transport !== 'framed' || exported.run?.proofVersion !== 2 ||
      exported.outcomes?.source?.observer !== 1000 ||
      JSON.stringify(exported.outcomes?.branches?.map(b => b.finalObserver)) !== '[600,700,900]') {
      throw new Error('exported report does not match framed outcomes')
    }
    report.report = exported

    const destroy = await mutate('destroy', runId, '--confirm', runId)
    const after = await inventorySnapshot(client, new Date())
    validateSnapshot(after)
    const afterExposure = await publicExposure(client)
    const check = compareSnapshots(baseline, after)
    const unresolved = ownedIds.filter(id => {
      for (const kind of ['machines', 'disks', 'networks', 'points']) {
        if (after.resources[kind].some(item => item.id === id)) return true
      }
      return false
    })
    if (!check.match || unresolved.length > 0 || afterExposure.publicPorts !== 0 || afterExposure.publicHosts !== 0) {
      throw new Error(`cleanup verification failed: match=${check.match}, unresolved=${unresolved.join(',')}`)
    }
    report.cleanup = {
      destroyState: destroy.operation.state,
      after,
      check,
      unresolved,
      publicPortsAfter: afterExposure.publicPorts,
      publicHostsAfter: afterExposure.publicHosts,
    }
    report.ok = true
    return report
  } catch (error) {
    report.failures.push(messageOf(error))
    if (run && report.cleanup === null) {
      try {
        const out = await main(['destroy', runId, '--confirm', runId, '--json'], {
          env: { FISSION_URL: api?.url, FISSION_SECRET: api?.secret },
          stdout: () => {}, stderr: () => {},
        })
        const after = await inventorySnapshot(client, new Date())
        report.cleanup = {
          attemptedOnFailure: true,
          destroyExit: out,
          after,
          unresolved: ownedIds.filter(id => ['machines', 'disks', 'networks', 'points']
            .some(kind => after.resources[kind].some(item => item.id === id))),
        }
      } catch (cleanupError) {
        report.cleanup = {
          attemptedOnFailure: true,
          cleanupError: messageOf(cleanupError),
          unresolved: ownedIds,
        }
      }
    }
    throw error
  } finally {
    try { if (api) await api.close() } catch {}
    try { store.close() } catch {}
    try { await client.close() } catch {}
  }
}

async function mainEntry() {
  let args
  try {
    args = parseArgs(process.argv.slice(2))
  } catch (error) {
    console.error(JSON.stringify({ ok: false, error: messageOf(error) }))
    process.exit(2)
  }
  const config = validateConfig(args)
  if (args.dryRun) {
    console.log(JSON.stringify({ ok: config.ok, dryRun: true, plan: config.plan, errors: config.errors }, null, 2))
    process.exit(config.ok ? 0 : 2)
  }
  if (!config.ok) {
    console.error(JSON.stringify({ ok: false, errors: config.errors }))
    process.exit(2)
  }
  try {
    const report = await liveRun(args, process.env)
    writeFileSync(args.report, JSON.stringify(report, null, 2) + '\n')
    console.log(JSON.stringify({
      ok: true, report: args.report, runId: args.runId,
      decisions: report.decisions.map(d => [d.ending, d.observer]),
      cleanup: report.cleanup.check.match,
    }))
  } catch (error) {
    const failureReport = args.report.replace(/\.json$/, '-failure.json')
    try {
      if (!existsSync(failureReport)) {
        writeFileSync(failureReport, JSON.stringify({
          task: 'F92', evidenceSource: 'live-virtax', ok: false,
          runId: args.runId, failures: [messageOf(error)],
        }, null, 2) + '\n')
      }
    } catch {}
    console.error(JSON.stringify({ ok: false, error: messageOf(error) }))
    process.exit(1)
  }
}

if (process.argv[1] && process.argv[1].endsWith('live_framed_f92.mjs')) {
  mainEntry()
}
