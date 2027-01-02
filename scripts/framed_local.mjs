// F91. Local PostgreSQL, real framed guests and SQL, simulated Virtax resources.
// Three consecutive clean coordinator runs plus capture-fault and quarantine attempts.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { writeFileSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { setTimeout as sleep } from 'node:timers/promises'
import { createApiServer } from '../server/api/server.mjs'
import { main } from '../server/cli/cli.mjs'
import { createCoordinator } from '../server/coordinator.mjs'
import { FRAMED_PARTICIPANTS, setupFramedContentionSource } from '../server/operations/framed-capture.mjs'
import { openStore } from '../server/store/store.mjs'

function startGuests() {
  const child = spawn('python', ['-X', 'faulthandler', '-u', '-m', 'scripts.framed_local'], {
    stdio: ['pipe', 'pipe', 'inherit'],
  })
  const pending = new Map()
  let seq = 0
  const closed = once(child, 'close')
  child.on('close', () => {
    for (const { reject } of pending.values()) reject(new Error('local framed guest process exited'))
  })
  createInterface({ input: child.stdout }).on('line', line => {
    if (!line.startsWith('F91 ')) return
    const [id, error, result] = JSON.parse(line.slice(4))
    const call = pending.get(id)
    pending.delete(id)
    if (error) call.reject(new Error(error))
    else call.resolve(result)
  })
  return {
    call(vm, op, ...args) {
      const [group, role] = vm.split('/')
      return new Promise((resolve, reject) => {
        const id = ++seq
        const timeout = setTimeout(() => reject(new Error('guest timeout ' + op)), op === 'create' ? 180000 : 30000)
        pending.set(id, {
          resolve(value) { clearTimeout(timeout); resolve(value) },
          reject(error) { clearTimeout(timeout); reject(error) },
        })
        child.stdin.write(JSON.stringify([id, group, role, op, args]) + '\n')
      })
    },
    async close() {
      child.stdin.end()
      const [code] = await closed
      assert.equal(code, 0, 'guest process or PostgreSQL cleanup failed')
    },
  }
}

function virtualRpc(call, nativeProof, sourceProof, options = {}) {
  const roles = ['blocker', 'waiter']
  const native = {
    blocker: nativeProof.blocker,
    waiter: nativeProof.waiter,
  }
  const source = {
    blocker: sourceProof.blocker,
    waiter: sourceProof.waiter,
  }
  const localPid = pid => {
    const role = roles.find(r => source[r].backendPid === Number(pid))
    assert.ok(role, 'unexpected backend')
    return native[role].backendPid
  }
  const guestPid = pid => {
    const role = roles.find(r => native[r].backendPid === pid)
    assert.ok(role, 'unregistered backend')
    return source[role].backendPid
  }
  return async (vm, op, ...args) => {
    const roleFromVm = vm.endsWith('/app-a') ? 'blocker' : vm.endsWith('/app-b') ? 'waiter' : null
    if (op === 'status' && roleFromVm) {
      const result = await call(vm, op, ...args)
      for (const key of ['backendPid', 'xid', 'appPid', 'nonce', 'tempUuid']) {
        assert.equal(result[key], native[roleFromVm][key], `${vm} native ${key}`)
        result[key] = source[roleFromVm][key]
      }
      if (options.wrongNonce && roleFromVm === 'blocker') result.nonce = 'f'.repeat(32)
      return result
    }
    if (op === 'backend_state') {
      const result = await call(vm, op, localPid(args[0]))
      if (result.exists) result.pid = guestPid(result.pid)
      return result
    }
    if (op === 'cancel_backend') return call(vm, op, localPid(args[0]))
    if (op === 'lock_graph') {
      const result = await call(vm, op, args[0].map(localPid))
      const sessions = {}
      for (const [pid, session] of Object.entries(result.sessions)) {
        const mapped = guestPid(Number(pid))
        sessions[mapped] = {
          ...session, pid: mapped,
          blockingPids: session.blockingPids.map(guestPid),
        }
      }
      result.sessions = sessions
      result.trackedPids = result.trackedPids.map(guestPid)
      result.summary.blockedPids = result.summary.blockedPids.map(guestPid)
      result.edges = result.edges.map(e => ({ blocker: guestPid(e.blocker), waiter: guestPid(e.waiter) }))
      return result
    }
    if (op !== 'contention_state') return call(vm, op, ...args)
    for (const [i, role] of roles.entries()) {
      args[i] = localPid(args[i])
      assert.equal(args[i + 2], source[role].xid)
      args[i + 2] = native[role].xid
    }
    const result = await call(vm, op, ...args)
    assert.equal(result.ok, true, `${vm} native PostgreSQL wait proof failed: ${result.errors.join(', ')}`)
    const { graph } = result
    const sessions = {}
    for (const role of roles) {
      const pid = source[role].backendPid
      const xid = String(source[role].xid)
      const session = graph.sessions[native[role].backendPid]
      assert.equal(session.backendXid, String(native[role].xid))
      sessions[pid] = {
        ...session, pid, backendXid: xid,
        blockingPids: session.blockingPids.map(guestPid),
      }
      Object.assign(result.identities[role], { backendPid: pid, backendXid: xid })
    }
    graph.sessions = sessions
    graph.summary.blockedPids = graph.summary.blockedPids.map(guestPid)
    graph.edges = graph.edges.map(e => ({ blocker: guestPid(e.blocker), waiter: guestPid(e.waiter) }))
    result.expectedEdge = graph.edges[0]
    return result
  }
}

function localAdapter(call, options = {}) {
  const live = { machines: [], disks: [], networks: [], points: [] }
  const groups = new Map()
  const virtual = new Map()
  const physical = { contentionRpc: call }
  const state = { sourceProof: null }
  const remove = list => id => {
    const index = list.findIndex(item => item.id === id)
    assert.notEqual(index, -1)
    list.splice(index, 1)
  }
  let childIndex = 0
  return {
    state,
    inventory: () => structuredClone(live),
    inventorySnapshot: at => ({
      version: 1, at: at.toISOString(), cluster: { leader: 'test', build: 'local', totals: {} },
      nodes: [], resources: structuredClone(live),
    }),
    removeMachine: remove(live.machines), removeDisk: remove(live.disks),
    removePoint: remove(live.points), removeNetwork: remove(live.networks),
    readNet: vm => ({ network: vm.split('/')[0], egress: false }),
    capture(of) {
      const point = { id: 'point-' + of, of, ready: true, disks: { boot: 'boot-' + of } }
      live.points.push(point)
      return point
    },
    waitReady: point => point,
    getPoint: id => live.points.find(p => p.id === id),
    linkContention: group => call(group.resources.vms.db, 'link'),
    contentionRpc(vm, ...args) {
      return (virtual.get(vm.split('/')[0]) ?? call)(vm, ...args)
    },
    async createContentionGroup({ label, onResource, points, transport }) {
      assert.equal(transport, 'framed')
      const resources = { network: label, vms: {}, disks: {}, points: {} }
      const group = {
        resources, ip: '127.0.0.1', transport: 'framed', proofVersion: 2,
        sessions: [{ id: 'app-a', appId: 'app-a', dbId: 'db' }, { id: 'app-b', appId: 'app-b', dbId: 'db' }],
      }
      groups.set(label, group)
      live.networks.push({ id: label })
      onResource({ kind: 'network', id: label })
      for (const role of FRAMED_PARTICIPANTS) {
        const vm = label + '/' + role
        resources.vms[role] = vm
        resources.disks[role] = 'disk-' + vm
        live.disks.push({ id: resources.disks[role] })
        live.machines.push({ id: vm })
        onResource({ kind: 'disk', role, id: resources.disks[role] })
        onResource({ kind: 'vm', role, id: vm })
        if (points) resources.points[role] = points[role].id
      }
      await call(resources.vms.db, 'create')
      if (points) {
        childIndex += 1
        const native = await setupFramedContentionSource({ adapter: physical, source: group })
        assert.ok(state.sourceProof, 'source proof must be recorded before child setup')
        const sourceHeld = state.sourceProof.heldFrame
        const nativeHeld = native.proof.heldFrame
        assert.equal(nativeHeld.length, sourceHeld.length, `${label} held frame length`)
        assert.equal(nativeHeld.digest, sourceHeld.digest, `${label} held frame digest`)
        // Seal at epoch 1 then resume with a fresh link (generation 2), like a restored point.
        const gens = { 'app-a': 1, 'app-b': 1 }
        for (const sid of ['app-a', 'app-b']) {
          await call(resources.vms[sid], 'arm', '1', String(gens[sid]))
          await call(resources.vms.db, 'arm_session', sid, '1', String(gens[sid]))
        }
        await Promise.all([
          call(resources.vms['app-a'], 'seal', '1'),
          call(resources.vms['app-b'], 'seal', '1'),
          call(resources.vms.db, 'seal_session', 'app-a', '1'),
          call(resources.vms.db, 'seal_session', 'app-b', '1'),
        ])
        await call(resources.vms.db, 'link')
        virtual.set(label, virtualRpc(call, native.proof, state.sourceProof, {
          wrongNonce: options.wrongNonceChild === childIndex,
        }))
      }
      return group
    },
    async observe(resolved) {
      const balances = []
      for (const [label, group] of groups) {
        const { vms } = group.resources
        balances.push(await call(vms.db, 'balance'))
        if (resolved.has(label)) {
          for (const role of ['app-a', 'app-b']) {
            const { backendPid } = await call(vms[role], 'status')
            const backend = await call(vms.db, 'backend_state', backendPid)
            assert.equal(backend.state, 'idle')
            assert.equal(backend.backendXid, null)
          }
        } else {
          const proof = state.sourceProof
          const result = await this.contentionRpc(
            vms.db, 'contention_state',
            proof.blocker.backendPid, proof.waiter.backendPid,
            proof.blocker.xid, proof.waiter.xid,
            proof.waiter.registeredQueryHash, 'account',
          )
          assert.equal(result.ok, true, `${label} wait proof: ${result.errors.join(', ')}`)
        }
      }
      return balances
    },
  }
}

async function runAttempt({ name, captureFailAt = null, wrongNonceChild = null } = {}) {
  const guests = startGuests()
  const store = openStore(':memory:')
  let api
  try {
    const adapter = localAdapter(guests.call, { wrongNonceChild })
    const coordinator = createCoordinator({
      store, adapter, image: 'local-test', captureFailAt,
      evidenceSource: 'simulated',
    })
    api = await createApiServer({
      store, dispatch: coordinator.dispatch, createRun: coordinator.provisionRun,
      evidenceSource: 'simulated',
    })
    const env = { FISSION_URL: api.url, FISSION_SECRET: api.secret }
    const cli = async (...args) => {
      let out, error
      const code = await main([...args, '--json'], {
        env, stdout: line => { out = line }, stderr: line => { error = line },
      })
      assert.equal(code, 0, error ?? 'CLI failed: ' + args[0])
      return JSON.parse(out)
    }
    const waitOp = async (expected = 'succeeded') => {
      const until = Date.now() + 240000
      for (;;) {
        const snapshot = await cli('inspect', 'locks')
        const op = snapshot.operations.at(-1)
        if (!['queued', 'running'].includes(op.state)) {
          if (expected === 'succeeded') assert.equal(op.state, 'succeeded', op.error ?? 'operation failed')
          return { snapshot, op }
        }
        assert.ok(Date.now() < until, 'operation deadline')
        await sleep(50)
      }
    }
    const mutate = async (...args) => {
      await cli(...args)
      return waitOp()
    }
    await cli('init', 'locks', '--workload', 'contention', '--transport', 'framed')
    const sourceReady = store.events('locks').find(e => e.type === 'source.ready')
    assert.ok(sourceReady?.data?.proof?.transport === 'framed')
    adapter.state.sourceProof = sourceReady.data.proof

    if (captureFailAt !== null) {
      await cli('capture', 'locks', '--name', 'fault')
      const { op } = await waitOp('any')
      assert.ok(['failed', 'blocked'].includes(op.state), 'capture fault must not succeed')
      const faultSnapshot = store.snapshot('locks')
      const checkpoint = faultSnapshot.checkpoints.at(-1)
      assert.ok(checkpoint, 'capture fault must leave an epoch record')
      assert.notEqual(checkpoint.status, 'ready')
      assert.equal(faultSnapshot.branches.length, 0)
      await mutate('destroy', 'locks', '--confirm', 'locks')
      assert.ok(Object.values(adapter.inventory()).every(list => list.length === 0))
      return { name, kind: 'capture-fault', captureFailAt, operationState: op.state, checkpointStatus: checkpoint.status, cleanup: 'empty' }
    }

    const cut = await mutate('capture', 'locks', '--name', 'blocked')
    const checkpoint = cut.snapshot.checkpoint
    assert.equal(checkpoint.status, 'ready')
    assert.equal(checkpoint.sourceProof.transport, 'framed')
    assert.equal(checkpoint.sourceProof.heldFrame.length, 6)
    assert.equal(checkpoint.sourceProof.receipts.transport, 'framed')
    const resumed = store.events('locks').findLast(e => e.type === 'source.resumed')
    assert.equal(resumed.data.released, true)
    assert.equal(resumed.data.readResult, 900)
    let fork
    if (wrongNonceChild !== null) {
      await cli('fork', 'blocked', '--copies', '3', '--run', 'locks')
      fork = await waitOp('any')
    } else {
      fork = await mutate('fork', 'blocked', '--copies', '3', '--run', 'locks')
    }
    const states = fork.snapshot.branches.map(b => b.state)
    if (wrongNonceChild !== null) {
      assert.deepEqual(states, ['verified', 'quarantined', 'verified'])
      const bad = fork.snapshot.branches.find(b => b.state === 'quarantined')
      let failed = false
      try {
        await cli('decide', bad.branchId, 'a-commit-b-commit', '--run', 'locks')
      } catch {
        failed = true
      }
      if (!failed) {
        const { op } = await waitOp('any')
        assert.notEqual(op.state, 'succeeded')
      }
      await mutate('destroy', 'locks', '--confirm', 'locks')
      assert.ok(Object.values(adapter.inventory()).every(list => list.length === 0))
      return { name, kind: 'quarantine', branches: states, cleanup: 'empty' }
    }
    assert.deepEqual(states, ['verified', 'verified', 'verified'])
    for (const branch of fork.snapshot.branches) {
      assert.equal(branch.matchedProof.released, true)
      assert.equal(branch.matchedProof.readResult, 900)
      assert.equal(branch.matchedProof.releaseCount, 1)
    }
    const resolved = new Set()
    const expected = [1000, 1000, 1000, 1000]
    assert.deepEqual(await adapter.observe(resolved), expected)
    for (const [branch, ending, balance] of [
      ['A', 'a-commit-b-commit', 600],
      ['B', 'a-rollback-b-commit', 700],
      ['C', 'cancel-b-a-commit', 900],
    ]) {
      await mutate('decide', branch, ending, '--run', 'locks')
      resolved.add('child-' + (resolved.size + 1))
      expected[resolved.size] = balance
      assert.deepEqual(await adapter.observe(resolved), expected)
    }
    await cli('verify', 'locks')
    const report = await cli('report', 'locks')
    assert.equal(report.run.transport, 'framed')
    assert.equal(report.run.proofVersion, 2)
    assert.equal(report.outcomes.source.observer, 1000)
    assert.deepEqual(report.outcomes.branches.map(b => b.finalObserver), [600, 700, 900])
    assert.deepEqual(report.vmLineage.branches.map(b => b.steps.length), [3, 3, 4])
    await mutate('destroy', 'locks', '--confirm', 'locks')
    const cleaned = await cli('report', 'locks')
    assert.equal(cleaned.inventory.status, 'complete')
    assert.ok(Object.values(adapter.inventory()).every(list => list.length === 0))
    return {
      name, kind: 'clean', transport: 'framed', proofVersion: 2,
      heldFrame: checkpoint.sourceProof.heldFrame,
      readResult: 900, outcomes: [600, 700, 900], cleanup: 'empty',
    }
  } finally {
    try { await api?.close() } finally {
      store.close()
      await guests.close()
    }
  }
}

async function run() {
  const attempts = []
  for (let i = 1; i <= 3; i++) {
    const result = await runAttempt({ name: `clean-${i}` })
    attempts.push(result)
    console.log('F91 local framed clean run', i, result.outcomes)
  }
  const negative = []
  negative.push(await runAttempt({ name: 'capture-fault', captureFailAt: 'after-seal-app-a' }))
  negative.push(await runAttempt({ name: 'quarantine', wrongNonceChild: 2 }))
  const report = {
    task: 'F91',
    evidenceSource: 'local-postgresql',
    providerResources: 'simulated',
    attempts,
    negative,
  }
  if (process.argv.includes('--record')) {
    writeFileSync('docs/evidence/F91-local-framed.json', JSON.stringify(report, null, 2) + '\n')
    console.log('F91 evidence written to docs/evidence/F91-local-framed.json')
  }
  console.log('F91 passed: 3 clean runs, capture fault and quarantine attempts, cleanup empty')
}

if (process.argv[1] && process.argv[1].endsWith('framed_local.mjs')) {
  run().catch(error => { console.error(error); process.exit(1) })
}
