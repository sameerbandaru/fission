// F84. Local PostgreSQL, real guest control and SQL, simulated Virtax resources.
// The four databases are independent fixtures. Only F85 can prove VM continuity.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { setTimeout as sleep } from 'node:timers/promises'
import { createApiServer } from '../server/api/server.mjs'
import { main } from '../server/cli/cli.mjs'
import { createCoordinator } from '../server/coordinator.mjs'
import { CONTENTION_PARTICIPANTS } from '../server/domain/workload.mjs'
import { readContentionProof, setupContentionSource } from '../server/operations/contention-capture.mjs'
import { openStore } from '../server/store/store.mjs'

function startGuests() {
  const child = spawn('python', ['-X', 'faulthandler', '-u', '-m', 'scripts.contention_local'], { stdio: ['pipe', 'pipe', 'inherit'] })
  const pending = new Map()
  let seq = 0
  const closed = once(child, 'close')
  child.on('close', () => {
    for (const { reject } of pending.values()) reject(new Error('local guest process exited'))
  })
  createInterface({ input: child.stdout }).on('line', line => {
    if (!line.startsWith('F84 ')) return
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

// Simulate a VM-local namespace only in this test adapter. Pin each child's
// native identities before mapping them. A changed native identity must fail.
// No balances, lock states, query results or step receipts are simulated.
function virtualRpc(call, native, source) {
  const roles = ['blocker', 'waiter']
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
    if (op === 'status' && !vm.endsWith('/db')) {
      const result = await call(vm, op, ...args)
      const role = vm.endsWith('/app-a') ? 'blocker' : 'waiter'
      for (const key of ['backendPid', 'xid', 'appPid', 'nonce', 'tempUuid']) {
        assert.equal(result[key], native[role][key])
        result[key] = source[role][key]
      }
      return result
    }
    if (op === 'cancel_backend') return call(vm, op, localPid(args[0]))
    if (op === 'lock_graph') return call(vm, op, args[0].map(localPid))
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
      sessions[pid] = { ...session, pid, backendXid: xid, blockingPids: session.blockingPids.map(guestPid) }
      Object.assign(result.identities[role], { backendPid: pid, backendXid: xid })
    }
    graph.sessions = sessions
    graph.summary.blockedPids = graph.summary.blockedPids.map(guestPid)
    graph.edges = graph.edges.map(e => ({ blocker: guestPid(e.blocker), waiter: guestPid(e.waiter) }))
    result.expectedEdge = graph.edges[0]
    return result
  }
}

function localAdapter(call) {
  const live = { machines: [], disks: [], networks: [], points: [] }
  const groups = new Map()
  const virtual = new Map()
  const physical = { contentionRpc: call }
  const remove = list => id => {
    const index = list.findIndex(item => item.id === id)
    assert.notEqual(index, -1)
    list.splice(index, 1)
  }
  return {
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
    async createContentionGroup({ label, onResource, points }) {
      const resources = { network: label, vms: {}, disks: {}, points: {} }
      const group = { resources, ip: '127.0.0.1' }
      groups.set(label, group)
      live.networks.push({ id: label })
      onResource({ kind: 'network', id: label })
      for (const role of CONTENTION_PARTICIPANTS) {
        const vm = label + '/' + role
        resources.vms[role] = vm
        resources.disks[role] = 'disk-' + vm
        live.disks.push({ id: resources.disks[role] })
        live.machines.push({ id: vm })
        onResource({ kind: 'disk', role, id: resources.disks[role] })
        onResource({ kind: 'vm', role, id: vm })
        if (points) resources.points[role] = points[role].id
      }
      console.log('F84 preparing', label)
      await call(resources.vms.db, 'create')
      if (points) {
        const src = await readContentionProof({ adapter: physical, source: groups.get('source'), requireDelivery: false })
        assert.ok(src.verification.ok, `source before ${label}: ${src.verification.errors.join(', ')}`)
        const { proof } = await setupContentionSource({ adapter: physical, source: group })
          .catch(error => { throw new Error(`${label} native setup: ${error.message}`, { cause: error }) })
        virtual.set(label, virtualRpc(call, proof, src.proof))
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
          const result = await readContentionProof({ adapter: physical, source: group, requireDelivery: false })
          assert.ok(result.verification.ok, result.verification.errors.join(', '))
        }
      }
      return balances
    },
  }
}

async function run() {
  const guests = startGuests()
  const store = openStore(':memory:')
  let api
  try {
    const adapter = localAdapter(guests.call)
    const coordinator = createCoordinator({ store, adapter, image: 'local-test' })
    api = await createApiServer({ store, dispatch: coordinator.dispatch,
      createRun: coordinator.provisionRun, evidenceSource: 'simulated' })
    const env = { FISSION_URL: api.url, FISSION_SECRET: api.secret }
    const cli = async (...args) => {
      let out, error
      const code = await main([...args, '--json'], {
        env, stdout: line => { out = line }, stderr: line => { error = line },
      })
      assert.equal(code, 0, error ?? 'CLI failed: ' + args[0])
      return JSON.parse(out)
    }
    const mutate = async (...args) => {
      await cli(...args)
      const until = Date.now() + 240000
      for (;;) {
        const snapshot = await cli('inspect', 'locks')
        const op = snapshot.operations.at(-1)
        if (!['queued', 'running'].includes(op.state)) {
          if (op.state !== 'succeeded') {
            for (const event of store.events('locks')) {
              if (event.type === 'branch.quarantined') {
                console.error('F84 quarantine', event.data.branchId, event.data.reason ?? event.data.mismatches)
              }
            }
          }
          assert.equal(op.state, 'succeeded', op.error ?? args[0])
          return snapshot
        }
        assert.ok(Date.now() < until, 'operation deadline')
        await sleep(50)
      }
    }
    await cli('init', 'locks', '--workload', 'contention')
    const cut = await mutate('capture', 'locks', '--name', 'blocked')
    assert.equal(cut.checkpoint.status, 'ready')
    const fork = await mutate('fork', 'blocked', '--copies', '3', '--run', 'locks')
    assert.deepEqual(fork.branches.map(b => b.state), ['verified', 'verified', 'verified'])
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
      const readings = await adapter.observe(resolved)
      assert.deepEqual(readings, expected)
      console.log('F84 local PostgreSQL / simulated provider', ending, readings)
    }
    await cli('verify', 'locks')
    const report = await cli('report', 'locks')
    assert.equal(report.outcomes.source.observer, 1000)
    assert.deepEqual(report.outcomes.branches.map(b => b.finalObserver), [600, 700, 900])
    assert.deepEqual(report.vmLineage.branches.map(b => b.steps.length), [3, 3, 4])
    await mutate('destroy', 'locks', '--confirm', 'locks')
    const cleaned = await cli('report', 'locks')
    assert.equal(cleaned.inventory.status, 'complete')
    assert.ok(Object.values(adapter.inventory()).every(list => list.length === 0))
  } finally {
    try { await api?.close() } finally {
      store.close()
      await guests.close()
    }
  }
  console.log('F84 cleanup passed')
}

await run()
