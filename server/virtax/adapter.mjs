import { randomBytes } from 'node:crypto'
import { setTimeout as realSleep } from 'node:timers/promises'
import { validateProof } from '../domain/contracts.mjs'
import { createClock } from '../domain/coordinator.mjs'
import { snapshot as inventorySnapshotOf } from '../../scripts/inventory.mjs'

const ROLES = ['db', 'app']
const DECISIONS = ['commit', 'rollback', 'extra']
const GUEST = ['python3', '/opt/fission/guest.py', 'rpc']
const GUEST_CONTENTION = ['python3', '/opt/fission/contention_guest.py', 'rpc']
const CONTENTION_PARTICIPANTS = [
  { id: 'db', role: 'db' },
  { id: 'app-a', role: 'app' },
  { id: 'app-b', role: 'app' },
]
const CONTENTION_SESSIONS = ['app-a', 'app-b']

export class ProviderError extends Error {
  constructor(message, { providerIds = [], partial = null, cause } = {}) {
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'ProviderError'
    const ids = Array.isArray(providerIds) ? providerIds : [providerIds]
    this.providerIds = [...new Set(ids.filter(id => typeof id === 'string' && id.length > 0))]
    this.partial = partial !== null && typeof partial === 'object' ? partial : null
  }
}

function messageOf(error) {
  return error instanceof Error ? error.message : String(error)
}

function idOf(value) {
  if (typeof value === 'string') return value.length > 0 ? value : undefined
  if (value !== null && typeof value === 'object' && typeof value.id === 'string' && value.id.length > 0) return value.id
  return undefined
}

function idsOf(...values) {
  const ids = []
  for (const value of values) {
    const id = idOf(value)
    if (id !== undefined) ids.push(id)
  }
  return ids
}

function groupIds(group) {
  const ids = []
  if (group === null || typeof group !== 'object') return ids
  const resources = group.resources
  if (resources !== null && typeof resources === 'object') {
    if (typeof resources.network === 'string') ids.push(resources.network)
    for (const kind of ['vms', 'disks', 'points']) {
      const map = resources[kind]
      if (map !== null && typeof map === 'object') {
        for (const id of Object.values(map)) {
          if (typeof id === 'string' && id.length > 0) ids.push(id)
        }
      }
    }
  }
  ids.push(...idsOf(group.app, group.db))
  return ids
}

function wrapProviderError(prefix, providerIds, cause) {
  const extra = cause instanceof ProviderError ? cause.providerIds : []
  const message = cause === undefined ? prefix : `${prefix}: ${messageOf(cause)}`
  return new ProviderError(message, {
    providerIds: [...providerIds, ...extra],
    partial: cause instanceof ProviderError ? cause.partial : null,
    cause,
  })
}

export function createAdapter(client, options = {}) {
  if (options === null || typeof options !== 'object' || Array.isArray(options)) {
    throw new Error('adapter options must be an object')
  }
  for (const name of ['now', 'sleep', 'log']) {
    if (options[name] !== undefined && typeof options[name] !== 'function') {
      throw new Error(`adapter option ${name} must be a function`)
    }
  }
  for (const name of ['deadlineMs', 'rpcTimeoutMs', 'pingTimeoutMs', 'pingIntervalMs']) {
    const value = options[name]
    if (value !== undefined && (typeof value !== 'number' || !Number.isFinite(value) || value <= 0)) {
      throw new Error(`adapter option ${name} must be a positive number`)
    }
  }
  const nowFn = options.now ?? (() => Date.now())
  const sleepFn = options.sleep ?? (ms => realSleep(ms))
  const deadlineMs = options.deadlineMs ?? 120000
  const rpcTimeoutMs = options.rpcTimeoutMs ?? 30000
  const pingTimeoutMs = options.pingTimeoutMs ?? 60000
  const pingIntervalMs = options.pingIntervalMs ?? 500
  const log = options.log ?? console.log
  const clock = createClock(nowFn)
  // Consume createClock's creation-time validation reading so later reads are live.
  clock.now()
  const deadline = () => ({ signal: AbortSignal.timeout(Math.ceil(deadlineMs)) })

  async function rpc(vm, ...args) {
    try {
      const result = await client.machine.exec(vm, [...GUEST, ...args], { timeout: rpcTimeoutMs / 1000 })
      if (result.code !== 0) throw new Error(Buffer.from(result.errors).toString())
      const response = JSON.parse(Buffer.from(result.output).toString())
      if (response.error !== undefined) throw new Error(String(response.error))
      return response.value
    } catch (error) {
      throw wrapProviderError('guest rpc failed', idsOf(vm), error)
    }
  }

  async function rpcContention(vm, op, ...args) {
    try {
      // contention_guest.py decodes each argument with json.loads, including PID lists.
      const command = [...GUEST_CONTENTION, op, ...args.map(value => JSON.stringify(value))]
      const result = await client.machine.exec(vm, command, {
        timeout: rpcTimeoutMs / 1000,
      })
      if (result.code !== 0) throw new Error(Buffer.from(result.errors).toString())
      const response = JSON.parse(Buffer.from(result.output).toString())
      if (response.error !== undefined) throw new Error(String(response.error))
      return response.value
    } catch (error) {
      // Link commands carry a one-use ticket. Never propagate echoed command arguments.
      if (op === 'listen_session' || op === 'join_session') {
        throw new ProviderError('contention guest link RPC failed', { providerIds: idsOf(vm) })
      }
      throw wrapProviderError('contention guest rpc failed', idsOf(vm), error)
    }
  }

  async function link(group) {
    const ticket = randomBytes(32).toString('hex')
    try {
      if ((await rpc(group.db, 'listen', ticket)) !== true) throw new Error('db did not listen')
      if ((await rpc(group.app, 'join', group.ip, ticket)) !== true) throw new Error('app did not join')
      if ((await rpc(group.db, 'joined')) !== true) throw new Error('db did not confirm join')
    } catch (error) {
      throw wrapProviderError('link failed', groupIds(group), error)
    }
  }

  async function createPair({ label, name, image, debit, registryCredential, points, onResource } = {}) {
    if (typeof label !== 'string' || !label) throw new Error('createPair label must be a non-empty string')
    if (typeof name !== 'string' || !name) throw new Error('createPair name must be a non-empty string')
    if (typeof image !== 'string' || !image) throw new Error('createPair image must be a non-empty string')
    if (onResource !== undefined && typeof onResource !== 'function') {
      throw new Error('createPair onResource must be a function')
    }
    if (registryCredential !== undefined &&
      (typeof registryCredential !== 'string' || !registryCredential)) {
      throw new Error('createPair registryCredential must be a non-empty string')
    }
    if (points !== undefined && points !== null &&
      (typeof points !== 'object' || Array.isArray(points))) {
      throw new Error('createPair points must be an object')
    }
    const manifest = { network: null, vms: {}, disks: {}, points: {} }
    const manifestIds = () => {
      const ids = []
      if (typeof manifest.network === 'string') ids.push(manifest.network)
      for (const kind of ['vms', 'disks', 'points']) {
        for (const id of Object.values(manifest[kind])) {
          if (typeof id === 'string' && id.length > 0) ids.push(id)
        }
      }
      return ids
    }
    try {
      const network = await client.network.create({ name })
      manifest.network = network.id
      onResource?.({ kind: 'network', id: network.id, resource: network })
      const group = {
        resources: { network: network.id, vms: {}, disks: {}, points: {} },
        app: null,
        db: null,
        ip: undefined,
      }
      for (const role of ROLES) {
        const selected = points ? points[role] : null
        const from = selected
          ? await client.image.point(selected, deadline())
          : await client.image.oci(image, {
              ...(registryCredential ? { credentials: registryCredential } : {}),
              ...deadline(),
            })
        if (selected && from.disk === selected.disks?.boot) {
          throw new Error('restored disk reuses the point boot disk')
        }
        manifest.disks[role] = from.disk
        onResource?.({ kind: 'disk', role, id: from.disk, resource: from })
        if (selected && from.point !== selected.id) {
          throw new Error(`point ${selected.id} restored as ${String(from.point)}`)
        }
        const vm = await client.machine.create({
          name: `${name}-${role}`,
          from,
          ...(!points && { env: { ROLE: role, DEBIT: String(debit) }, memory: 512 * 1024 ** 2 }),
          devices: [client.machine.device.net({ name: 'main', network, egress: false })],
        })
        manifest.vms[role] = vm.id
        manifest.points[role] = from.point ?? null
        onResource?.({ kind: 'vm', role, id: vm.id, resource: vm })
        log(label, role, vm.id, from.disk, network.id)
        const running = await client.machine.until(vm, 'running', deadline())
        const net = await client.machine.net(running, 'main')
        if (net.network !== network.id) {
          throw new Error(`guest ${role} net is on ${String(net.network)}, expected ${network.id}`)
        }
        if (net.egress !== false) throw new Error(`guest ${role} net has egress enabled`)
        if (role === 'db') group.ip = net.ip
        const pingStart = clock.now()
        const maxPings = Math.max(1, Math.ceil(pingTimeoutMs / pingIntervalMs))
        for (let attempt = 1; ; attempt++) {
          try {
            const answer = await rpc(vm, 'ping')
            if (answer !== role) {
              throw new Error(`guest ping answered ${JSON.stringify(answer)}, expected ${JSON.stringify(role)}`)
            }
            break
          } catch (error) {
            if (clock.elapsed(pingStart) >= pingTimeoutMs || attempt > maxPings) {
              throw new ProviderError(`guest ${role} ping timeout: ${messageOf(error)}`, {
                providerIds: idsOf(vm),
                cause: error,
              })
            }
            await sleepFn(pingIntervalMs)
          }
        }
        group.resources.vms[role] = vm.id
        group.resources.disks[role] = from.disk
        group.resources.points[role] = from.point ?? null
        group[role] = running
      }
      if (manifest.vms.app === manifest.vms.db) throw new Error('app and db VMs must be distinct')
      if (manifest.disks.app === manifest.disks.db) throw new Error('app and db disks must be distinct')
      if (points) {
        if (points.app?.id === points.db?.id) throw new Error('app and db points must be distinct')
        if (group.resources.points.app !== points.app.id) {
          throw new Error('app point mapping does not match the restored point')
        }
        if (group.resources.points.db !== points.db.id) {
          throw new Error('db point mapping does not match the restored point')
        }
      }
      await link(group)
      return group
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`pair ${label} failed: ${messageOf(error)}`, {
        providerIds: [...manifestIds(), ...extra],
        partial: error instanceof ProviderError ? error.partial : null,
        cause: error,
      })
    }
  }

  async function createContentionGroup({
    label, name, image, debit, registryCredential, points, onResource, transport = 'relay',
  } = {}) {
    if (typeof label !== 'string' || !label) {
      throw new Error('createContentionGroup label must be a non-empty string')
    }
    if (typeof name !== 'string' || !name) {
      throw new Error('createContentionGroup name must be a non-empty string')
    }
    if (typeof image !== 'string' || !image) {
      throw new Error('createContentionGroup image must be a non-empty string')
    }
    if (onResource !== undefined && typeof onResource !== 'function') {
      throw new Error('createContentionGroup onResource must be a function')
    }
    if (registryCredential !== undefined &&
      (typeof registryCredential !== 'string' || !registryCredential)) {
      throw new Error('createContentionGroup registryCredential must be a non-empty string')
    }
    if (points !== undefined && points !== null &&
      (typeof points !== 'object' || Array.isArray(points))) {
      throw new Error('createContentionGroup points must be an object')
    }
    if (transport !== 'relay' && transport !== 'framed') {
      throw new Error(`createContentionGroup unknown transport ${JSON.stringify(transport)}`)
    }
    const manifest = { network: null, vms: {}, disks: {}, points: {} }
    const manifestIds = () => {
      const ids = []
      if (typeof manifest.network === 'string') ids.push(manifest.network)
      for (const kind of ['vms', 'disks', 'points']) {
        for (const id of Object.values(manifest[kind])) {
          if (typeof id === 'string' && id.length > 0) ids.push(id)
        }
      }
      return ids
    }
    try {
      const network = await client.network.create({ name })
      manifest.network = network.id
      onResource?.({ kind: 'network', id: network.id, resource: network })
      const group = {
        resources: { network: network.id, vms: {}, disks: {}, points: {} },
        ip: undefined,
        db: null,
        apps: {},
        transport,
        proofVersion: transport === 'framed' ? 2 : 1,
        sessions: CONTENTION_SESSIONS.map(id => ({ id, appId: id, dbId: 'db' })),
      }
      for (const participant of CONTENTION_PARTICIPANTS) {
        const { id, role } = participant
        const selected = points ? points[id] : null
        const from = selected
          ? await client.image.point(selected, deadline())
          : await client.image.oci(image, {
              ...(registryCredential ? { credentials: registryCredential } : {}),
              ...deadline(),
            })
        if (selected && from.disk === selected.disks?.boot) {
          throw new Error(`restored disk reuses the point boot disk for ${id}`)
        }
        manifest.disks[id] = from.disk
        onResource?.({ kind: 'disk', role: id, id: from.disk, resource: from })
        if (selected && from.point !== selected.id) {
          throw new Error(`point ${selected.id} restored as ${String(from.point)}`)
        }
        const vm = await client.machine.create({
          name: `${name}-${id}`,
          from,
          ...(!points && {
            env: {
              ROLE: role, SESSION_ID: id, DEBIT: String(debit),
              ...(transport === 'framed' ? { FISSION_TRANSPORT: 'framed' } : {}),
            },
            memory: 512 * 1024 ** 2,
          }),
          devices: [client.machine.device.net({ name: 'main', network, egress: false })],
        })
        manifest.vms[id] = vm.id
        manifest.points[id] = from.point ?? null
        onResource?.({ kind: 'vm', role: id, id: vm.id, resource: vm })
        log(label, id, vm.id, from.disk, network.id)
        const running = await client.machine.until(vm, 'running', deadline())
        const net = await client.machine.net(running, 'main')
        if (net.network !== network.id) {
          throw new Error(`guest ${id} net is on ${String(net.network)}, expected ${network.id}`)
        }
        if (net.egress !== false) throw new Error(`guest ${id} net has egress enabled`)
        if (id === 'db') group.ip = net.ip
        const pingStart = clock.now()
        const maxPings = Math.max(1, Math.ceil(pingTimeoutMs / pingIntervalMs))
        for (let attempt = 1; ; attempt++) {
          try {
            const answer = await rpcContention(vm, 'ping')
            if (!answer || answer.role !== role || answer.sessionId !== id) {
              throw new Error(
                `guest ${id} ping answered ${JSON.stringify(answer)}, expected role=${role} session=${id}`,
              )
            }
            if (transport === 'framed') {
              if (role === 'app') {
                const status = await rpcContention(vm, 'status')
                if (!status || !status.relay || status.relay.sentOffset === undefined) {
                  throw new Error(`guest ${id} image does not support framed transport`)
                }
              } else {
                const receipts = await rpcContention(vm, 'framed_receipts')
                if (receipts === null || typeof receipts !== 'object' || Array.isArray(receipts)) {
                  throw new Error(`guest ${id} image does not support framed transport`)
                }
              }
            }
            break
          } catch (error) {
            if (clock.elapsed(pingStart) >= pingTimeoutMs || attempt > maxPings) {
              throw new ProviderError(`guest ${id} ping timeout: ${messageOf(error)}`, {
                providerIds: idsOf(vm),
                cause: error,
              })
            }
            await sleepFn(pingIntervalMs)
          }
        }
        group.resources.vms[id] = vm.id
        group.resources.disks[id] = from.disk
        group.resources.points[id] = from.point ?? null
        if (role === 'db') group.db = running
        else group.apps[id] = running
      }
      if (points) {
        for (const id of CONTENTION_PARTICIPANTS.map(p => p.id)) {
          if (group.resources.points[id] !== points[id].id) {
            throw new Error(`${id} point mapping does not match the restored point`)
          }
        }
      }
      await linkContention(group)
      return group
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`contention group ${label} failed: ${messageOf(error)}`, {
        providerIds: [...manifestIds(), ...extra],
        partial: error instanceof ProviderError ? error.partial : null,
        cause: error,
      })
    }
  }

  async function linkContention(group, sessionIds = CONTENTION_SESSIONS) {
    if (group === null || typeof group !== 'object' || group.resources === null ||
      typeof group.resources !== 'object') {
      throw new Error('linkContention group must be an object')
    }
    const dbVm = group.resources.vms?.db
    if (typeof dbVm !== 'string' || !dbVm) throw new Error('linkContention group is missing db')
    try {
      for (const sessionId of sessionIds) {
        const appVm = group.resources.vms?.[sessionId]
        if (typeof appVm !== 'string' || !appVm) {
          throw new Error(`linkContention group is missing ${sessionId}`)
        }
        const ticket = randomBytes(32).toString('hex')
        const listen = await rpcContention(dbVm, 'listen_session', sessionId, ticket)
        const port = listen?.port
        if (!Number.isInteger(port) || port <= 0) {
          throw new Error(`db did not return a listen port for ${sessionId}`)
        }
        await rpcContention(appVm, 'join_session', group.ip, String(port), ticket)
        const attached = await rpcContention(dbVm, 'wait_attached', sessionId)
        if (!attached || attached.phase !== 'open') {
          throw new Error(`session ${sessionId} did not attach`)
        }
      }
      return true
    } catch (error) {
      throw wrapProviderError('contention link failed', groupIds(group), error)
    }
  }

  async function getPoint(pointOrId) {
    try {
      return await client.point.get(pointOrId)
    } catch (error) {
      throw wrapProviderError('get point failed', idsOf(pointOrId), error)
    }
  }

  async function readNet(machineOrId, name) {
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new Error('readNet name must be a non-empty string')
    }
    try {
      return await client.machine.net(machineOrId, name)
    } catch (error) {
      throw wrapProviderError('read net failed', idsOf(machineOrId), error)
    }
  }

  async function capture(machine, name) {
    try {
      return await client.machine.capture(machine, { name })
    } catch (error) {
      throw wrapProviderError('capture failed', idsOf(machine), error)
    }
  }

  async function waitReady(point, { of } = {}) {
    const ids = []
    if (point !== null && typeof point === 'object') {
      ids.push(...idsOf(point), point.of, point.disks?.boot)
    } else {
      ids.push(point)
    }
    if (of !== undefined) ids.push(...idsOf(of))
    let ready
    try {
      ready = await client.waitForReady(point, deadline())
      if (ready !== null && typeof ready === 'object') {
        ids.push(...idsOf(ready), ready.of, ready.disks?.boot)
      }
      if (ready === null || typeof ready !== 'object') throw new Error('point ready answer was empty')
      if (ready.failed) throw new Error(`point ready failed: ${ready.failed}`)
      if (ready.doubtful) throw new Error(`point ready doubtful: ${ready.doubtful}`)
      if (!ready.ready) throw new Error('point ready not-ready')
      if (!ready.disks?.boot) throw new Error('point ready not-ready: missing boot disk')
      if (of !== undefined && ready.of !== of) {
        throw new Error(`point ready not-ready: belongs to ${String(ready.of)}, expected ${String(of)}`)
      }
      return ready
    } catch (error) {
      if (error instanceof ProviderError) throw error
      const raw = messageOf(error)
      let message
      if (/^point ready (failed|doubtful|not-ready)/.test(raw)) {
        message = raw
      } else if (error?.name === 'TimeoutError' || /timeout|timed out|abort/i.test(raw)) {
        message = `point ready timeout: ${raw}`
      } else if (error?.code === 'point-failed' || error?.failure?.code === 'point-failed' || error?.why !== undefined) {
        const why = error.why ?? error?.failure?.why
        message = `point ready failed: ${raw}${why !== undefined ? ` (${why})` : ''}`
      } else {
        message = `point ready failed: ${raw}`
      }
      const allIds = [...ids, ...(error && typeof error === 'object' ? idsOf(error.point) : [])]
      throw new ProviderError(message, { providerIds: allIds, cause: error })
    }
  }

  async function inspect(group, inside) {
    try {
      const proof = await rpc(group.app, 'inspect')
      validateProof(proof)
      if (proof.balance !== inside) {
        throw new Error(`proof balance ${proof.balance} does not match expected ${inside}`)
      }
      const observer = await rpc(group.db, 'balance')
      if (observer !== 1000) throw new Error(`observer balance ${observer} does not match 1000`)
      return proof
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`inspect failed: ${messageOf(error)}`, {
        providerIds: [...groupIds(group), ...extra],
        partial: error instanceof ProviderError ? error.partial : null,
        cause: error,
      })
    }
  }

  async function balance(group) {
    return rpc(group.db, 'balance')
  }

  async function decide(group, action) {
    if (!DECISIONS.includes(action)) {
      throw new Error(`invalid decision action: ${JSON.stringify(action)}`)
    }
    try {
      const acknowledged = await rpc(group.app, action)
      if (acknowledged !== true) throw new Error(`decision ${action} was not acknowledged`)
      return true
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`decision ${action} failed: ${messageOf(error)}`, {
        providerIds: [...groupIds(group), ...extra],
        partial: error instanceof ProviderError ? error.partial : null,
        cause: error,
      })
    }
  }

  async function inventory() {
    const readers = [
      ['machines', () => client.machine.list()],
      ['disks', () => client.disk.list()],
      ['networks', () => client.network.list()],
      ['points', () => client.point.list()],
    ]
    const results = await Promise.allSettled(readers.map(([, read]) => Promise.resolve().then(read)))
    const partial = { machines: [], disks: [], networks: [], points: [], failed: [] }
    const providerIds = []
    const failures = []
    results.forEach((result, index) => {
      const [name] = readers[index]
      if (result.status === 'fulfilled') {
        const list = Array.isArray(result.value) ? result.value : []
        partial[name] = list
        for (const item of list) providerIds.push(...idsOf(item))
      } else {
        partial.failed.push(name)
        failures.push(`${name}: ${messageOf(result.reason)}`)
      }
    })
    if (partial.failed.length > 0) {
      throw new ProviderError(
        `inventory read failed for ${partial.failed.join(', ')} (${failures.join('; ')})`,
        {
          providerIds,
          partial,
          cause: results.find(result => result.status === 'rejected')?.reason,
        },
      )
    }
    return {
      machines: partial.machines,
      disks: partial.disks,
      networks: partial.networks,
      points: partial.points,
    }
  }

  async function inventorySnapshot(now = new Date()) {
    try {
      return await inventorySnapshotOf(client, now)
    } catch (error) {
      throw wrapProviderError('inventory snapshot failed', [], error)
    }
  }

  async function removeMachine(machineOrId) {
    try {
      const vm = await client.machine.get(machineOrId)
      if (vm.phase !== 'stopped') {
        await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
      }
      await client.machine.remove(vm)
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`remove machine failed: ${messageOf(error)}`, {
        providerIds: [...idsOf(machineOrId), ...extra],
        cause: error,
      })
    }
  }

  async function removeResource(kind, value, remove) {
    try {
      await remove(value)
    } catch (error) {
      const extra = error instanceof ProviderError ? error.providerIds : []
      throw new ProviderError(`remove ${kind} failed: ${messageOf(error)}`, {
        providerIds: [...idsOf(value), ...extra],
        cause: error,
      })
    }
  }

  const removeDisk = value => removeResource('disk', value, v => client.disk.remove(v))
  const removePoint = value => removeResource('point', value, v => client.point.remove(v))
  const removeNetwork = value => removeResource('network', value, v => client.network.remove(v))

  return {
    clock,
    rpc,
    link,
    createPair,
    rpcContention,
    contentionRpc: rpcContention,
    createContentionGroup,
    linkContention,
    getPoint,
    readNet,
    capture,
    waitReady,
    inspect,
    balance,
    decide,
    inventory,
    inventorySnapshot,
    removeMachine,
    removeDisk,
    removePoint,
    removeNetwork,
  }
}
