import { randomBytes } from 'node:crypto'
import { readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { basename, dirname, join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { connect } from 'virtax'

const USAGE = 'Usage: node scripts/inventory.mjs snapshot <path> | diff <before> <after> | check <baseline>'
const RESOURCE_KINDS = ['machines', 'disks', 'networks', 'points']
const NODE_FIELDS = ['kind', 'name', 'health', 'membership', 'placement', 'build', 'architecture', 'cpus', 'memoryTotal', 'pool', 'poolFree']
const RESOURCE_FIELDS = {
  machines: ['id', 'name', 'phase', 'kind', 'cpus', 'memory'],
  disks: ['id', 'name', 'size', 'ready', 'frozen', 'architecture'],
  networks: ['id', 'name'],
  points: ['id', 'name', 'of', 'ready', 'failed', 'doubtful']
}
const TOTAL_FIELDS = ['workers', 'machines', 'cpus', 'memory', 'memoryUsed', 'pool', 'poolUsed']
const ARCHITECTURE_FIELDS = ['architecture', 'workers', 'machines', 'cpus', 'memory', 'memoryUsed']

const byText = (a, b) => (a < b ? -1 : a > b ? 1 : 0)

function pick(source, fields) {
  const result = {}
  for (const field of fields) {
    const value = source[field]
    if (value !== undefined && value !== null) result[field] = value
  }
  return result
}

function asArray(value, label) {
  if (!Array.isArray(value)) throw new Error(`${label} did not return an array`)
  return value
}

function timestamp(now) {
  const value = typeof now === 'function' ? now() : now
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) throw new Error('now must be a Date or return one')
  return value.toISOString()
}

function isPlainObject(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const prototype = Object.getPrototypeOf(value)
  return prototype === Object.prototype || prototype === null
}

export async function snapshot(client, now = new Date()) {
  if (!client) throw new Error('client is required')
  const [version, totals, leader, nodeList, machineList, diskList, networkList, pointList] = await Promise.all([
    client.cluster.version(),
    client.cluster.totals(),
    client.cluster.leader(),
    client.node.list(),
    client.machine.list(),
    client.disk.list(),
    client.network.list(),
    client.point.list()
  ])
  if (!version || typeof version.build !== 'string') throw new Error('cluster.version() returned no build')
  if (!totals || typeof totals !== 'object') throw new Error('cluster.totals() returned no totals')
  if (!leader || typeof leader.name !== 'string' || leader.name === '') throw new Error('cluster.leader() returned no node name')

  const nodes = asArray(nodeList, 'node.list()').map(node => {
    const source = { ...node, architecture: node.architecture ?? node.has?.architecture }
    return pick(source, NODE_FIELDS)
  }).sort((a, b) => byText(a.kind ?? '', b.kind ?? '') || byText(a.name ?? '', b.name ?? ''))

  const resources = {}
  for (const [kind, items, label] of [
    ['machines', machineList, 'machine.list()'],
    ['disks', diskList, 'disk.list()'],
    ['networks', networkList, 'network.list()'],
    ['points', pointList, 'point.list()']
  ]) {
    resources[kind] = asArray(items, label)
      .map(item => pick(item, RESOURCE_FIELDS[kind]))
      .sort((a, b) => byText(a.id ?? '', b.id ?? ''))
  }

  const clusterTotals = pick(totals, TOTAL_FIELDS)
  clusterTotals.byArchitecture = asArray(totals.byArchitecture ?? [], 'cluster.totals().byArchitecture')
    .map(item => pick(item, ARCHITECTURE_FIELDS))
    .sort((a, b) => byText(a.architecture ?? '', b.architecture ?? ''))

  return {
    version: 1,
    at: timestamp(now),
    cluster: {
      leader: leader.name,
      build: version.build,
      differing: [...asArray(version.differing ?? [], 'cluster.version().differing')].sort(byText),
      totals: clusterTotals
    },
    nodes,
    resources
  }
}

export function validateSnapshot(value) {
  if (!isPlainObject(value)) throw new Error('snapshot must be an object')
  if (value.version !== 1) throw new Error('snapshot.version must be 1')
  if (!isPlainObject(value.cluster)) throw new Error('snapshot.cluster must be an object')
  if (typeof value.cluster.leader !== 'string') throw new Error('snapshot.cluster.leader must be a string')
  if (typeof value.cluster.build !== 'string') throw new Error('snapshot.cluster.build must be a string')
  if (!isPlainObject(value.cluster.totals)) throw new Error('snapshot.cluster.totals must be an object')
  if (!Array.isArray(value.nodes)) throw new Error('snapshot.nodes must be an array')
  value.nodes.forEach((node, index) => {
    if (!isPlainObject(node)) throw new Error(`snapshot.nodes[${index}] must be an object`)
    if (typeof node.kind !== 'string' || node.kind === '') throw new Error(`snapshot.nodes[${index}].kind must be a non-empty string`)
    if (typeof node.name !== 'string' || node.name === '') throw new Error(`snapshot.nodes[${index}].name must be a non-empty string`)
  })
  if (!isPlainObject(value.resources)) throw new Error('snapshot.resources must be an object')
  for (const kind of RESOURCE_KINDS) {
    const entries = value.resources[kind]
    if (!Array.isArray(entries)) throw new Error(`snapshot.resources.${kind} must be an array`)
    entries.forEach((entry, index) => {
      if (!isPlainObject(entry)) throw new Error(`snapshot.resources.${kind}[${index}] must be an object`)
      if (typeof entry.id !== 'string' || entry.id === '') throw new Error(`snapshot.resources.${kind}[${index}].id must be a non-empty string`)
    })
  }
  return value
}

function nodeKeys(value) {
  return value.nodes.map(node => `${node.kind}:${node.name}`).sort(byText)
}

function sameList(a, b) {
  return a.length === b.length && a.every((item, index) => item === b[index])
}

export function compareSnapshots(before, after) {
  validateSnapshot(before)
  validateSnapshot(after)

  const differences = []
  if (before.cluster.leader !== after.cluster.leader) {
    differences.push({ field: 'leader', before: before.cluster.leader, after: after.cluster.leader })
  }
  if (before.cluster.build !== after.cluster.build) {
    differences.push({ field: 'build', before: before.cluster.build, after: after.cluster.build })
  }
  const beforeNodes = nodeKeys(before)
  const afterNodes = nodeKeys(after)
  if (!sameList(beforeNodes, afterNodes)) {
    differences.push({ field: 'nodes', before: beforeNodes, after: afterNodes })
  }

  const resources = {}
  for (const kind of RESOURCE_KINDS) {
    const beforeIds = new Set(before.resources[kind].map(entry => entry.id))
    const afterIds = new Set(after.resources[kind].map(entry => entry.id))
    const added = [...afterIds].filter(id => !beforeIds.has(id)).sort(byText)
    const removed = [...beforeIds].filter(id => !afterIds.has(id)).sort(byText)
    resources[kind] = { added, removed, match: added.length === 0 && removed.length === 0 }
  }

  const clusterMatch = differences.length === 0
  return {
    match: clusterMatch && RESOURCE_KINDS.every(kind => resources[kind].match),
    cluster: { match: clusterMatch, differences },
    resources
  }
}

export function writeSnapshot(path, value) {
  if (typeof path !== 'string' || path === '') throw new Error('snapshot path is required')
  validateSnapshot(value)
  const temporary = join(dirname(path), `.${basename(path)}.${process.pid}.${randomBytes(6).toString('hex')}.tmp`)
  try {
    writeFileSync(temporary, JSON.stringify(value, null, 2) + '\n', { encoding: 'utf8', flag: 'wx' })
    renameSync(temporary, path)
  } catch (error) {
    try { unlinkSync(temporary) } catch {}
    throw error
  }
}

export function readSnapshot(path) {
  if (typeof path !== 'string' || path === '') throw new Error('snapshot path is required')
  let text
  try {
    text = readFileSync(path, 'utf8')
  } catch (error) {
    throw new Error(`cannot read snapshot ${path}: ${error?.code ?? 'read failed'}`)
  }
  let value
  try {
    value = JSON.parse(text)
  } catch {
    throw new Error(`snapshot ${path} is not valid JSON`)
  }
  try {
    return validateSnapshot(value)
  } catch (error) {
    throw new Error(`invalid snapshot ${path}: ${error.message}`)
  }
}

function redact(text) {
  let result = String(text)
  for (const [name, value] of Object.entries(process.env)) {
    if (!value || value.length < 4) continue
    if (name === 'VIRTAX_API_KEY' || /(KEY|TOKEN|SECRET|TICKET|PASSWORD|PASSWD|CREDENTIAL|AUTH)/i.test(name)) {
      result = result.split(value).join('[redacted]')
    }
  }
  return result
    .replace(/(https?:\/\/)[^/\s@]+@/gi, '$1[redacted]@')
    .replace(/([?&](?:key|api_key|token|secret|ticket|password)=)[^&\s]+/gi, '$1[redacted]')
}

function usage(stderr, message) {
  if (message) stderr(message)
  stderr(USAGE)
  return 2
}

async function withClient(injected, connectFn, run) {
  let client = injected
  let owned = false
  try {
    if (!client) {
      client = await connectFn()
      owned = true
    }
    return await run(client)
  } finally {
    if (owned && client) await client.close()
  }
}

export async function main(argv = process.argv.slice(2), options = {}) {
  const {
    client: injectedClient,
    connect: connectFn = connect,
    now = () => new Date(),
    stdout = console.log,
    stderr = console.error
  } = options
  const args = Array.isArray(argv) ? argv : []
  if (args.length === 0) return usage(stderr)
  const [command, ...rest] = args

  try {
    if (command === 'snapshot') {
      if (rest.length !== 1) return usage(stderr, 'snapshot expects exactly one path')
      return await withClient(injectedClient, connectFn, async client => {
        const value = await snapshot(client, now)
        writeSnapshot(rest[0], value)
        const counts = RESOURCE_KINDS.map(kind => `${kind}=${value.resources[kind].length}`).join(' ')
        stdout(`snapshot: nodes=${value.nodes.length} ${counts}`)
        return 0
      })
    }
    if (command === 'diff') {
      if (rest.length !== 2) return usage(stderr, 'diff expects <before> and <after>')
      const report = compareSnapshots(readSnapshot(rest[0]), readSnapshot(rest[1]))
      stdout(JSON.stringify(report, null, 2))
      return report.match ? 0 : 1
    }
    if (command === 'check') {
      if (rest.length !== 1) return usage(stderr, 'check expects exactly one baseline path')
      const baseline = readSnapshot(rest[0])
      return await withClient(injectedClient, connectFn, async client => {
        const report = compareSnapshots(baseline, await snapshot(client, now))
        stdout(JSON.stringify(report, null, 2))
        return report.match ? 0 : 1
      })
    }
    return usage(stderr, `unknown command: ${command}`)
  } catch (error) {
    stderr(`inventory: ${redact(error?.message ?? String(error))}`)
    return 2
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().then(code => {
    process.exitCode = code
  }, error => {
    console.error(`inventory: ${redact(error?.message ?? String(error))}`)
    process.exitCode = 2
  })
}
