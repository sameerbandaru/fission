// F62: Strict parser and validator for declarative `fission.yaml` v2 specs.
// Zero external dependencies. Supports JSON and the constrained YAML layout in examples/fission.yaml.

import { readFileSync } from 'node:fs'
import { SUPPORTED_INVARIANTS } from '../phase2/invariants.mjs'

export const SUPPORTED_SPEC_ACTIONS = [
  'commit',
  'disconnect-client',
  'terminate-backend',
  'drop-commit-response',
  'drop-commit-response-idempotent',
  'resolve-ordered',
]

function parseScalar(raw) {
  const s = raw.trim()
  if (s === 'true') return true
  if (s === 'false') return false
  if (s === 'null') return null
  if (/^-?\d+$/.test(s)) return Number(s)
  if ((s.startsWith('"') && s.endsWith('"')) || (s.startsWith("'") && s.endsWith("'"))) {
    return s.slice(1, -1)
  }
  return s
}

/**
 * Minimal indentation-based YAML subset parser covering mappings, sequences of
 * mappings, sequences of scalars, comments, and scalar types.
 */
export function parseYamlSubset(text) {
  const lines = String(text)
    .split(/\r?\n/)
    .map(raw => raw.replace(/\s+#.*$/, '').replace(/^#.*$/, ''))
    .filter(line => line.trim().length > 0)

  let idx = 0

  function indentOf(line) {
    return line.match(/^\s*/)[0].length
  }

  function parseBlock(minIndent) {
    if (idx >= lines.length) return null
    const firstIndent = indentOf(lines[idx])
    if (firstIndent < minIndent) return null
    const isList = lines[idx].trimStart().startsWith('- ')
    return isList ? parseList(firstIndent) : parseMap(firstIndent)
  }

  function parseList(baseIndent) {
    const out = []
    while (idx < lines.length) {
      const line = lines[idx]
      const ind = indentOf(line)
      if (ind < baseIndent) break
      if (ind > baseIndent) throw new SyntaxError(`unexpected indentation: "${line}"`)
      const trimmed = line.trimStart()
      if (!trimmed.startsWith('- ')) break
      const rest = trimmed.slice(2).trim()
      idx += 1
      const kv = /^([a-zA-Z_][a-zA-Z0-9_-]*):(.*)$/.exec(rest)
      if (kv) {
        const item = {}
        const key = kv[1]
        const val = kv[2].trim()
        if (val.length > 0) item[key] = parseScalar(val)
        else item[key] = parseBlock(ind + 2)
        // Consume sibling keys belonging to this list item
        if (idx < lines.length && indentOf(lines[idx]) > baseIndent) {
          const more = parseMap(indentOf(lines[idx]))
          if (more && typeof more === 'object' && !Array.isArray(more)) {
            Object.assign(item, more)
          }
        }
        out.push(item)
      } else {
        out.push(parseScalar(rest))
      }
    }
    return out
  }

  function parseMap(baseIndent) {
    const obj = {}
    while (idx < lines.length) {
      const line = lines[idx]
      const ind = indentOf(line)
      if (ind < baseIndent) break
      if (ind > baseIndent) throw new SyntaxError(`unexpected indentation: "${line}"`)
      const trimmed = line.trimStart()
      if (trimmed.startsWith('- ')) break
      const kv = /^([a-zA-Z_][a-zA-Z0-9_-]*):(.*)$/.exec(trimmed)
      if (!kv) throw new SyntaxError(`cannot parse YAML line: "${line}"`)
      const key = kv[1]
      const val = kv[2].trim()
      idx += 1
      if (val.length > 0) {
        obj[key] = parseScalar(val)
      } else {
        obj[key] = parseBlock(ind + 1)
      }
    }
    return obj
  }

  return parseBlock(0)
}

export function validateSpec(spec) {
  if (!spec || typeof spec !== 'object' || Array.isArray(spec)) {
    throw new TypeError('spec must be an object')
  }
  if (spec.version !== 2) throw new TypeError('spec.version must be 2')
  if (typeof spec.project !== 'string' || !spec.project.trim()) {
    throw new TypeError('spec.project must be a non-empty string')
  }
  if (!spec.network || spec.network.egress !== false) {
    throw new TypeError('spec.network.egress must be false (private isolated network required)')
  }
  if (!spec.services || typeof spec.services !== 'object' || Array.isArray(spec.services)) {
    throw new TypeError('spec.services must be a map')
  }

  const entries = Object.entries(spec.services)
  const dbServices = entries.filter(([, s]) => s && s.role === 'db')
  const appServices = entries.filter(([, s]) => s && s.role === 'app')
  if (dbServices.length !== 1) {
    throw new TypeError(`expected exactly 1 db service, got ${dbServices.length}`)
  }
  if (appServices.length < 1) {
    throw new TypeError('expected at least 1 app service')
  }

  if (!Array.isArray(spec.checkpoints) || spec.checkpoints.length === 0) {
    throw new TypeError('spec.checkpoints must define at least one checkpoint')
  }
  const cpNames = new Set()
  for (const cp of spec.checkpoints) {
    if (!cp || typeof cp.name !== 'string' || !cp.name.trim()) {
      throw new TypeError('checkpoint missing name')
    }
    cpNames.add(cp.name)
    if (cp.require_wait_edge) {
      const { blocker, waiter } = cp.require_wait_edge
      if (!spec.services[blocker] || !spec.services[waiter]) {
        throw new TypeError(`checkpoint "${cp.name}" references unknown wait-edge service`)
      }
      if (blocker === waiter) {
        throw new TypeError(`checkpoint "${cp.name}" wait-edge cannot be self-referential`)
      }
    }
  }

  if (!spec.explore || !cpNames.has(spec.explore.from)) {
    throw new TypeError('spec.explore.from must reference a defined checkpoint name')
  }
  if (!Array.isArray(spec.explore.scenarios) || spec.explore.scenarios.length === 0) {
    throw new TypeError('spec.explore.scenarios must be non-empty')
  }
  const seenScenarios = new Set()
  for (const sc of spec.explore.scenarios) {
    if (!sc || typeof sc.name !== 'string' || !sc.name.trim()) {
      throw new TypeError('scenario missing name')
    }
    if (seenScenarios.has(sc.name)) throw new TypeError(`duplicate scenario "${sc.name}"`)
    seenScenarios.add(sc.name)
    if (!SUPPORTED_SPEC_ACTIONS.includes(sc.action)) {
      throw new TypeError(`unsupported scenario action "${sc.action}" in "${sc.name}"`)
    }
  }
  if (!Array.isArray(spec.explore.invariants) || spec.explore.invariants.length === 0) {
    throw new TypeError('spec.explore.invariants must be non-empty')
  }
  for (const inv of spec.explore.invariants) {
    if (!SUPPORTED_INVARIANTS.includes(inv)) {
      throw new TypeError(`unsupported invariant "${inv}"`)
    }
  }

  return spec
}

export function loadSpecFile(filePath) {
  const raw = readFileSync(filePath, 'utf8')
  const parsed = filePath.endsWith('.json') ? JSON.parse(raw) : parseYamlSubset(raw)
  return validateSpec(parsed)
}
