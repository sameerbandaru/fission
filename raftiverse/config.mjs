// Shared runtime configuration helper for Raftiverse live scripts.
// Eliminates hardcoded per-host paths and registry credential IDs from source files.

import { createRequire } from 'node:module'
import { existsSync } from 'node:fs'

export function getRegistryCredential() {
  const cred = process.env.FISSION_REGISTRY_CREDENTIAL
  if (!cred) {
    throw new Error(
      'FISSION_REGISTRY_CREDENTIAL is required for live Virtax runs (set it in the host environment).'
    )
  }
  return cred
}

export function getPackageJsonPath() {
  const candidates = [
    process.env.FISSION_PKG_JSON,
    '/home/boxd/fission/package.json',
    new URL('../package.json', import.meta.url).pathname,
  ].filter(Boolean)
  const hit = candidates.find(p => existsSync(p))
  if (!hit) {
    throw new Error(`Could not locate package.json for Virtax SDK (checked: ${candidates.join(', ')})`)
  }
  return hit
}

export function loadVirtaxConnect() {
  const require = createRequire(getPackageJsonPath())
  return require('virtax').connect
}

export async function loadInventory() {
  const path = process.env.FISSION_INVENTORY_MJS ?? '/home/boxd/fission/scripts/inventory.mjs'
  return import(path)
}

export function pct(values, p) {
  if (!values.length) return null
  const s = [...values].sort((a, b) => a - b)
  return Number(s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)].toFixed(2))
}

export function statsOf(values) {
  const s = [...values].sort((a, b) => a - b)
  const mid = s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2
  return {
    n: s.length,
    minMs: Number(s[0].toFixed(2)),
    medianMs: Number(mid.toFixed(2)),
    p95Ms: s.length >= 20 ? pct(s, 95) : null,
    p99Ms: s.length >= 20 ? pct(s, 99) : null,
    maxMs: Number(s[s.length - 1].toFixed(2)),
  }
}
