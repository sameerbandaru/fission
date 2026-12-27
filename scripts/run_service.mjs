#!/usr/bin/env node
// Live FISSION coordinator service.
//
// Reads configuration from the environment:
//   FISSION_STORE                SQLite store path (default ./fission.db)
//   FISSION_IMAGE                guest image reference (required)
//   FISSION_REGISTRY_CREDENTIAL  optional registry credential
//   FISSION_EVIDENCE_SOURCE      simulated | local-postgresql | live-virtax | unknown
//                                (default live-virtax)
//   FISSION_PORT                 listen port (default 7800)
//   FISSION_HOST                 listen host (default 127.0.0.1)
//   FISSION_SECRET               optional fixed session secret
//   FISSION_CAPTURE_FAIL_AT      optional capture fault injection point
//   VIRTAX_API / VIRTAX_API_KEY  Virtax control API connection
//
// Prints exactly one JSON line to stdout:
//   {"url":"http://<host>:<port>","secret":"<secret>","store":"<path>","image":"<image>"}
// The Virtax API key is never printed or logged.

import { connect } from 'virtax'
import { createAdapter } from '../server/virtax/adapter.mjs'
import { openStore } from '../server/store/store.mjs'
import { createCoordinator } from '../server/coordinator.mjs'
import { createApiServer } from '../server/api/server.mjs'

const env = process.env

function fail(message, code = 1) {
  process.stderr.write(`run_service: ${message}\n`)
  process.exit(code)
}

const image = env.FISSION_IMAGE
if (typeof image !== 'string' || image.trim().length === 0) {
  fail('FISSION_IMAGE is required', 2)
}

const storePath = env.FISSION_STORE || './fission.db'
const registryCredential = env.FISSION_REGISTRY_CREDENTIAL || null
const evidenceSource = env.FISSION_EVIDENCE_SOURCE || 'live-virtax'
const portText = env.FISSION_PORT || '7800'
const port = Number(portText)
if (!Number.isInteger(port) || port < 0 || port > 65535) {
  fail('FISSION_PORT must be an integer between 0 and 65535', 2)
}
const host = env.FISSION_HOST || '127.0.0.1'
const secret = env.FISSION_SECRET || null
const captureFailAt = env.FISSION_CAPTURE_FAIL_AT || null

let client = null
let store = null
let api = null
let shuttingDown = false

async function shutdown(code) {
  if (shuttingDown) return
  shuttingDown = true
  try {
    if (api !== null) await api.close()
  } catch {}
  try {
    if (store !== null) store.close()
  } catch {}
  try {
    if (client !== null) await client.close()
  } catch {}
  process.exit(code)
}

try {
  client = await connect()
  store = openStore(storePath)
  const adapter = createAdapter(client, {
    // Keep stdout reserved for the single startup JSON line.
    log: (...args) => process.stderr.write(`${args.map(String).join(' ')}\n`),
  })
  const coordinator = createCoordinator({
    store,
    adapter,
    image,
    registryCredential,
    evidenceSource,
    captureFailAt,
  })
  api = await createApiServer({
    store,
    createRun: coordinator.provisionRun,
    dispatch: coordinator.dispatch,
    evidenceSource,
    host,
    port,
    secret,
  })
  process.stdout.write(`${JSON.stringify({ url: api.url, secret: api.secret, store: storePath, image })}\n`)
} catch (error) {
  const message = error instanceof Error ? error.message : String(error)
  try {
    if (api !== null) await api.close()
  } catch {}
  try {
    if (store !== null) store.close()
  } catch {}
  try {
    if (client !== null) await client.close()
  } catch {}
  process.stderr.write(`run_service: ${message}\n`)
  process.exit(1)
}

process.on('SIGINT', () => { shutdown(0) })
process.on('SIGTERM', () => { shutdown(0) })
