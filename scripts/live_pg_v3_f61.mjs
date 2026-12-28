// F61 live Virtax proof: Fork an UNMODIFIED `psql` client mid-transaction!
// - VM A runs stock unmodified `psql` connected over 127.0.0.1:5433 to pg_v3_proxy.py (app)
// - VM B runs stock PostgreSQL 15 behind pg_v3_proxy.py (db)
// - Real PG v3 messages are parsed on the fly (BackendKeyData pid, ReadyForQuery 'T')
//   and wrapped in CRC32-checksummed, monotonically sequenced FramedChannelEndpoint frames
// - Both VMs captured in parallel while unmodified `psql` is actively inside BEGIN; UPDATE ...
// - Two restored branches:
//     br1-commit   -> same unmodified `psql` PID commits -> observer 900
//     br2-rollback -> same unmodified `psql` PID rolls back -> observer 1000
// - Source `psql` stays open inside the transaction (observer 1000, txState='T')!

import { randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'

const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const { snapshot: inventorySnapshot } = await import('/home/boxd/fission/scripts/inventory.mjs')

const IMAGE = process.env.FISSION_F61_IMAGE ?? '10.45.225.97:5000/fission-guest:f61-proxy'
const REG_CRED = process.env.FISSION_REGISTRY_CREDENTIAL ?? 'rgc_65fca5720f46e9ddcbf5'
const OUT = process.env.OUT_F61 ?? '/tmp/F61-live-virtax-psql.json'
const GUEST = ['python3', '/opt/fission/pg_v3_proxy.py', 'rpc']
const ROLES = ['db', 'app']
const deadline = (ms = 120000) => ({ signal: AbortSignal.timeout(ms) })

async function rpc(client, vm, op, ...args) {
  const res = await client.machine.exec(vm, [...GUEST, op, ...args.map(a => JSON.stringify(a))], { timeout: 30 })
  if (res.code !== 0) throw new Error(`rpc ${op} exit=${res.code}: ${Buffer.from(res.errors).toString().trim()}`)
  const parsed = JSON.parse(Buffer.from(res.output).toString().trim())
  if (parsed.error !== undefined) throw new Error(`rpc ${op} error: ${parsed.error}`)
  return parsed.value
}

async function sh(client, vm, pyCode, timeout = 30) {
  const res = await client.machine.exec(vm, ['python3', '-c', pyCode], { timeout })
  if (res.code !== 0) throw new Error(`exec failed: ${Buffer.from(res.errors).toString().trim()}`)
  return Buffer.from(res.output).toString().trim()
}

async function waitPing(client, vm, role) {
  const end = Date.now() + 60000
  while (Date.now() < end) {
    try {
      const ans = await rpc(client, vm, 'ping')
      if (ans?.role === role) return
    } catch {}
    await new Promise(r => setTimeout(r, 400))
  }
  throw new Error(`ping timeout for ${role}`)
}

async function link(client, group, resume = false) {
  const ticket = randomBytes(32).toString('hex')
  await rpc(client, group.vms.db, 'listen', ticket, resume)
  await rpc(client, group.vms.app, 'join', group.ip, 7815, ticket, resume)
  if (resume) await rpc(client, group.vms.db, 'wait_attached')
}

async function observerBalance(client, dbVm) {
  const out = await sh(client, dbVm, "import psycopg; c=psycopg.connect(host='127.0.0.1',port=5432,user='postgres',dbname='postgres',autocommit=True); print(c.execute('SELECT balance FROM account WHERE id=1').fetchone()[0]); c.close()")
  return Number(out)
}

async function sendPsql(client, appVm, sql) {
  const code = `
import socket, json
s = socket.create_connection(('127.0.0.1', 7855), timeout=10)
s.sendall((${JSON.stringify(sql)} + '\\n').encode())
print(s.recv(4096).decode().strip())
s.close()
`
  return JSON.parse(await sh(client, appVm, code))
}

async function main() {
  const client = await connect()
  const runId = `f61-${randomBytes(3).toString('hex')}`
  const owned = { machines: [], disks: [], networks: [], points: [] }
  const cleanupErrors = []
  let report = null

  async function createPair(label, points = null) {
    const t0 = performance.now()
    const network = await client.network.create({ name: `${runId}-${label}` })
    owned.networks.push(network.id)
    const vms = {}, vmIds = {}, disks = {}
    let dbIp = null
    for (const role of ROLES) {
      const selected = points ? points[role] : null
      const from = selected
        ? await client.image.point(selected, deadline())
        : await client.image.oci(IMAGE, { credentials: REG_CRED, ...deadline() })
      if (selected && from.disk === selected.disks?.boot) throw new Error('reused point boot disk')
      owned.disks.push(from.disk)
      disks[role] = from.disk
      const vm = await client.machine.create({
        name: `${runId}-${label}-${role}`,
        from,
        ...(!points && { env: { ROLE: role }, memory: 512 * 1024 ** 2 }),
        devices: [client.machine.device.net({ name: 'main', network, egress: false })],
      })
      owned.machines.push(vm.id)
      const running = await client.machine.until(vm, 'running', deadline())
      const net = await client.machine.net(running, 'main')
      if (net.network !== network.id || net.egress !== false) throw new Error('isolation violation')
      if (role === 'db') dbIp = net.ip
      await waitPing(client, running, role)
      vms[role] = running
      vmIds[role] = running.id
    }
    return { label, network: network.id, ip: dbIp, vms, vmIds, disks, createMs: Number((performance.now() - t0).toFixed(2)) }
  }

  try {
    const src = await createPair('src')
    await link(client, src, false)

    // Launch a tiny stdin/stdout relay holding a REAL, UNMODIFIED `psql` subprocess inside app VM
    const psqlDriver = `
import subprocess, socket, json, os
p = subprocess.Popen(
    ['psql', '-h', '127.0.0.1', '-p', '5433', '-U', 'postgres', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-q', '-t', '-A'],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1
)
with open('/tmp/psql.pid', 'w') as f: f.write(str(p.pid))
srv = socket.create_server(('127.0.0.1', 7855))
while True:
    c, _ = srv.accept()
    sql = c.recv(4096).decode().strip()
    if sql == '__PID__':
        c.sendall((json.dumps({'psqlPid': p.pid}) + '\\n').encode())
    elif sql.startswith('EXEC:'):
        stmt = sql[5:]
        p.stdin.write(stmt + '\\n')
        p.stdin.flush()
        c.sendall((json.dumps({'ok': True, 'psqlPid': p.pid}) + '\\n').encode())
    elif sql.startswith('QUERY:'):
        stmt = sql[6:]
        p.stdin.write(stmt + '\\n')
        p.stdin.flush()
        line = p.stdout.readline().strip()
        c.sendall((json.dumps({'value': line, 'psqlPid': p.pid}) + '\\n').encode())
    c.close()
`
    await sh(client, src.vms.app, `import subprocess; subprocess.Popen(['python3','-c',${JSON.stringify(psqlDriver)}], start_new_session=True, stdout=open('/tmp/d.out','w'), stderr=open('/tmp/d.err','w'))`)
    await new Promise(r => setTimeout(r, 800))
    await rpc(client, src.vms.app, 'wait_client')
    await rpc(client, src.vms.db, 'wait_attached')

    const pidInfo = await sendPsql(client, src.vms.app, '__PID__')
    await sendPsql(client, src.vms.app, 'EXEC:BEGIN;')
    await sendPsql(client, src.vms.app, 'EXEC:UPDATE account SET balance = balance - 100 WHERE id = 1;')
    const inside0 = await sendPsql(client, src.vms.app, 'QUERY:SELECT balance FROM account WHERE id = 1;')
    if (inside0.value !== '900') throw new Error(`expected inside 900, got ${JSON.stringify(inside0)}`)
    const obs0 = await observerBalance(client, src.vms.db)
    if (obs0 !== 1000) throw new Error(`expected observer 1000, got ${obs0}`)

    // Verify PG v3 parser detected real txState='T' and real backendPid
    let st0 = null
    for (let i = 0; i < 20; i += 1) {
      st0 = await rpc(client, src.vms.app, 'status')
      if (st0.wire.txState === 'T' && st0.wire.backendPid) break
      await new Promise(r => setTimeout(r, 100))
    }
    if (st0.wire.txState !== 'T' || !st0.wire.backendPid) {
      throw new Error(`PG v3 parser missed open tx: ${JSON.stringify(st0.wire)}`)
    }
    console.log('[F61] unmodified psql in-tx:', JSON.stringify({ psqlPid: pidInfo.psqlPid, backendPid: st0.wire.backendPid, txState: st0.wire.txState }))

    // Pause both proxies concurrently (epoch 1 -> 2) & capture both VMs in parallel
    const [appCut, dbCut] = await Promise.all([
      rpc(client, src.vms.app, 'checkpoint', 2, false),
      rpc(client, src.vms.db, 'checkpoint', 2, false),
    ])
    const tCap = performance.now()
    const readyPoints = {}
    await Promise.all(ROLES.map(async role => {
      const p = await client.machine.capture(src.vms[role], { name: `${runId}-${role}-ep2` })
      owned.points.push(p.id)
      const ready = await client.waitForReady(p, deadline())
      if (ready.failed || ready.doubtful || !ready.ready) throw new Error(`point ${role} invalid`)
      readyPoints[role] = ready
    }))
    const captureMs = Number((performance.now() - tCap).toFixed(2))
    await link(client, src, true)

    // Branch 1: COMMIT with the EXACT SAME restored unmodified `psql` PID
    const br1 = await createPair('br1-commit', readyPoints)
    const stale = await rpc(client, br1.vms.db, 'inject_stale_epoch', 1, 1)
    const dup = await rpc(client, br1.vms.db, 'inject_duplicate', 2, 1)
    await link(client, br1, true)
    const p1Pid = await sendPsql(client, br1.vms.app, '__PID__')
    if (p1Pid.psqlPid !== pidInfo.psqlPid) throw new Error('br1 psql PID changed!')
    await sendPsql(client, br1.vms.app, 'EXEC:COMMIT;')
    const bal1Query = await sendPsql(client, br1.vms.app, 'QUERY:SELECT balance FROM account WHERE id = 1;')
    const obs1 = await observerBalance(client, br1.vms.db)
    if (bal1Query.value !== '900' || obs1 !== 900) throw new Error(`br1 commit mismatch: ${bal1Query.value}/${obs1}`)
    console.log(`[F61] br1 COMMIT PASS psqlPid=${p1Pid.psqlPid} obs=${obs1} staleRejected=${stale.rejected} dupSuppressed=${dup.duplicatesSuppressed}`)

    // Branch 2: ROLLBACK with the EXACT SAME restored unmodified `psql` PID
    const br2 = await createPair('br2-rollback', readyPoints)
    await link(client, br2, true)
    const p2Pid = await sendPsql(client, br2.vms.app, '__PID__')
    if (p2Pid.psqlPid !== pidInfo.psqlPid) throw new Error('br2 psql PID changed!')
    await sendPsql(client, br2.vms.app, 'EXEC:ROLLBACK;')
    const obs2 = await observerBalance(client, br2.vms.db)
    if (obs2 !== 1000) throw new Error(`br2 rollback mismatch: ${obs2}`)
    console.log(`[F61] br2 ROLLBACK PASS psqlPid=${p2Pid.psqlPid} obs=${obs2}`)

    // Source unmodified `psql` must STILL be open in transaction (observer=1000, txState='T')!
    const srcObsFinal = await observerBalance(client, src.vms.db)
    const srcStFinal = await rpc(client, src.vms.app, 'status')
    if (srcObsFinal !== 1000 || srcStFinal.wire.txState !== 'T') {
      throw new Error(`source mutated: obs=${srcObsFinal} txState=${srcStFinal.wire.txState}`)
    }

    report = {
      version: 1,
      runId,
      evidenceSource: 'live-virtax',
      image: IMAGE,
      client: 'unmodified PostgreSQL 15 psql',
      captureMs,
      source: {
        vms: src.vmIds,
        points: Object.fromEntries(Object.entries(readyPoints).map(([k, v]) => [k, v.id])),
        psqlPid: pidInfo.psqlPid,
        backendPid: st0.wire.backendPid,
        txStateAtCut: appCut.wire.txState,
        cutOffsets: { appSent: appCut.channel.sentOffset, dbRecv: dbCut.channel.receivedOffset },
        finalObserver: srcObsFinal,
        finalTxState: srcStFinal.wire.txState,
      },
      branches: [
        { label: 'br1-commit', vms: br1.vmIds, createMs: br1.createMs, psqlPid: p1Pid.psqlPid, staleEpochRejected: stale.rejected, duplicateSuppressed: dup.duplicatesSuppressed, finalObserver: obs1 },
        { label: 'br2-rollback', vms: br2.vmIds, createMs: br2.createMs, psqlPid: p2Pid.psqlPid, finalObserver: obs2 },
      ],
      allPassed: true,
    }
  } finally {
    for (const id of [...owned.machines].reverse()) {
      try {
        const vm = await client.machine.get(id)
        if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...deadline() })
        await client.machine.remove(vm)
      } catch (e) { cleanupErrors.push(`vm/${id}: ${e.message}`) }
    }
    for (const id of [...owned.disks].reverse()) {
      try { await client.disk.remove(id) } catch (e) { cleanupErrors.push(`disk/${id}: ${e.message}`) }
    }
    for (const id of [...owned.networks].reverse()) {
      try { await client.network.remove(id) } catch (e) { cleanupErrors.push(`network/${id}: ${e.message}`) }
    }
    for (const id of [...owned.points].reverse()) {
      try { await client.point.remove(id) } catch (e) { cleanupErrors.push(`point/${id}: ${e.message}`) }
    }
    const after = await inventorySnapshot(client, new Date())
    if (report) {
      report.cleanup = { ok: cleanupErrors.length === 0, errors: cleanupErrors, afterTotals: after.cluster.totals }
      writeFileSync(OUT, JSON.stringify(report, null, 2) + '\n')
    }
    if (cleanupErrors.length > 0) {
      console.error('CLEANUP ERRORS:', cleanupErrors)
      process.exitCode = 1
    }
  }
}

main().catch(err => {
  console.error('F61 LIVE FAILED:', err)
  process.exitCode = 1
})
