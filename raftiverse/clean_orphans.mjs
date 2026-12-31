import { createRequire } from 'node:module'
const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const c = await connect()
const [ms, ds, ns, ps] = await Promise.all([c.machine.list(), c.disk.list(), c.network.list(), c.point.list()])
console.log('BEFORE', { m: ms.map(x => x.name), d: ds.length, n: ns.map(x => x.name), p: ps.map(x => x.name) })
for (const m of ms) {
  if (m.name?.startsWith('rv-')) {
    if (m.phase !== 'stopped') await c.machine.stop(m, { force: true, wait: true })
    await c.machine.remove(m)
  }
}
for (const d of ds) {
  if (!d.attached) {
    try { await c.disk.remove(d) } catch {}
  }
}
for (const n of ns) {
  if (n.name?.startsWith('rv-')) {
    try { await c.network.remove(n) } catch {}
  }
}
for (const p of ps) {
  if (p.name?.startsWith('rv-')) {
    try { await c.point.remove(p) } catch {}
  }
}
const [m2, d2, n2, p2] = await Promise.all([c.machine.list(), c.disk.list(), c.network.list(), c.point.list()])
console.log('AFTER', { m: m2.length, d: d2.length, n: n2.length, p: p2.length, poolUsed: (await c.cluster.totals()).poolUsed })
await c.close?.()
