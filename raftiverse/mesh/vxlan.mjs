// Reusable Zero-Restart Kernel VXLAN L2/L3 Mesh Engine for Virtax microVMs.
// Works with ANY unmodified multi-VM Linux service (etcd, Redis, NATS, custom binaries):
//   - Fixed overlay CIDR (default 10.99.0.0/24) with deterministic MACs & static ARP
//   - Dynamic `bridge fdb replace` rebinding on every fork -> ZERO process restart,
//     ALL open kernel TCP sockets stay ESTABLISHED across new Virtax private networks
//   - Kernel `iptables` wire-freeze/unfreeze & asymmetric partitions
//   - Kernel `tc netem` latency, jitter, packet loss, corruption, reordering
// All shell-interpolated arguments are strictly validated against injection.

const DEV_RE = /^[a-zA-Z0-9._-]{1,15}$/
const IPV4_RE = /^(?:25[0-5]|2[0-4]\d|1?\d?\d)(?:\.(?:25[0-5]|2[0-4]\d|1?\d?\d)){3}$/
const MAC_RE = /^[0-9a-fA-F]{2}(?::[0-9a-fA-F]{2}){5}$/
const NODE_RE = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,47}$/

export function assertSafeDev(dev) {
  if (typeof dev !== 'string' || !DEV_RE.test(dev)) {
    throw new Error(`Unsafe network device name: ${JSON.stringify(dev)}`)
  }
  return dev
}

export function assertSafeIpv4(ip) {
  if (typeof ip !== 'string' || !IPV4_RE.test(ip)) {
    throw new Error(`Invalid IPv4 address: ${JSON.stringify(ip)}`)
  }
  return ip
}

export function assertSafeMac(mac) {
  if (typeof mac !== 'string' || !MAC_RE.test(mac)) {
    throw new Error(`Invalid MAC address: ${JSON.stringify(mac)}`)
  }
  return mac
}

export function assertSafeNodeName(name) {
  if (typeof name !== 'string' || !NODE_RE.test(name)) {
    throw new Error(`Unsafe node name: ${JSON.stringify(name)}`)
  }
  return name
}

export function assertSafePath(p) {
  if (typeof p !== 'string' || !/^\/[a-zA-Z0-9._/-]+$/.test(p)) {
    throw new Error(`Unsafe file path: ${JSON.stringify(p)}`)
  }
  return p
}

export function buildOverlayConfig(nodeNames, subnetPrefix = '10.99.0') {
  if (!Array.isArray(nodeNames) || nodeNames.length < 2 || nodeNames.length > 250) {
    throw new Error('nodeNames must contain between 2 and 250 entries')
  }
  if (!/^(?:25[0-5]|2[0-4]\d|1?\d?\d)(?:\.(?:25[0-5]|2[0-4]\d|1?\d?\d)){2}$/.test(subnetPrefix)) {
    throw new Error(`Invalid subnet prefix: ${JSON.stringify(subnetPrefix)}`)
  }
  const seen = new Set()
  const ips = {}
  const macs = {}
  nodeNames.forEach((name, idx) => {
    assertSafeNodeName(name)
    if (seen.has(name)) throw new Error(`Duplicate node name: ${name}`)
    seen.add(name)
    const oct = idx + 1
    ips[name] = `${subnetPrefix}.${oct}`
    macs[name] = `02:99:00:00:00:${oct.toString(16).padStart(2, '0')}`
  })
  return { subnetPrefix, ips, macs }
}

export function vxlanSetupCommand({ name, underlayIp, nodeNames, overlay, vni = 42, dstPort = 4789, mtu = 1400 }) {
  assertSafeNodeName(name)
  assertSafeIpv4(underlayIp)
  if (!Number.isInteger(vni) || vni < 1 || vni > 16777215) throw new Error(`Invalid VNI: ${vni}`)
  if (!Number.isInteger(dstPort) || dstPort < 1 || dstPort > 65535) throw new Error(`Invalid dstPort: ${dstPort}`)
  if (!Number.isInteger(mtu) || mtu < 576 || mtu > 9000) throw new Error(`Invalid MTU: ${mtu}`)

  const fdbAndArp = nodeNames
    .filter(p => p !== name)
    .map(p => {
      const mac = assertSafeMac(overlay.macs[p])
      const dst = assertSafeIpv4(overlay.underlayIps[p])
      const ovIp = assertSafeIpv4(overlay.ips[p])
      return [
        `bridge fdb replace ${mac} dev vxlan0 dst ${dst} permanent`,
        `ip neigh replace ${ovIp} lladdr ${mac} nud permanent dev vxlan0`,
      ].join('; ')
    })
    .join('; ')
  const myMac = assertSafeMac(overlay.macs[name])
  const myOvIp = assertSafeIpv4(overlay.ips[name])
  return [
    `DEV=$(ip -o addr show | awk '/ ${underlayIp}\\//{print $2}' | head -n1)`,
    `[ -n "$DEV" ] || DEV=eth0`,
    `ip link add vxlan0 type vxlan id ${vni} dstport ${dstPort} dev "$DEV" nolearning 2>/dev/null || true`,
    `ip link set vxlan0 address ${myMac} mtu ${mtu}`,
    `ip addr replace ${myOvIp}/24 dev vxlan0`,
    `ip link set vxlan0 up`,
    fdbAndArp,
  ].join('; ')
}

export function vxlanRebindCommand({ name, nodeNames, macs, newUnderlayIps }) {
  assertSafeNodeName(name)
  return nodeNames
    .filter(p => p !== name)
    .map(p => {
      const mac = assertSafeMac(macs[p])
      const dst = assertSafeIpv4(newUnderlayIps[p])
      return `bridge fdb replace ${mac} dev vxlan0 dst ${dst} permanent`
    })
    .join('; ')
}

export function freezeCommand(dev = 'vxlan0') {
  const d = assertSafeDev(dev)
  return `iptables -I INPUT -i ${d} -j DROP && iptables -I OUTPUT -o ${d} -j DROP`
}

export function unfreezeCommand(dev = 'vxlan0') {
  const d = assertSafeDev(dev)
  return `iptables -D INPUT -i ${d} -j DROP 2>/dev/null || true; iptables -D OUTPUT -o ${d} -j DROP 2>/dev/null || true`
}

export function partitionCommand({ peerOverlayIp, symmetric = true, dev = 'vxlan0' }) {
  const d = assertSafeDev(dev)
  const ip = assertSafeIpv4(peerOverlayIp)
  const rules = [`iptables -I OUTPUT -o ${d} -d ${ip} -j DROP`]
  if (symmetric) rules.push(`iptables -I INPUT -i ${d} -s ${ip} -j DROP`)
  return rules.join(' && ')
}

export function healCommand(dev = 'vxlan0') {
  assertSafeDev(dev)
  return `iptables -F INPUT && iptables -F OUTPUT`
}

function assertPct(name, v) {
  if (typeof v !== 'number' || Number.isNaN(v) || v < 0 || v > 100) {
    throw new Error(`Invalid ${name}: ${v} (must be 0..100)`)
  }
}

export function netemCommand({
  delayMs = 0, jitterMs = 0, lossPct = 0, reorderPct = 0, corruptPct = 0, duplicatePct = 0, dev = 'vxlan0',
}) {
  const d = assertSafeDev(dev)
  assertPct('lossPct', lossPct)
  assertPct('reorderPct', reorderPct)
  assertPct('corruptPct', corruptPct)
  assertPct('duplicatePct', duplicatePct)
  if (typeof delayMs !== 'number' || delayMs < 0 || delayMs > 60000) throw new Error(`Invalid delayMs: ${delayMs}`)
  if (typeof jitterMs !== 'number' || jitterMs < 0 || jitterMs > 60000) throw new Error(`Invalid jitterMs: ${jitterMs}`)

  if (delayMs <= 0 && lossPct <= 0 && reorderPct <= 0 && corruptPct <= 0 && duplicatePct <= 0) {
    return `tc qdisc del dev ${d} root 2>/dev/null || true`
  }
  const parts = ['tc qdisc replace dev', d, 'root netem']
  if (delayMs > 0) {
    parts.push('delay', `${delayMs}ms`)
    if (jitterMs > 0) parts.push(`${jitterMs}ms`)
  } else if (reorderPct > 0) {
    parts.push('delay', '10ms')
  }
  if (lossPct > 0) parts.push('loss', `${lossPct}%`)
  if (reorderPct > 0) parts.push('reorder', `${reorderPct}%`, '50%')
  if (corruptPct > 0) parts.push('corrupt', `${corruptPct}%`)
  if (duplicatePct > 0) parts.push('duplicate', `${duplicatePct}%`)
  return parts.join(' ')
}

export async function shExec(client, vm, cmd, timeout = 30) {
  const res = await client.machine.exec(vm, ['sh', '-c', cmd], { timeout })
  return {
    code: res.code,
    out: Buffer.from(res.output ?? []).toString().trim(),
    err: Buffer.from(res.errors ?? []).toString().trim(),
  }
}

export async function createMeshCluster(client, {
  runId, label, nodeNames, image, regCred, memoryBytes = 256 * 1024 ** 2,
  subnetPrefix = '10.99.0', points = null, unfreeze = true, owned, deadlineMs = 120000,
}) {
  const t0 = performance.now()
  const dl = () => ({ signal: AbortSignal.timeout(deadlineMs) })
  const network = await client.network.create({ name: `${runId}-${label}` })
  owned.networks.push(network.id)
  const cfg = buildOverlayConfig(nodeNames, subnetPrefix)
  const vms = {}, vmIds = {}, disks = {}, ips = {}

  for (const name of nodeNames) {
    const sel = points ? points[name] : null
    const from = sel
      ? await client.image.point(sel, dl())
      : await client.image.oci(image, { credentials: regCred, ...dl() })
    if (sel && from.disk === sel.disks?.boot) throw new Error(`reused point boot disk for ${name}`)
    owned.disks.push(from.disk)
    disks[name] = from.disk
    const vm = await client.machine.create({
      name: `${runId}-${label}-${name}`,
      from,
      ...(!points && { memory: memoryBytes }),
      devices: [client.machine.device.net({ name: 'main', network, egress: false })],
    })
    owned.machines.push(vm.id)
    const running = await client.machine.until(vm, 'running', dl())
    const net = await client.machine.net(running, 'main')
    if (net.network !== network.id || net.egress !== false) {
      throw new Error(`isolation violation on ${label}/${name}`)
    }
    vms[name] = running
    vmIds[name] = running.id
    ips[name] = net.ip
  }

  for (const name of nodeNames) {
    const cmd = !points
      ? vxlanSetupCommand({
          name, underlayIp: ips[name], nodeNames,
          overlay: { ...cfg, underlayIps: ips },
        })
      : vxlanRebindCommand({ name, nodeNames, macs: cfg.macs, newUnderlayIps: ips })
    const r = await shExec(client, vms[name], cmd)
    if (r.code !== 0) throw new Error(`mesh ${points ? 'rebind' : 'setup'} failed on ${name}: ${r.err}`)
  }
  if (points && unfreeze) {
    const unfreezeResults = await Promise.all(nodeNames.map(n => shExec(client, vms[n], unfreezeCommand())))
    const bad = unfreezeResults.findIndex(r => r.code !== 0)
    if (bad !== -1) {
      throw new Error(`mesh unfreeze failed on ${nodeNames[bad]}: ${unfreezeResults[bad].err}`)
    }
  }

  return {
    label, network: network.id, nodeNames, overlay: cfg,
    vms, vmIds, disks, underlayIps: ips, killed: new Set(),
    createMs: Number((performance.now() - t0).toFixed(2)),
  }
}

/**
 * Fail-closed coordinated capture:
 *   1. Freezes every VM and verifies exit code 0 before taking any point.
 *   2. Captures all VMs using Promise.allSettled and immediately records every
 *      created point ID into `owned.points` even if a sibling fails.
 *   3. Always attempts to unfreeze every VM in `finally` so no VM stays dropped.
 */
export async function captureMeshCluster(client, group, name, { runId, owned, deadlineMs = 120000 }) {
  const t0 = performance.now()
  const dl = () => ({ signal: AbortSignal.timeout(deadlineMs) })
  const frozen = []
  let pauseMs = 0
  let captureErr = null
  const points = {}

  try {
    const freezeResults = await Promise.allSettled(
      group.nodeNames.map(async n => {
        const r = await shExec(client, group.vms[n], freezeCommand())
        if (r.code !== 0) throw new Error(`freeze failed on ${n} (code=${r.code}): ${r.err || r.out}`)
        frozen.push(n)
      })
    )
    const freezeFail = freezeResults.find(r => r.status === 'rejected')
    if (freezeFail) throw freezeFail.reason

    const capSettled = await Promise.allSettled(
      group.nodeNames.map(async n => {
        const raw = await client.machine.capture(group.vms[n], { name: `${runId}-${name}-${n}` })
        owned.points.push(raw.id)
        const ready = await client.waitForReady(raw, dl())
        return { n, ready }
      })
    )
    const capFailures = capSettled.filter(r => r.status === 'rejected')
    if (capFailures.length > 0) {
      throw new Error(`capture failed on ${capFailures.length} node(s): ${capFailures.map(f => f.reason?.message ?? String(f.reason)).join('; ')}`)
    }
    for (const item of capSettled) points[item.value.n] = item.value.ready
    pauseMs = Number((performance.now() - t0).toFixed(2))
  } catch (err) {
    captureErr = err
    throw err
  } finally {
    const toUnfreeze = frozen.length > 0 ? frozen : group.nodeNames
    const unf = await Promise.allSettled(
      toUnfreeze.map(async n => {
        const r = await shExec(client, group.vms[n], unfreezeCommand())
        if (r.code !== 0) throw new Error(`unfreeze failed on ${n} (code=${r.code}): ${r.err || r.out}`)
      })
    )
    const unfFail = unf.filter(r => r.status === 'rejected')
    if (!captureErr && unfFail.length > 0) {
      throw new Error(`unfreeze failed: ${unfFail.map(f => f.reason?.message ?? String(f.reason)).join('; ')}`)
    }
  }
  return { points, pauseMs }
}

export async function inspectSockets(client, vm, port, pidFile) {
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error(`Invalid port: ${port}`)
  const safePid = assertSafePath(pidFile)
  const pidR = await shExec(client, vm, `P=$(cat ${safePid}); echo "$P"; if [ -d "/proc/$P" ]; then echo ALIVE; else echo DEAD; fi`)
  const sockR = await shExec(client, vm, `ss -tnH state established '( sport = :${port} or dport = :${port} )' | awk '{print $3"->"$4}' | sort`)
  const lines = pidR.out.split('\n').map(s => s.trim())
  return {
    pid: lines[0] || null,
    alive: lines[1] === 'ALIVE',
    tcpSockets: sockR.out ? sockR.out.split('\n').filter(Boolean) : [],
  }
}

export async function destroyOwned(client, owned, deadlineMs = 120000) {
  const dl = () => ({ signal: AbortSignal.timeout(deadlineMs) })
  const errors = []
  await Promise.all([...owned.machines].map(async id => {
    try {
      const vm = await client.machine.get(id)
      if (vm.phase !== 'stopped') await client.machine.stop(vm, { force: true, wait: true, ...dl() })
      await client.machine.remove(vm)
    } catch (e) { errors.push(`vm ${id}: ${e.message}`) }
  }))
  await Promise.all([...owned.disks].map(async id => {
    try { await client.disk.remove(id) } catch (e) { errors.push(`disk ${id}: ${e.message}`) }
  }))
  await Promise.all([...owned.networks].map(async id => {
    try { await client.network.remove(id) } catch (e) { errors.push(`net ${id}: ${e.message}`) }
  }))
  await Promise.all([...owned.points].map(async id => {
    try { await client.point.remove(id) } catch (e) { errors.push(`point ${id}: ${e.message}`) }
  }))
  return errors
}
