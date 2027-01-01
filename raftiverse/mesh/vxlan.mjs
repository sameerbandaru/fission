// Reusable Zero-Restart Kernel VXLAN L2/L3 Mesh Engine for Virtax 0.1.21 microVMs.
// Works with ANY unmodified multi-VM Linux service (etcd, Redis, NATS, custom binaries):
//   - Fixed overlay CIDR (default 10.99.0.0/24) with deterministic MACs & static ARP
//   - Dynamic `bridge fdb replace` rebinding on every fork -> ZERO process restart,
//     ALL open kernel TCP sockets stay ESTABLISHED across new Virtax private networks
//   - Kernel `iptables` wire-freeze/unfreeze & asymmetric partitions
//   - Kernel `tc netem` latency, jitter, packet loss, corruption, reordering

export function buildOverlayConfig(nodeNames, subnetPrefix = '10.99.0') {
  if (!Array.isArray(nodeNames) || nodeNames.length < 2 || nodeNames.length > 250) {
    throw new Error('nodeNames must contain between 2 and 250 entries')
  }
  const ips = {}
  const macs = {}
  nodeNames.forEach((name, idx) => {
    const oct = idx + 1
    ips[name] = `${subnetPrefix}.${oct}`
    macs[name] = `02:99:00:00:00:${oct.toString(16).padStart(2, '0')}`
  })
  return { subnetPrefix, ips, macs }
}

export function vxlanSetupCommand({ name, underlayIp, nodeNames, overlay, vni = 42, dstPort = 4789, mtu = 1400 }) {
  const fdbAndArp = nodeNames
    .filter(p => p !== name)
    .map(p => [
      `bridge fdb replace ${overlay.macs[p]} dev vxlan0 dst ${overlay.underlayIps[p]} permanent`,
      `ip neigh replace ${overlay.ips[p]} lladdr ${overlay.macs[p]} nud permanent dev vxlan0`,
    ].join('; '))
    .join('; ')
  return [
    `DEV=$(ip -o addr show | awk '/ ${underlayIp}\\//{print $2}' | head -n1)`,
    `[ -n "$DEV" ] || DEV=eth0`,
    `ip link add vxlan0 type vxlan id ${vni} dstport ${dstPort} dev "$DEV" nolearning 2>/dev/null || true`,
    `ip link set vxlan0 address ${overlay.macs[name]} mtu ${mtu}`,
    `ip addr replace ${overlay.ips[name]}/24 dev vxlan0`,
    `ip link set vxlan0 up`,
    fdbAndArp,
  ].join('; ')
}

export function vxlanRebindCommand({ name, nodeNames, macs, newUnderlayIps }) {
  return nodeNames
    .filter(p => p !== name)
    .map(p => `bridge fdb replace ${macs[p]} dev vxlan0 dst ${newUnderlayIps[p]} permanent`)
    .join('; ')
}

export function freezeCommand(dev = 'vxlan0') {
  return `iptables -I INPUT -i ${dev} -j DROP; iptables -I OUTPUT -o ${dev} -j DROP`
}

export function unfreezeCommand(dev = 'vxlan0') {
  return `iptables -D INPUT -i ${dev} -j DROP 2>/dev/null || true; iptables -D OUTPUT -o ${dev} -j DROP 2>/dev/null || true`
}

export function partitionCommand({ peerOverlayIp, symmetric = true, dev = 'vxlan0' }) {
  const rules = [`iptables -I OUTPUT -o ${dev} -d ${peerOverlayIp} -j DROP`]
  if (symmetric) rules.push(`iptables -I INPUT -i ${dev} -s ${peerOverlayIp} -j DROP`)
  return rules.join('; ')
}

export function healCommand(dev = 'vxlan0') {
  return `iptables -F INPUT; iptables -F OUTPUT`
}

export function netemCommand({
  delayMs = 0, jitterMs = 0, lossPct = 0, reorderPct = 0, corruptPct = 0, duplicatePct = 0, dev = 'vxlan0',
}) {
  if (delayMs <= 0 && lossPct <= 0 && reorderPct <= 0 && corruptPct <= 0 && duplicatePct <= 0) {
    return `tc qdisc del dev ${dev} root 2>/dev/null || true`
  }
  const parts = ['tc qdisc replace dev', dev, 'root netem']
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
    await Promise.all(nodeNames.map(n => shExec(client, vms[n], unfreezeCommand())))
  }

  return {
    label, network: network.id, nodeNames, overlay: cfg,
    vms, vmIds, disks, underlayIps: ips, killed: new Set(),
    createMs: Number((performance.now() - t0).toFixed(2)),
  }
}

export async function captureMeshCluster(client, group, name, { runId, owned, deadlineMs = 120000 }) {
  const t0 = performance.now()
  const dl = () => ({ signal: AbortSignal.timeout(deadlineMs) })
  await Promise.all(group.nodeNames.map(n => shExec(client, group.vms[n], freezeCommand())))
  const raw = await Promise.all(
    group.nodeNames.map(n => client.machine.capture(group.vms[n], { name: `${runId}-${name}-${n}` }))
  )
  const points = {}
  for (let i = 0; i < group.nodeNames.length; i++) {
    owned.points.push(raw[i].id)
    points[group.nodeNames[i]] = await client.waitForReady(raw[i], dl())
  }
  const pauseMs = Number((performance.now() - t0).toFixed(2))
  await Promise.all(group.nodeNames.map(n => shExec(client, group.vms[n], unfreezeCommand())))
  return { points, pauseMs }
}

export async function inspectSockets(client, vm, port, pidFile) {
  const pidR = await shExec(client, vm, `P=$(cat ${pidFile}); echo "$P"; if [ -d "/proc/$P" ]; then echo ALIVE; else echo DEAD; fi`)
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
