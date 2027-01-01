import assert from 'node:assert/strict'
import test from 'node:test'
import {
  buildOverlayConfig,
  captureMeshCluster,
  freezeCommand,
  netemCommand,
  partitionCommand,
  vxlanRebindCommand,
  vxlanSetupCommand,
} from './vxlan.mjs'

test('buildOverlayConfig assigns deterministic IPs and unicast MACs', () => {
  const cfg = buildOverlayConfig(['etcd-1', 'etcd-2', 'etcd-3'])
  assert.deepEqual(cfg.ips, {
    'etcd-1': '10.99.0.1',
    'etcd-2': '10.99.0.2',
    'etcd-3': '10.99.0.3',
  })
  assert.equal(cfg.macs['etcd-1'], '02:99:00:00:00:01')
  assert.equal(cfg.macs['etcd-3'], '02:99:00:00:00:03')
})

test('vxlanSetupCommand omits local IP so live FDB rebinding preserves TCP sockets', () => {
  const names = ['n1', 'n2']
  const cfg = buildOverlayConfig(names)
  const cmd = vxlanSetupCommand({
    name: 'n1',
    underlayIp: '10.64.0.2',
    nodeNames: names,
    overlay: { ...cfg, underlayIps: { n1: '10.64.0.2', n2: '10.64.0.3' } },
  })
  assert.ok(cmd.includes('type vxlan id 42 dstport 4789 dev "$DEV" nolearning'))
  assert.ok(!cmd.includes(' local '))
  assert.ok(cmd.includes('bridge fdb replace 02:99:00:00:00:02 dev vxlan0 dst 10.64.0.3 permanent'))
})

test('vxlanRebindCommand only replaces peer FDB entries', () => {
  const names = ['n1', 'n2', 'n3']
  const cfg = buildOverlayConfig(names)
  const cmd = vxlanRebindCommand({
    name: 'n1',
    nodeNames: names,
    macs: cfg.macs,
    newUnderlayIps: { n1: '10.64.1.2', n2: '10.64.1.3', n3: '10.64.1.4' },
  })
  assert.ok(!cmd.includes('10.64.1.2'))
  assert.ok(cmd.includes('dst 10.64.1.3'))
  assert.ok(cmd.includes('dst 10.64.1.4'))
  assert.ok(!cmd.includes('ip link add'))
})

test('freeze, partition, and netem commands generate valid kernel rules', () => {
  assert.ok(freezeCommand().includes('-i vxlan0 -j DROP && iptables -I OUTPUT -o vxlan0 -j DROP'))
  assert.ok(partitionCommand({ peerOverlayIp: '10.99.0.2', symmetric: false }).includes('-d 10.99.0.2 -j DROP'))
  assert.ok(!partitionCommand({ peerOverlayIp: '10.99.0.2', symmetric: false }).includes('-s 10.99.0.2'))
  assert.equal(
    netemCommand({ delayMs: 40, jitterMs: 10, lossPct: 5 }),
    'tc qdisc replace dev vxlan0 root netem delay 40ms 10ms loss 5%'
  )
  assert.ok(netemCommand({ delayMs: 0, lossPct: 0 }).includes('tc qdisc del dev vxlan0 root'))
})

test('rejects unsafe shell characters in device, IP, node name, and netem params', () => {
  assert.throws(() => freezeCommand('vxlan0; id'), /Unsafe network device/)
  assert.throws(() => partitionCommand({ peerOverlayIp: '10.99.0.1; rm -rf /' }), /Invalid IPv4/)
  assert.throws(() => buildOverlayConfig(['n1', 'n2;evil']), /Unsafe node name/)
  assert.throws(() => buildOverlayConfig(['n1', 'n1']), /Duplicate node name/)
  assert.throws(() => netemCommand({ lossPct: 120 }), /Invalid lossPct/)
})

test('captureMeshCluster fails closed on freeze error without capturing', async () => {
  let captured = 0
  const calls = []
  const client = {
    machine: {
      async exec(vm, cmd) {
        calls.push({ vm, cmd: cmd[2] })
        if (vm === 'v2' && cmd[2].includes('iptables -I')) return { code: 1, output: [], errors: Buffer.from('perm denied') }
        return { code: 0, output: [], errors: [] }
      },
      async capture() { captured++; return { id: 'pt-x' } },
    },
    async waitForReady(p) { return p },
  }
  const owned = { points: [] }
  await assert.rejects(
    () => captureMeshCluster(client, { nodeNames: ['n1', 'n2'], vms: { n1: 'v1', n2: 'v2' } }, 'cp', { runId: 'r', owned }),
    /freeze failed on n2/
  )
  assert.equal(captured, 0)
  assert.ok(calls.some(c => c.vm === 'v1' && c.cmd.includes('iptables -D')), 'must unfreeze v1 in finally')
})

test('captureMeshCluster tracks created points and unfreezes all VMs on partial capture failure', async () => {
  const unfrozen = []
  const client = {
    machine: {
      async exec(vm, cmd) {
        if (cmd[2].includes('iptables -D')) unfrozen.push(vm)
        return { code: 0, output: [], errors: [] }
      },
      async capture(vm) {
        if (vm === 'v2') throw new Error('boom on v2')
        return { id: 'pt-n1' }
      },
    },
    async waitForReady(p) { return p },
  }
  const owned = { points: [] }
  await assert.rejects(
    () => captureMeshCluster(client, { nodeNames: ['n1', 'n2'], vms: { n1: 'v1', n2: 'v2' } }, 'cp', { runId: 'r', owned }),
    /capture failed on 1 node/
  )
  assert.deepEqual(owned.points, ['pt-n1'], 'created sibling point must still be tracked for cleanup')
  assert.deepEqual(unfrozen.sort(), ['v1', 'v2'], 'all VMs must be unfrozen in finally')
})
