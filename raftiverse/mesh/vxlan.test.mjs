import test from 'node:test'
import assert from 'node:assert/strict'
import {
  buildOverlayConfig,
  freezeCommand,
  netemCommand,
  partitionCommand,
  unfreezeCommand,
  vxlanRebindCommand,
  vxlanSetupCommand,
} from './vxlan.mjs'

test('buildOverlayConfig assigns deterministic IPs and unicast MACs', () => {
  const cfg = buildOverlayConfig(['n1', 'n2', 'n3'], '10.99.0')
  assert.deepEqual(cfg.ips, { n1: '10.99.0.1', n2: '10.99.0.2', n3: '10.99.0.3' })
  assert.deepEqual(cfg.macs, {
    n1: '02:99:00:00:00:01',
    n2: '02:99:00:00:00:02',
    n3: '02:99:00:00:00:03',
  })
  assert.throws(() => buildOverlayConfig(['solo']))
})

test('vxlanSetupCommand omits local IP so live FDB rebinding preserves TCP sockets', () => {
  const cfg = buildOverlayConfig(['r1', 'r2', 'r3'])
  const cmd = vxlanSetupCommand({
    name: 'r1',
    underlayIp: '10.200.0.11',
    nodeNames: ['r1', 'r2', 'r3'],
    overlay: { ...cfg, underlayIps: { r1: '10.200.0.11', r2: '10.200.0.12', r3: '10.200.0.13' } },
  })
  assert.match(cmd, /type vxlan id 42 dstport 4789/)
  assert.doesNotMatch(cmd, /local 10\.200\.0\.11/)
  assert.match(cmd, /bridge fdb replace 02:99:00:00:00:02 dev vxlan0 dst 10\.200\.0\.12 permanent/)
  assert.match(cmd, /ip neigh replace 10\.99\.0\.3 lladdr 02:99:00:00:00:03 nud permanent/)
})

test('vxlanRebindCommand only replaces peer FDB entries', () => {
  const cfg = buildOverlayConfig(['r1', 'r2', 'r3'])
  const cmd = vxlanRebindCommand({
    name: 'r2',
    nodeNames: ['r1', 'r2', 'r3'],
    macs: cfg.macs,
    newUnderlayIps: { r1: '10.201.1.1', r2: '10.201.1.2', r3: '10.201.1.3' },
  })
  assert.match(cmd, /02:99:00:00:00:01.*10\.201\.1\.1/)
  assert.match(cmd, /02:99:00:00:00:03.*10\.201\.1\.3/)
  assert.doesNotMatch(cmd, /02:99:00:00:00:02/)
})

test('freeze, partition, and netem commands generate valid kernel rules', () => {
  assert.match(freezeCommand(), /INPUT -i vxlan0 -j DROP/)
  assert.match(unfreezeCommand(), /OUTPUT -o vxlan0 -j DROP/)
  const asym = partitionCommand({ peerOverlayIp: '10.99.0.2', symmetric: false })
  assert.match(asym, /OUTPUT/)
  assert.doesNotMatch(asym, /INPUT/)
  assert.match(netemCommand({ delayMs: 40, jitterMs: 10, lossPct: 5 }), /netem delay 40ms 10ms loss 5%/)
  assert.match(netemCommand({ delayMs: 0, lossPct: 0 }), /tc qdisc del dev vxlan0 root/)
})
