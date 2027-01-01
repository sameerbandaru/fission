import { createRequire } from 'node:module'
const require = createRequire('/home/boxd/fission/package.json')
const { connect } = require('virtax')
const c = await connect()
let vm = null, disk = null, net = null
try {
  net = await c.network.create({ name: 'probe-net-tmp' })
  const { getRegistryCredential } = await import('../config.mjs')
  const from = await c.image.oci('10.45.225.97:5000/raftiverse-etcd:v1', { credentials: getRegistryCredential() })
  disk = from.disk
  vm = await c.machine.create({
    name: 'probe-vm-tmp', from, memory: 256 * 1024 ** 2,
    devices: [c.machine.device.net({ name: 'main', network: net, egress: false })],
  })
  const r = await c.machine.until(vm, 'running')
  const cmd = [
    'uname -a',
    'ls -la /dev/net/tun 2>&1 || true',
    'ip link add vx0 type vxlan id 42 dstport 4789 2>&1 && echo VXLAN_OK || echo VXLAN_NO',
    'ip tunnel add t0 mode ipip local 127.0.0.1 remote 127.0.0.2 2>&1 && echo IPIP_OK || echo IPIP_NO',
    'ip link add d0 type dummy 2>&1 && echo DUMMY_OK || echo DUMMY_NO',
    'iptables -t nat -L -n 2>&1 | head -n 3 && echo NAT_OK || echo NAT_NO',
    'which tc 2>&1 && (tc qdisc add dev lo root netem delay 10ms 2>&1 && echo NETEM_OK && tc qdisc del dev lo root || echo NETEM_NO) || echo TC_NO',
    'ls /sys/kernel/btf/vmlinux 2>&1 || true',
  ].join('; ')
  const out = await c.machine.exec(r, ['sh', '-c', cmd])
  console.log(Buffer.from(out.output).toString())
  console.log('ERR:', Buffer.from(out.errors).toString())
} finally {
  if (vm) { try { await c.machine.stop(vm, { force: true, wait: true }) } catch {}; try { await c.machine.remove(vm) } catch {} }
  if (disk) { try { await c.disk.remove(disk) } catch {} }
  if (net) { try { await c.network.remove(net) } catch {} }
  await c.close?.()
}
