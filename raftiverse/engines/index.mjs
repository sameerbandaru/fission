// Shared boot & probe adapters for unmodified etcd v3.5.17, Redis 7, and NATS JetStream v2.10.22.
// Single source of truth imported by runner.mjs and live_*.mjs scripts to eliminate drift.

import { assertSafeNodeName, shExec } from '../mesh/vxlan.mjs'

const sleep = ms => new Promise(r => setTimeout(r, ms))
const safeKey = s => String(s).replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 48)

export function resolveEngineFamily(engine) {
  if (typeof engine !== 'string') throw new Error(`Invalid engine name: ${engine}`)
  if (engine.startsWith('etcd')) return 'etcd'
  if (engine.startsWith('redis')) return 'redis'
  if (engine.startsWith('nats')) return 'nats'
  throw new Error(`Unsupported runner engine "${engine}" (supported: etcd*, redis*, nats*)`)
}

export async function bootEtcd(client, group, { token = 'rv-runner', preVote = true, electionTimeoutMs = 1000, seedKey = 'seed', seedVal = 'v0' } = {}) {
  const initial = group.nodeNames.map(n => `${assertSafeNodeName(n)}=http://${group.overlay.ips[n]}:2380`).join(',')
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const cmd = [
      'nohup etcd',
      `--name ${assertSafeNodeName(n)}`,
      `--data-dir /var/lib/etcd/${n}`,
      `--listen-peer-urls http://${ip}:2380`,
      `--initial-advertise-peer-urls http://${ip}:2380`,
      `--listen-client-urls http://${ip}:2379,http://127.0.0.1:2379`,
      `--advertise-client-urls http://${ip}:2379`,
      `--initial-cluster-token ${safeKey(token)}`,
      `--initial-cluster ${initial}`,
      `--initial-cluster-state new`,
      `--heartbeat-interval 100`,
      `--election-timeout ${electionTimeoutMs}`,
      `--pre-vote=${preVote ? 'true' : 'false'}`,
      '>/var/log/etcd.log 2>&1 </dev/null & echo $! > /tmp/etcd.pid',
    ].join(' ')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start etcd failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms[group.nodeNames[0]],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips[group.nodeNames[0]]}:2379 endpoint health --command-timeout=2s`, 8)
    if (r.code === 0 && r.out.includes('healthy')) {
      if (seedKey) {
        const sr = await shExec(client, group.vms[group.nodeNames[0]],
          `ETCDCTL_API=3 etcdctl --endpoints=http://${group.overlay.ips[group.nodeNames[0]]}:2379 put ${safeKey(seedKey)} ${safeKey(seedVal)} --command-timeout=5s`, 10)
        if (sr.code !== 0) throw new Error(`etcd seed put failed: ${sr.err}`)
      }
      return { port: 2380, pidFile: '/tmp/etcd.pid' }
    }
    await sleep(300)
  }
  throw new Error('etcd quorum timeout')
}

export async function probeEtcd(client, group, branchName) {
  const alive = group.nodeNames.filter(n => !group.killed.has(n))
  const statuses = []
  let leader = null
  for (const n of alive) {
    const ip = group.overlay.ips[n]
    const r = await shExec(client, group.vms[n],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 endpoint status -w json --command-timeout=3s`, 6)
    if (r.code === 0) {
      try {
        const s = JSON.parse(r.out)[0]?.Status
        statuses.push({ node: n, term: s?.raftTerm, index: s?.raftIndex, leader: s?.leader, member: s?.header?.member_id })
        if (s?.header?.member_id && s?.header?.member_id === s?.leader) leader = n
      } catch {}
    }
  }
  let writeOk = false
  let readVal = ''
  const key = `branch_${safeKey(branchName)}`
  if (leader || alive.length >= 2) {
    const target = leader ?? alive[0]
    const ip = group.overlay.ips[target]
    const pr = await shExec(client, group.vms[target],
      `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 put ${key} ok --command-timeout=4s`, 8)
    writeOk = pr.code === 0
    if (writeOk) {
      const gr = await shExec(client, group.vms[target],
        `ETCDCTL_API=3 etcdctl --endpoints=http://${ip}:2379 get ${key} --consistency=l --print-value-only --command-timeout=3s`, 6)
      readVal = gr.code === 0 ? gr.out : ''
    }
  }
  const terms = [...new Set(statuses.map(s => s.term).filter(x => x != null))]
  return { healthyNodes: statuses.length, aliveNodes: alive.length, leader, terms, writeOk, readVal, statuses }
}

export async function bootRedis(client, group, { seedKey = 'seed', seedVal = 'v0' } = {}) {
  const primary = group.nodeNames[0]
  const primaryIp = group.overlay.ips[primary]
  for (const n of group.nodeNames) {
    const ip = group.overlay.ips[n]
    const rep = n === primary ? '' : `--replicaof ${primaryIp} 6379`
    const cmd = [
      `nohup redis-server --bind ${ip} 127.0.0.1 --protected-mode no --port 6379`,
      `--dir /var/lib/redis --appendonly no --save ""`,
      `--repl-diskless-sync yes --repl-diskless-sync-delay 0`,
      `--pidfile /tmp/redis.pid --loglevel notice`,
      rep,
      `>/var/log/redis/redis.log 2>&1 </dev/null & echo $! > /tmp/redis.pid`,
    ].join(' ')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start redis failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 20000
  while (Date.now() < end) {
    const r = await shExec(client, group.vms[primary], `redis-cli -h ${primaryIp} -p 6379 --raw INFO replication`, 8)
    const online = (r.out.match(/state=online/g) || []).length
    if (r.code === 0 && online === group.nodeNames.length - 1) {
      if (seedKey) {
        const sr = await shExec(client, group.vms[primary], `redis-cli -h ${primaryIp} -p 6379 --raw SET ${safeKey(seedKey)} ${safeKey(seedVal)}`, 8)
        if (sr.code !== 0) throw new Error(`redis seed SET failed: ${sr.err}`)
      }
      return { port: 6379, pidFile: '/tmp/redis.pid' }
    }
    await sleep(250)
  }
  throw new Error('redis replicas did not come online')
}

export async function probeRedis(client, group, branchName) {
  const alive = group.nodeNames.filter(n => !group.killed.has(n))
  if (alive.length === 0) {
    return { aliveNodes: 0, primary: null, writeOk: false, waitAckedReplicas: 0, readVal: '' }
  }
  const primary = alive.includes(group.nodeNames[0]) ? group.nodeNames[0] : alive[0]
  const pIp = group.overlay.ips[primary]
  if (primary !== group.nodeNames[0]) {
    await shExec(client, group.vms[primary], `redis-cli -h ${pIp} -p 6379 --raw REPLICAOF NO ONE`, 8)
    for (const r of alive.filter(x => x !== primary)) {
      await shExec(client, group.vms[r], `redis-cli -h ${group.overlay.ips[r]} -p 6379 --raw REPLICAOF ${pIp} 6379`, 8)
    }
    await sleep(500)
  }
  const key = `branch_${safeKey(branchName)}`
  const sr = await shExec(client, group.vms[primary],
    `printf 'SET ${key} ok\\nWAIT 1 700\\n' | redis-cli -h ${pIp} -p 6379 --raw`, 10)
  const lines = sr.out.split('\n').map(s => s.trim()).filter(Boolean)
  const ackedReplicas = Number(lines[lines.length - 1] ?? '0')
  const gr = await shExec(client, group.vms[primary], `redis-cli -h ${pIp} -p 6379 --raw GET ${key}`, 8)
  return {
    aliveNodes: alive.length,
    primary,
    writeOk: lines[0] === 'OK',
    waitAckedReplicas: Number.isNaN(ackedReplicas) ? 0 : ackedReplicas,
    readVal: gr.out,
  }
}

export async function bootNats(client, group, { clusterName = 'rv-nats' } = {}) {
  for (const n of group.nodeNames) {
    const sn = assertSafeNodeName(n)
    const ip = group.overlay.ips[n]
    const routes = group.nodeNames.filter(p => p !== n).map(p => `"nats://${group.overlay.ips[p]}:6222"`).join(', ')
    const conf = [
      `server_name: ${sn}`,
      `host: 0.0.0.0`,
      `port: 4222`,
      `http_port: 8222`,
      `jetstream { store_dir: /var/lib/nats/${sn} }`,
      `cluster {`,
      `  name: ${safeKey(clusterName)}`,
      `  listen: ${ip}:6222`,
      `  routes: [${routes}]`,
      `}`,
    ].join('\n')
    const cmd = [
      `mkdir -p /var/lib/nats/${sn}`,
      `cat <<'EOF' > /tmp/nats.conf\n${conf}\nEOF`,
      `nohup nats-server -c /tmp/nats.conf >/var/log/nats/nats.log 2>&1 </dev/null & echo $! > /tmp/nats.pid`,
    ].join('\n')
    const r = await shExec(client, group.vms[n], cmd)
    if (r.code !== 0) throw new Error(`start nats failed on ${n}: ${r.err}`)
  }
  const end = Date.now() + 25000
  while (Date.now() < end) {
    for (const n of group.nodeNames) {
      const r = await shExec(client, group.vms[n], 'curl -fsS http://127.0.0.1:8222/jsz 2>/dev/null || true')
      if (r.out.includes('"meta_cluster"')) {
        try {
          const mc = JSON.parse(r.out).meta_cluster
          if (mc?.leader && ((mc?.cluster_size ?? 0) >= group.nodeNames.length || (mc?.replicas?.length ?? 0) >= group.nodeNames.length - 1)) {
            const pIp = group.overlay.ips[group.nodeNames[0]]
            await shExec(client, group.vms[group.nodeNames[0]], `python3 /opt/nats/js_client.py ${pIp} create ORDERS orders.* ${group.nodeNames.length}`, 12)
            await shExec(client, group.vms[group.nodeNames[0]], `python3 /opt/nats/js_client.py ${pIp} pub orders.seed v0`, 12)
            return { port: 6222, pidFile: '/tmp/nats.pid' }
          }
        } catch {}
      }
    }
    await sleep(300)
  }
  throw new Error('nats cluster quorum timeout')
}

export async function probeNats(client, group, branchName) {
  const alive = group.nodeNames.filter(n => !group.killed.has(n))
  if (alive.length === 0) return { aliveNodes: 0, healthyNodes: 0, writeOk: false, readVal: '' }
  const subj = `orders.${safeKey(branchName)}`
  let writeOk = false
  let readVal = ''
  let healthyNodes = 0
  for (const n of alive) {
    const ip = group.overlay.ips[n]
    const info = await shExec(client, group.vms[n], `python3 /opt/nats/js_client.py ${ip} info ORDERS`, 8)
    if (info.code === 0 && info.out.includes('"state"')) healthyNodes++
    if (!writeOk) {
      const pr = await shExec(client, group.vms[n], `python3 /opt/nats/js_client.py ${ip} pub ${subj} ok`, 8)
      if (pr.code === 0 && pr.out.includes('"seq":')) {
        writeOk = true
        const m = pr.out.match(/"seq"\s*:\s*(\d+)/)
        if (m) {
          const gr = await shExec(client, group.vms[n], `python3 /opt/nats/js_client.py ${ip} get ORDERS ${m[1]}`, 8)
          if (gr.code === 0) {
            try { readVal = JSON.parse(gr.out).decoded ?? '' } catch {}
          }
        }
      }
    }
  }
  return { aliveNodes: alive.length, healthyNodes, writeOk, readVal }
}
