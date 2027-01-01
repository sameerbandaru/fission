# `docs.virtax.dev` Native Capability Audit & Upgrade Plan

Audited against **`https://docs.virtax.dev/llms.txt`**, `boxd-sh/virtax` `v0.1.30`, and our live host (`Virtax 0.1.21`, `build 8c7846ee18fee6db`, `rules: 10`).

| Native Virtax Primitive (`docs.virtax.dev`) | Before | Status in Raftiverse | Why It Matters for Judging (`V`) |
|---|---|---|---|
| `machine.capture()` + `image.point()` | Used | Live (20/20 × 4 engines) | Instant CoW multi-VM branching |
| `network.create()` + `egress: false` | Used | Live | Per-universe private network isolation |
| `machine.stop(force=true)` | Used | Live (21 power-cut worlds) | Hard VM power-cut faults |
| **`machine.pause()` / `resume()`** | Unused (`iptables` DROP) | **Live OK (`live_virtax_native.mjs`)** | Hypervisor paused all 3 `etcd` VMs in **`13.06 ms`**, total freeze+capture **`183.88 ms`**, fork **`540.19 ms`**, `samePids=true`, `sameTcp=true` |
| **`machine.hibernate()` / `wake()`** | Unused | **Live OK (`live_virtax_native.mjs`)** | Active 3-VM `etcd` cluster hibernated in **`434.03 ms`**, woke in **`217.12 ms`**, `samePids=true`, `sameTcp=true`, linearizable `GET` intact |
| **`machine.tunnel(vm, port)`** | Unused (`exec` only) | **Live OK (`live_virtax_native.mjs`)** | Direct host gRPC TCP tunnel into `egress: false`, zero-public-port forked `etcd:2379` (`/health` & `/version` `ok=true`, 0 exec) |
| **`machine.fs` (`write` / `readText`)** | Unused | **Live OK (`live_virtax_native.mjs`)** | `markerMatch=true`, read `17,891 B` of `/var/log/etcd.log` with zero shell exec |
| **`disk.create()` + `addBlock()` + `disk.copy()`** | Unused | **Live OK (`live_virtax_native.mjs`)** | Hot-plugged ext4 + instant CoW copy: `orig="wal-v0"`, `copy="wal-child-mutated"` (`cowIsolated=true`) |
| **`machine.addMemory()`** | Unused | **Live OK (`live_virtax_native.mjs`)** | Zero-restart RAM hot-plug (`most: { cpus: 2, memory: 512 MiB }`): `213,368 → 344,440 KiB` (`+128 MiB`), `samePid=true` |
| **`point.pin()` / `unpin()`** | Unused | **Accepted (`live_virtax_native.mjs`)** | Accepted on `worker-0` (`target=1`); `pinned.on` was still `[]` at `+600 ms` (async worker fetch not waited to completion) |
| **`machine.setEgress()`** | Unused | **Live OK (`live_virtax_native.mjs`)** | Runtime eBPF rule array applied (`allow 203.0.113.1:443 tcp / deny 0.0.0.0/0`) and restored to `false` |
| **`events.watch()` + `labels`** | Unused | **Live OK (`live_virtax_native.mjs`)** | `79` streamed gRPC cluster events; `list({ labels })` matched exact `3` run-scoped VMs |
| **`spawn({ keep: true, as })` + `join()`** | Unused | **Live OK (`live_virtax_native.mjs`)** | Detached survivor re-joined by name (`survivor-done`) |
| `machine.move()` / `back()` / `node.drain()` | N/A | Multi-worker only | Requires ≥ 2 workers (our boxd host is a single-worker `worker-0` cluster) |
| `host_services` / `guest_services` (`before-capture`, `after-start-from-point`, `after-wake`) | N/A | Cluster-config (`cluster.toml`) | Highest-leverage future self-hosted integration: replace guest scripts with native `virtax-init` lifecycle hooks |
| `port` / `host` / `gateway` / `certificate` / `secret` | Unused by design | Intentionally off | Security design: forked test universes keep `0` public ports/hosts and `egress: false` |
