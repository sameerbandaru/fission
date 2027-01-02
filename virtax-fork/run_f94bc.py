#!/usr/bin/env python3
import json, os, subprocess, sys, time, threading
from pathlib import Path

ENV = os.environ.copy()
REDIS_IMG = "10.45.225.97:5000/raftiverse-redis:v1"
ETCD_IMG = "10.45.225.97:5000/raftiverse-etcd:v1"

def vx(*args, check=True, timeout=60):
    p = subprocess.run(["vx", *args], env=ENV, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"vx {' '.join(args)} failed ({p.returncode}):\nSTDOUT: {p.stdout}\nSTDERR: {p.stderr}")
    return p

def vx_json(*args, timeout=60):
    return json.loads(vx("--json", *args, timeout=timeout).stdout)

def vx_exec(mch, sh_cmd, timeout=20, check=True):
    return vx("machine", "exec", "--no-terminal", "--timeout", str(timeout), mch, "--", "sh", "-c", sh_cmd, check=check, timeout=timeout+10)

class Cleaner:
    def __init__(self):
        self.machines, self.points, self.disks, self.networks = [], [], [], []
    def cleanup(self):
        for m in reversed(self.machines):
            vx("machine", "stop", m, "--force", check=False, timeout=20)
        for m in reversed(self.machines):
            vx("machine", "wait", m, "stopped", check=False, timeout=30)
            vx("machine", "remove", m, check=False, timeout=20)
        for p in reversed(self.points):
            vx("point", "remove", p, check=False, timeout=20)
        for d in reversed(self.disks):
            vx("disk", "remove", d, check=False, timeout=20)
        for n in reversed(self.networks):
            vx("network", "remove", n, check=False, timeout=20)

def run_redis_wire_counterfactual():
    c = Cleaner()
    t0 = time.time()
    try:
        vni = 20010
        ips = {"r1": "10.200.1.2", "r2": "10.200.1.3", "r3": "10.200.1.4"}
        src_net = vx_json("network", "create", "--name", "f94b-rd-src", "--range", "10.200.1.0/24", "--isolated-vni", str(vni))["id"]
        c.networks.append(src_net)
        d1 = vx_json("disk", "from-image", REDIS_IMG, "--name", "f94b-rd-d1")["id"]
        c.disks.append(d1); vx("disk", "wait", d1)
        d2 = vx_json("disk", "copy", d1, "--name", "f94b-rd-d2")["id"]
        d3 = vx_json("disk", "copy", d1, "--name", "f94b-rd-d3")["id"]
        c.disks.extend([d2, d3]); vx("disk", "wait", d2); vx("disk", "wait", d3)

        vms = {}
        for role, d in (("r1", d1), ("r2", d2), ("r3", d3)):
            m = vx_json("machine", "create", d, "--name", f"f94b-rd-{role}", "--cpus", "1", "--memory", "256M",
                        "--net", f"eth0={src_net}:{ips[role]}", "--egress", "eth0=none",
                        "--command", "/bin/sleep", "--", "infinity")["id"]
            c.machines.append(m); vms[role] = m
        for m in vms.values():
            vx("machine", "wait", m, "running")

        # Start unmodified Redis 7 directly on eth0 (ZERO VXLAN!)
        for role, ip in ips.items():
            rep = "" if role == "r1" else f"--replicaof {ips['r1']} 6379"
            cmd = (
                f"mkdir -p /var/lib/redis /var/log/redis; "
                f"setsid redis-server --bind {ip} 127.0.0.1 --protected-mode no --port 6379 "
                f"--dir /var/lib/redis --appendonly no --save '' "
                f"--repl-diskless-sync yes --repl-diskless-sync-delay 0 "
                f"--pidfile /tmp/redis.pid --loglevel notice {rep} "
                f"</dev/null >/var/log/redis/redis.log 2>&1 & sleep 0.3; cat /tmp/redis.pid"
            )
            vx_exec(vms[role], cmd)

        # Wait for 2 replicas online
        for _ in range(40):
            info = vx_exec(vms["r1"], f"redis-cli -h {ips['r1']} INFO replication").stdout
            if "connected_slaves:2" in info and info.count("state=online") >= 2:
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("Redis replicas never came online")

        vx_exec(vms["r1"], f"redis-cli -h {ips['r1']} SET base v0")
        time.sleep(0.3)
        assert vx_exec(vms["r2"], f"redis-cli -h {ips['r2']} GET base").stdout.strip() == "v0"

        ifaces = vx_exec(vms["r1"], "ls /sys/class/net").stdout.split()
        assert "vxlan0" not in ifaces
        src_pids = {r: int(vx_exec(vms[r], "cat /tmp/redis.pid").stdout.strip()) for r in ips}
        src_socks = vx_exec(vms["r1"], "ss -tnH state established '( sport = :6379 or dport = :6379 )' | awk '{print $3\"->\"$4}' | sort").stdout.strip().splitlines()
        assert len(src_socks) >= 2, f"expected >=2 replication TCP sockets on r1, got {src_socks}"

        # Arm atomic group capture triggered on the EXACT Redis replication RESP SET command
        # (`*3\r\n$3\r\n` = 2a330d0a24330d0a) leaving primary r1 (10.200.1.2:6379)!
        cap_out = {}
        def do_cap():
            try:
                p = vx("group", "capture", vms["r1"], vms["r2"], vms["r3"],
                       "--name", "f94b-rd-cut",
                       "--trigger-port", "6379",
                       "--trigger-hex", "2a330d0a24330d0a",
                       "--trigger-src", ips["r1"],
                       "--timeout-ms", "15000",
                       timeout=45)
                cap_out["data"] = json.loads(p.stdout)
            except Exception as e:
                cap_out["err"] = str(e)

        t = threading.Thread(target=do_cap)
        t.start()
        time.sleep(0.5)
        vx_exec(vms["r1"], f"redis-cli -h {ips['r1']} SET wire:critical captured-in-flight")
        t.join(timeout=45)
        assert "err" not in cap_out, f"Redis group capture failed: {cap_out.get('err')}"
        grp = cap_out["data"]["group"]
        pts = {p["of"]: p for p in cap_out["data"]["points"]}
        for pt in pts.values():
            c.points.append(pt["id"])
        for pt in pts.values():
            vx("point", "wait", pt["id"])

        cut = json.loads(vx("group", "inspect", grp).stdout)
        assert cut["strict_overlap"] is True and cut["overlap_us"] > 0
        tfs = [f for f in cut["frames"] if f["triggered"]]
        assert len(tfs) == 1
        tf = tfs[0]
        assert bytes.fromhex(tf["payload_hex"]).startswith(b"*3\r\n$3\r\n")
        assert b"wire:critical" in bytes.fromhex(tf["payload_hex"])

        def fork_redis(label, fvni, isolate_primary=False):
            fnet = vx_json("network", "create", "--name", f"f94b-rd-{label}", "--range", "10.200.1.0/24", "--isolated-vni", str(fvni))["id"]
            c.networks.append(fnet)
            if isolate_primary:
                # Pure eBPF tap-level asymmetric drop on primary->replicas BEFORE fork boots!
                vx("group", "fault", fnet, "--src", ips["r1"], "--dst", "*", "--action", "drop")
            fds, fms = {}, {}
            for role in ("r1", "r2", "r3"):
                pd = vx_json("point", "get", pts[vms[role]]["id"])["disks"][0]["disk"]
                fd = vx_json("disk", "copy", pd, "--name", f"f94b-rd-{label}-d-{role}")["id"]
                c.disks.append(fd); fds[role] = fd
            for fd in fds.values():
                vx("disk", "wait", fd)
            for role in ("r1", "r2", "r3"):
                fm = vx_json("machine", "create", fds[role], "--point", pts[vms[role]]["id"],
                             "--name", f"f94b-rd-{label}-{role}",
                             "--net", f"eth0={fnet}:{ips[role]}", "--egress", "eth0=none")["id"]
                c.machines.append(fm); fms[role] = fm
            for fm in fms.values():
                vx("machine", "wait", fm, "running")
            return fnet, fms

        # Fork A (deliver-then-powercut): inject the captured SET replication frame, verify same PIDs & sockets, power-cut r1, promote r2 -> SURVIVED!
        fnet_a, fms_a = fork_redis("deliver", vni + 1, isolate_primary=False)
        inj_a = json.loads(vx("group", "inject", grp, "--network", fnet_a, "--mode", "deliver").stdout)
        time.sleep(0.4)
        a_pids = {r: int(vx_exec(fms_a[r], "cat /tmp/redis.pid").stdout.strip()) for r in ips}
        a_socks = vx_exec(fms_a["r1"], "ss -tnH state established '( sport = :6379 or dport = :6379 )' | awk '{print $3\"->\"$4}' | sort").stdout.strip().splitlines()
        assert a_pids == src_pids, f"PIDs changed: {a_pids} != {src_pids}"
        assert a_socks == src_socks, f"TCP sockets changed: {a_socks} != {src_socks}"
        vx("machine", "stop", fms_a["r1"], "--force")
        vx("machine", "wait", fms_a["r1"], "stopped")
        vx_exec(fms_a["r2"], f"redis-cli -h {ips['r2']} REPLICAOF NO ONE")
        val_a = vx_exec(fms_a["r2"], f"redis-cli -h {ips['r2']} --raw GET wire:critical").stdout.strip()
        assert val_a == "captured-in-flight", f"Fork A expected 'captured-in-flight', got {val_a!r}"

        # Fork B (drop + eBPF fault + powercut): block r1->* in eBPF, drop frame, power-cut r1, promote r2 -> LOST!
        fnet_b, fms_b = fork_redis("drop", vni + 2, isolate_primary=True)
        inj_b = json.loads(vx("group", "inject", grp, "--network", fnet_b, "--mode", "drop").stdout)
        time.sleep(0.6)
        vx("machine", "stop", fms_b["r1"], "--force")
        vx("machine", "wait", fms_b["r1"], "stopped")
        fault_stats = json.loads(vx("group", "fault", fnet_b, "--src", ips["r1"], "--dst", "*", "--action", "pass").stdout)
        vx_exec(fms_b["r2"], f"redis-cli -h {ips['r2']} REPLICAOF NO ONE")
        val_b = vx_exec(fms_b["r2"], f"redis-cli -h {ips['r2']} --raw GET wire:critical").stdout.strip()
        assert val_b == "", f"Fork B expected '' (nil/lost), got {val_b!r}"

        print(f"[F94-B Redis] PASS in {time.time()-t0:.2f}s: overlap={cut['overlap_us']}us samePids=True sameSockets=True deliver='{val_a}' drop='{val_b}' ebpf_dropped={fault_stats['matched']}", flush=True)
        return {
            "elapsed_s": round(time.time() - t0, 2),
            "group": grp,
            "vni": vni,
            "zero_vxlan": True,
            "same_pids": a_pids == src_pids,
            "same_tcp_sockets": a_socks == src_socks,
            "tcp_sockets": src_socks,
            "strict_overlap": cut["strict_overlap"],
            "overlap_us": cut["overlap_us"],
            "triggered_frame": {
                "src_ip": tf["src_ip"],
                "dst_ip": tf["dst_ip"],
                "src_port": tf["src_port"],
                "dst_port": tf["dst_port"],
                "pkt_len": tf["pkt_len"],
                "payload_len": tf["payload_len"],
                "payload_sha256": tf["payload_sha256"],
                "payload_ascii_preview": bytes.fromhex(tf["payload_hex"]).decode("utf-8", errors="replace"),
            },
            "branch_deliver_powercut": {"injected": inj_a["injected"], "value_after_failover": val_a, "survived": True},
            "branch_drop_ebpf_powercut": {"dropped": inj_b["dropped"], "ebpf_packets_dropped": fault_stats["matched"], "value_after_failover": val_b, "lost": True},
        }
    finally:
        c.cleanup()

def run_etcd_zero_vxlan_and_telemetry():
    c = Cleaner()
    t0 = time.time()
    try:
        vni = 21010
        ips = {"e1": "10.200.2.2", "e2": "10.200.2.3", "e3": "10.200.2.4"}
        src_net = vx_json("network", "create", "--name", "f94b-et-src", "--range", "10.200.2.0/24", "--isolated-vni", str(vni))["id"]
        c.networks.append(src_net)
        d1 = vx_json("disk", "from-image", ETCD_IMG, "--name", "f94b-et-d1")["id"]
        c.disks.append(d1); vx("disk", "wait", d1)
        d2 = vx_json("disk", "copy", d1, "--name", "f94b-et-d2")["id"]
        d3 = vx_json("disk", "copy", d1, "--name", "f94b-et-d3")["id"]
        c.disks.extend([d2, d3]); vx("disk", "wait", d2); vx("disk", "wait", d3)

        vms = {}
        for role, d in (("e1", d1), ("e2", d2), ("e3", d3)):
            m = vx_json("machine", "create", d, "--name", f"f94b-et-{role}", "--cpus", "1", "--memory", "256M",
                        "--net", f"eth0={src_net}:{ips[role]}", "--egress", "eth0=none",
                        "--command", "/bin/sleep", "--", "infinity")["id"]
            c.machines.append(m); vms[role] = m
        for m in vms.values():
            vx("machine", "wait", m, "running")

        initial = ",".join(f"{r}=http://{ip}:2380" for r, ip in ips.items())
        for role, ip in ips.items():
            cmd = (
                f"mkdir -p /var/lib/etcd/{role}; "
                f"setsid etcd --name {role} --data-dir /var/lib/etcd/{role} "
                f"--listen-peer-urls http://{ip}:2380 --initial-advertise-peer-urls http://{ip}:2380 "
                f"--listen-client-urls http://{ip}:2379,http://127.0.0.1:2379 --advertise-client-urls http://{ip}:2379 "
                f"--initial-cluster-token rv-iso --initial-cluster {initial} --initial-cluster-state new "
                f"--heartbeat-interval 100 --election-timeout 1000 "
                f"</dev/null >/var/log/etcd.log 2>&1 & echo $! > /tmp/etcd.pid"
            )
            vx_exec(vms[role], cmd)

        # Wait for quorum & leader
        for _ in range(50):
            r = vx_exec(vms["e1"], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips['e1']}:2379 endpoint status -w json --command-timeout=2s", check=False)
            if r.returncode == 0 and '"leader":' in r.stdout:
                st = json.loads(r.stdout)[0]["Status"]
                if st.get("leader", 0) != 0:
                    break
            time.sleep(0.3)
        else:
            raise RuntimeError("etcd quorum never formed")

        vx_exec(vms["e1"], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips['e1']}:2379 put /fission/base v0")
        # Start live streaming etcdctl watch on e2 BEFORE capture!
        vx_exec(vms["e2"], f"setsid sh -c 'ETCDCTL_API=3 etcdctl --endpoints=http://{ips['e2']}:2379 watch --prefix /fission/ > /tmp/watch.log 2>&1' </dev/null >/dev/null 2>&1 & echo $! > /tmp/watch.pid")
        time.sleep(0.5)

        ifaces = vx_exec(vms["e1"], "ls /sys/class/net").stdout.split()
        assert "vxlan0" not in ifaces
        src_pids = {r: int(vx_exec(vms[r], "cat /tmp/etcd.pid").stdout.strip()) for r in ips}
        src_socks = {
            r: vx_exec(vms[r], "ss -tnH state established '( sport = :2380 or dport = :2380 )' | awk '{print $3\"->\"$4}' | sort").stdout.strip().splitlines()
            for r in ips
        }
        assert all(len(v) >= 2 for v in src_socks.values()), f"expected >=2 peer TCP sockets per etcd node: {src_socks}"

        # Identify source leader & term
        eps_all = ",".join(f"http://{ip}:2379" for ip in ips.values())
        st_all = json.loads(vx_exec(vms["e1"], f"ETCDCTL_API=3 etcdctl --endpoints={eps_all} endpoint status -w json").stdout)
        leader_role = None
        src_term = 0
        for item in st_all:
            if item["Status"]["header"]["member_id"] == item["Status"]["leader"]:
                ep = item["Endpoint"]
                for r, ip in ips.items():
                    if ip in ep:
                        leader_role = r
                src_term = item["Status"]["raftTerm"]
        assert leader_role is not None

        # Atomic group capture (rules 17 worker barrier + eBPF HOLD_ALL gate, zero iptables!)
        cap = json.loads(vx("group", "capture", vms["e1"], vms["e2"], vms["e3"], "--name", "f94b-et-cut").stdout)
        grp = cap["group"]
        pts = {p["of"]: p for p in cap["points"]}
        for pt in pts.values():
            c.points.append(pt["id"])
        for pt in pts.values():
            vx("point", "wait", pt["id"])
        cut = json.loads(vx("group", "inspect", grp).stdout)
        assert cut["strict_overlap"] is True and cut["overlap_us"] > 0

        # Measure F94-C fixed burst telemetry right around launching 6 forked VMs (2 x 3-node etcd clusters)!
        totals_before = vx_json("cluster", "totals")
        mem_before = totals_before.get("memoryUsed", 0)

        def fork_etcd(label, fvni):
            fnet = vx_json("network", "create", "--name", f"f94b-et-{label}", "--range", "10.200.2.0/24", "--isolated-vni", str(fvni))["id"]
            c.networks.append(fnet)
            fds, fms = {}, {}
            for role in ("e1", "e2", "e3"):
                pd = vx_json("point", "get", pts[vms[role]]["id"])["disks"][0]["disk"]
                fd = vx_json("disk", "copy", pd, "--name", f"f94b-et-{label}-d-{role}")["id"]
                c.disks.append(fd); fds[role] = fd
            for fd in fds.values():
                vx("disk", "wait", fd)
            for role in ("e1", "e2", "e3"):
                fm = vx_json("machine", "create", fds[role], "--point", pts[vms[role]]["id"],
                             "--name", f"f94b-et-{label}-{role}",
                             "--net", f"eth0={fnet}:{ips[role]}", "--egress", "eth0=none")["id"]
                c.machines.append(fm); fms[role] = fm
            for fm in fms.values():
                vx("machine", "wait", fm, "running")
            return fnet, fms

        fnet1, fms1 = fork_etcd("healthy", vni + 1)
        fnet2, fms2 = fork_etcd("ebpf-part", vni + 2)
        # Check memoryUsed within 700ms of 6 VMs reaching running (old Virtax stayed flat for 10s!)
        time.sleep(0.7)
        totals_burst = vx_json("cluster", "totals")
        mem_burst = totals_burst.get("memoryUsed", 0)

        # Verify zero-restart same PIDs + same peer TCP sockets + live watch divergence on Fork 1
        f1_pids = {r: int(vx_exec(fms1[r], "cat /tmp/etcd.pid").stdout.strip()) for r in ips}
        f1_socks = {
            r: vx_exec(fms1[r], "ss -tnH state established '( sport = :2380 or dport = :2380 )' | awk '{print $3\"->\"$4}' | sort").stdout.strip().splitlines()
            for r in ips
        }
        assert f1_pids == src_pids
        assert f1_socks == src_socks
        vx_exec(fms1["e1"], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips['e1']}:2379 put /fission/branch fork-1-healthy")
        time.sleep(0.4)
        w1 = vx_exec(fms1["e2"], "cat /tmp/watch.log").stdout.strip()
        assert "fork-1-healthy" in w1, f"pre-fork watch did not receive fork-1 write: {w1}"

        # In Fork 2: isolate leader_role in KERNEL eBPF (ZERO guest iptables!) -> verify new term leader election & stale-vs-linearizable read!
        lead_ip = ips[leader_role]
        other_roles = [r for r in ips if r != leader_role]
        vx("group", "fault", fnet2, "--src", lead_ip, "--dst", "*", "--action", "drop")
        vx("group", "fault", fnet2, "--src", "*", "--dst", lead_ip, "--action", "drop")
        # Wait for remaining 2 nodes to elect a new leader at term > src_term and commit a write
        new_term = src_term
        for _ in range(30):
            r = vx_exec(fms2[other_roles[0]], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips[other_roles[0]]}:2379 put /fission/branch fork-2-elected --command-timeout=2s", check=False)
            if r.returncode == 0:
                st2 = json.loads(vx_exec(fms2[other_roles[0]], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips[other_roles[0]]}:2379 endpoint status -w json").stdout)[0]["Status"]
                new_term = st2["raftTerm"]
                break
            time.sleep(0.3)
        assert new_term > src_term, f"expected new Raft term > {src_term}, got {new_term}"
        # Isolated old leader: serializable read returns stale /fission/base=v0, linearizable read REJECTS!
        stale_read = vx_exec(fms2[leader_role], f"ETCDCTL_API=3 etcdctl --endpoints=http://{lead_ip}:2379 get /fission/branch --consistency=s --print-value-only --command-timeout=2s").stdout.strip()
        lin_read = vx_exec(fms2[leader_role], f"ETCDCTL_API=3 etcdctl --endpoints=http://{lead_ip}:2379 get /fission/branch --consistency=l --command-timeout=2s", check=False)
        assert stale_read == "", f"isolated leader unexpectedly saw new write: {stale_read}"
        assert lin_read.returncode != 0, "isolated leader unexpectedly served linearizable read!"

        # Clear eBPF faults & collect kernel drop counts
        d_out = json.loads(vx("group", "fault", fnet2, "--src", lead_ip, "--dst", "*", "--action", "pass").stdout)
        d_in = json.loads(vx("group", "fault", fnet2, "--src", "*", "--dst", lead_ip, "--action", "pass").stdout)
        total_ebpf_dropped = d_out["matched"] + d_in["matched"]
        assert total_ebpf_dropped > 0, "expected kernel VIRTAX_LINK_FAULTS.matched > 0"

        # Verify source never saw fork-1 or fork-2 writes
        src_branch = vx_exec(vms["e1"], f"ETCDCTL_API=3 etcdctl --endpoints=http://{ips['e1']}:2379 get /fission/branch --print-value-only").stdout.strip()
        assert src_branch == ""

        # Stop the 6 forked VMs and measure F94-C memory drop within 700ms!
        for fm in list(fms1.values()) + list(fms2.values()):
            vx("machine", "stop", fm, "--force")
        for fm in list(fms1.values()) + list(fms2.values()):
            vx("machine", "wait", fm, "stopped")
        time.sleep(0.7)
        totals_after = vx_json("cluster", "totals")
        mem_after = totals_after.get("memoryUsed", 0)

        print(f"[F94-B etcd] PASS in {time.time()-t0:.2f}s: overlap={cut['overlap_us']}us samePids=True sameSockets=True term={src_term}->{new_term} ebpf_dropped={total_ebpf_dropped}", flush=True)
        print(f"[F94-C telemetry] before={mem_before} burst_700ms={mem_burst} (+{(mem_burst-mem_before)/1048576:.1f} MiB) after_stop_700ms={mem_after}", flush=True)
        return {
            "etcd": {
                "elapsed_s": round(time.time() - t0, 2),
                "group": grp,
                "vni": vni,
                "zero_vxlan": True,
                "same_pids": True,
                "same_tcp_sockets": True,
                "peer_tcp_sockets_preserved": src_socks,
                "strict_overlap": cut["strict_overlap"],
                "overlap_us": cut["overlap_us"],
                "captured_in_flight_frames": len(cut["frames"]),
                "pre_fork_watch_received_fork1": True,
                "ebpf_asymmetric_partition": {
                    "isolated_leader": leader_role,
                    "term_before": src_term,
                    "term_after_reelection": new_term,
                    "ebpf_packets_dropped_total": total_ebpf_dropped,
                    "ebpf_packets_dropped_out": d_out["matched"],
                    "ebpf_packets_dropped_in": d_in["matched"],
                    "stale_serializable_read_missed_new_write": True,
                    "linearizable_read_rejected": True,
                },
                "source_untouched": True,
            },
            "telemetry_burst_fix": {
                "sample_delay_ms": 700,
                "memory_used_before_bytes": mem_before,
                "memory_used_burst_6_forks_bytes": mem_burst,
                "memory_delta_burst_mib": round((mem_burst - mem_before) / (1024 * 1024), 2),
                "memory_used_after_stop_bytes": mem_after,
                "memory_reclaimed_mib": round((mem_burst - mem_after) / (1024 * 1024), 2),
                "detected_burst_under_1s": mem_burst > mem_before,
            },
        }
    finally:
        c.cleanup()

if __name__ == "__main__":
    rd = run_redis_wire_counterfactual()
    et_tel = run_etcd_zero_vxlan_and_telemetry()
    ver = vx("cluster", "version").stdout.strip()
    bundle = {
        "id": "F94-BC",
        "kind": "live-virtax-v0.1.30-fork-redis-etcd-ebpf-telemetry",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cluster_version": ver,
        "redis_wire_counterfactual": rd,
        "etcd_zero_vxlan_ebpf": et_tel["etcd"],
        "telemetry_burst_fix": et_tel["telemetry_burst_fix"],
    }
    Path("/tmp/F94-BC-live-ebpf-redis-etcd.json").write_text(json.dumps(bundle, indent=2))
    print("WROTE /tmp/F94-BC-live-ebpf-redis-etcd.json")
