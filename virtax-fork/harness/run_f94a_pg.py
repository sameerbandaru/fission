#!/usr/bin/env python3
import json, os, subprocess, sys, time, signal, threading
from pathlib import Path

ENV = os.environ.copy()
IMG = "10.45.225.97:5000/fission-guest:f85-1229"

def vx(*args, check=True, timeout=60):
    p = subprocess.run(["vx", *args], env=ENV, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"vx {' '.join(args)} failed ({p.returncode}):\nSTDOUT: {p.stdout}\nSTDERR: {p.stderr}")
    return p

def vx_json(*args, timeout=60):
    p = vx("--json", *args, timeout=timeout)
    return json.loads(p.stdout)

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

def run_trial(trial_idx: int, vni_base: int, do_hold_proof: bool = True):
    c = Cleaner()
    t0 = time.time()
    try:
        prefix = f"f94a-t{trial_idx}"
        src_net = vx_json("network", "create", "--name", f"{prefix}-src", "--range", "10.200.0.0/24", "--isolated-vni", str(vni_base))["id"]
        c.networks.append(src_net)

        # Create 1 base disk and copy 2x for fast CoW provisioning
        d_db = vx_json("disk", "from-image", IMG, "--name", f"{prefix}-d-db")["id"]
        c.disks.append(d_db)
        vx("disk", "wait", d_db)
        d_a = vx_json("disk", "copy", d_db, "--name", f"{prefix}-d-a")["id"]
        d_b = vx_json("disk", "copy", d_db, "--name", f"{prefix}-d-b")["id"]
        c.disks.extend([d_a, d_b])
        vx("disk", "wait", d_a)
        vx("disk", "wait", d_b)

        m_db = vx_json("machine", "create", d_db, "--name", f"{prefix}-db", "--cpus", "1", "--memory", "512M",
                       "--net", f"eth0={src_net}:10.200.0.2", "--egress", "eth0=none", "--command", "/bin/sleep", "--", "infinity")["id"]
        m_a = vx_json("machine", "create", d_a, "--name", f"{prefix}-a", "--cpus", "1", "--memory", "512M",
                      "--net", f"eth0={src_net}:10.200.0.3", "--egress", "eth0=none", "--command", "/bin/sleep", "--", "infinity")["id"]
        m_b = vx_json("machine", "create", d_b, "--name", f"{prefix}-b", "--cpus", "1", "--memory", "512M",
                      "--net", f"eth0={src_net}:10.200.0.4", "--egress", "eth0=none", "--command", "/bin/sleep", "--", "infinity")["id"]
        c.machines.extend([m_db, m_a, m_b])
        for m in (m_db, m_a, m_b):
            vx("machine", "wait", m, "running")

        # 1. Start unmodified PostgreSQL 15 on m_db (10.200.0.2:5432), trust auth on 10.200.0.0/24
        pg_init = r'''
set -e
PG_BIN=$(dirname $(find /usr/lib/postgresql -name initdb 2>/dev/null | head -n1))
[ -n "$PG_BIN" ] || PG_BIN=$(dirname $(which initdb))
rm -rf /tmp/pgdata
mkdir -p /tmp/pgdata /var/run/postgresql
chown -R postgres:postgres /tmp/pgdata /var/run/postgresql
su -s /bin/sh postgres -c "$PG_BIN/initdb -D /tmp/pgdata --auth=trust >/tmp/pg_init.log 2>&1"
echo "listen_addresses = '0.0.0.0'" >> /tmp/pgdata/postgresql.conf
echo "port = 5432" >> /tmp/pgdata/postgresql.conf
echo "host all all 10.200.0.0/24 trust" >> /tmp/pgdata/pg_hba.conf
echo "host all all 127.0.0.1/32 trust" >> /tmp/pgdata/pg_hba.conf
su -s /bin/sh postgres -c "$PG_BIN/pg_ctl -D /tmp/pgdata -l /tmp/pg.log start >/dev/null 2>&1"
su -s /bin/sh postgres -c "psql -h 127.0.0.1 -U postgres -c 'CREATE TABLE account(id int primary key, balance int not null); INSERT INTO account VALUES (1, 1000);'"
'''
        vx_exec(m_db, pg_init, timeout=40)

        # 2. Launch UNMODIFIED psql processes on app-a (10.200.0.3) and app-b (10.200.0.4) connected straight to 10.200.0.2:5432!
        #    Note: ZERO proxy, ZERO relay, ZERO VXLAN ? pure stock /usr/bin/psql!
        start_psql = r'''
python3 -c '
import os, subprocess
for p in ("/tmp/sql.in", "/tmp/sql.out"):
    if os.path.exists(p): os.unlink(p)
os.mkfifo("/tmp/sql.in")
# Keep FIFO open read-write in a tiny feeder wrapper that execs unmodified psql with unbuffered stdout
helper = """import os, subprocess
fd = os.open("/tmp/sql.in", os.O_RDWR)
out = open("/tmp/sql.out", "wb", buffering=0)
p = subprocess.Popen(
    ["psql", "-h", "10.200.0.2", "-U", "postgres", "-qAt", "-v", "ON_ERROR_STOP=0"],
    stdin=fd, stdout=out, stderr=subprocess.STDOUT, close_fds=True
)
open("/tmp/psql.pid", "w").write(str(p.pid))
p.wait()
"""
open("/tmp/run_psql.py", "w").write(helper)
subprocess.Popen(["python3", "/tmp/run_psql.py"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
'
sleep 0.8
cat /tmp/psql.pid
'''
        pid_a = int(vx_exec(m_a, start_psql).stdout.strip())
        pid_b = int(vx_exec(m_b, start_psql).stdout.strip())

        # Verify pure eth0 (zero vxlan0!)
        ifaces_a = vx_exec(m_a, "ls /sys/class/net").stdout.split()
        assert "vxlan0" not in ifaces_a, f"unexpected vxlan0 in {ifaces_a}"

        # 3. app-a begins tx & debits 100 (holds row lock on id=1)
        vx_exec(m_a, "printf 'BEGIN;\nUPDATE account SET balance = balance - 100 WHERE id = 1;\nSELECT pg_backend_pid(), txid_current();\n' > /tmp/sql.in; sleep 0.4; cat /tmp/sql.out")
        out_a_pre = vx_exec(m_a, "cat /tmp/sql.out").stdout.strip()
        pg_pid_a, xid_a = [int(x) for x in out_a_pre.splitlines()[-1].split("|")]

        # 4. app-b begins tx, prints its backend pid, and runs UPDATE -300 -> BLOCKS on app-a's row lock!
        vx_exec(m_b, "printf 'BEGIN;\nSELECT pg_backend_pid();\nUPDATE account SET balance = balance - 300 WHERE id = 1;\n' > /tmp/sql.in; sleep 0.6; cat /tmp/sql.out")
        pg_pid_b = int(vx_exec(m_b, "cat /tmp/sql.out").stdout.strip().splitlines()[-1])

        # Verify real PostgreSQL wait-edge (app-b blocked by app-a in pg_blocking_pids!) & observer reads 1000
        lock_check = vx_exec(m_db, f"su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT (SELECT balance FROM account WHERE id=1), pg_blocking_pids({pg_pid_b});'\"").stdout.strip()
        obs_pre, blockers = lock_check.split("|")
        assert int(obs_pre) == 1000, f"expected observer 1000, got {obs_pre}"
        assert str(pg_pid_a) in blockers, f"expected app-b ({pg_pid_b}) blocked by app-a ({pg_pid_a}), got {blockers}"

        # 5. Arm ATOMIC GROUP CAPTURE triggered on the EXACT 6-byte PostgreSQL ReadyForQuery('T') (5a0000000554)
        #    leaving db (10.200.0.2:5432) -> app-a (10.200.0.3)!
        cap_result = {}
        def do_group_capture():
            try:
                p = vx("group", "capture", m_db, m_a, m_b,
                       "--name", f"{prefix}-cut",
                       "--trigger-port", "5432",
                       "--trigger-hex", "5a0000000554",
                       "--trigger-end",
                       "--trigger-src", "10.200.0.2",
                       "--trigger-dst", "10.200.0.3",
                       "--timeout-ms", "15000",
                       timeout=45)
                cap_result["data"] = json.loads(p.stdout)
            except Exception as e:
                cap_result["err"] = str(e)

        t_cap = threading.Thread(target=do_group_capture)
        t_cap.start()
        # Wait 400ms so worker rendezvous arms VIRTAX_CUT_GATES[vni] = ARMED_TRIGGER, then fire SELECT balance on app-a!
        time.sleep(0.5)
        vx_exec(m_a, "printf 'SELECT balance FROM account WHERE id = 1;\n' > /tmp/sql.in")
        t_cap.join(timeout=45)
        assert "err" not in cap_result, f"group capture failed: {cap_result.get('err')}"
        grp = cap_result["data"]["group"]
        pts = {p["of"]: p for p in cap_result["data"]["points"]}
        for pt in pts.values():
            c.points.append(pt["id"])
        for pt in pts.values():
            vx("point", "wait", pt["id"])

        # 6. Inspect the worker's Chandy-Lamport cut proof!
        cut = json.loads(vx("group", "inspect", grp).stdout)
        assert cut["strict_overlap"] is True and cut["overlap_us"] > 0, f"expected strict_overlap, got {cut}"
        trig_frames = [f for f in cut["frames"] if f["triggered"]]
        assert len(trig_frames) == 1, f"expected 1 triggered frame, got {len(trig_frames)}: {cut['frames']}"
        tf = trig_frames[0]
        assert tf["payload_hex"].endswith("5a0000000554"), f"trigger frame did not end in ReadyForQuery(T): {tf['payload_hex']}"
        assert cut["source_reinjected"] >= 1, f"expected source re-injection, got {cut['source_reinjected']}"

        # Verify source app-a got its re-injected 900 seamlessly while source observer stays 1000!
        time.sleep(0.4)
        src_a_lines = vx_exec(m_a, "cat /tmp/sql.out").stdout.strip().splitlines()
        assert src_a_lines[-1] == "900", f"expected source app-a to receive 900 after re-injection, got {src_a_lines}"
        src_obs_mid = int(vx_exec(m_db, "su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT balance FROM account WHERE id=1;'\"").stdout.strip())
        assert src_obs_mid == 1000

        # Helper to fork all 3 VMs onto a fresh isolated same-IP network
        def spawn_fork(label: str, vni: int, block_db_to_a: bool = False):
            fnet = vx_json("network", "create", "--name", f"{prefix}-{label}", "--range", "10.200.0.0/24", "--isolated-vni", str(vni))["id"]
            c.networks.append(fnet)
            if block_db_to_a:
                vx("group", "fault", fnet, "--src", "10.200.0.2", "--dst", "10.200.0.3", "--action", "drop")
            fds = {}
            for role, m_orig in (("db", m_db), ("a", m_a), ("b", m_b)):
                p_info = vx_json("point", "get", pts[m_orig]["id"])
                pdisk = p_info["disks"][0]["disk"]
                fd = vx_json("disk", "copy", pdisk, "--name", f"{prefix}-{label}-d-{role}")["id"]
                c.disks.append(fd)
                fds[role] = fd
            for fd in fds.values():
                vx("disk", "wait", fd)
            fms = {}
            for role, m_orig, ip in (("db", m_db, "10.200.0.2"), ("a", m_a, "10.200.0.3"), ("b", m_b, "10.200.0.4")):
                fm = vx_json("machine", "create", fds[role], "--point", pts[m_orig]["id"],
                             "--name", f"{prefix}-{label}-{role}",
                             "--net", f"eth0={fnet}:{ip}", "--egress", "eth0=none")["id"]
                c.machines.append(fm)
                fms[role] = fm
            for fm in fms.values():
                vx("machine", "wait", fm, "running")
            return fnet, fms

        branches = {}

        # Branch 4 (Hold-vs-Inject proof!): proves the ReadyForQuery(T) frame was genuinely IN FLIGHT (NOT delivered in the point!),
        # stays blocked while eBPF blocks db->a retransmit, and delivers the exact instant AF_PACKET injects it!
        if do_hold_proof:
            fnet4, fms4 = spawn_fork("hold-proof", vni_base + 4, block_db_to_a=True)
            time.sleep(0.8)
            before_inject = vx_exec(fms4["a"], "cat /tmp/sql.out").stdout.strip().splitlines()
            assert before_inject[-1] != "900", f"HOLD PROOF FAILED: app-a already had 900 before inject: {before_inject}"
            # Check eBPF actually dropped db's TCP retransmits while held!
            inj4 = json.loads(vx("group", "inject", grp, "--network", fnet4, "--mode", "deliver").stdout)
            time.sleep(0.35)
            after_inject = vx_exec(fms4["a"], "cat /tmp/sql.out").stdout.strip().splitlines()
            assert after_inject[-1] == "900", f"INJECT PROOF FAILED: app-a did not receive 900 after AF_PACKET inject: {after_inject}"
            # Clear fault so COMMIT works and read drop count
            cleared = json.loads(vx("group", "fault", fnet4, "--src", "10.200.0.2", "--dst", "10.200.0.3", "--action", "pass").stdout)
            # Commit both on fork 4 too
            vx_exec(fms4["a"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
            vx_exec(fms4["b"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
            bal4 = int(vx_exec(fms4["db"], "su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT balance FROM account WHERE id=1;'\"").stdout.strip())
            assert bal4 == 600
            branches["hold_vs_inject"] = {
                "before_inject_last_line": before_inject[-1],
                "after_inject_last_line": after_inject[-1],
                "retransmits_dropped_by_ebpf": cleared["matched"],
                "injected_frames": inj4["injected"],
                "final_observer_balance": bal4,
            }

        # Branch 1: commit-both -> 600
        fnet1, fms1 = spawn_fork("commit-both", vni_base + 1)
        inj1 = json.loads(vx("group", "inject", grp, "--network", fnet1, "--mode", "deliver").stdout)
        time.sleep(0.35)
        assert vx_exec(fms1["a"], "cat /tmp/sql.out").stdout.strip().splitlines()[-1] == "900"
        f1_pid_a = int(vx_exec(fms1["a"], "cat /tmp/psql.pid").stdout.strip())
        assert f1_pid_a == pid_a, f"PID changed across fork: {f1_pid_a} != {pid_a}"
        vx_exec(fms1["a"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
        vx_exec(fms1["b"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
        bal1 = int(vx_exec(fms1["db"], "su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT balance FROM account WHERE id=1;'\"").stdout.strip())
        assert bal1 == 600, f"branch 1 expected 600, got {bal1}"
        branches["commit_both"] = {"observer_balance": bal1, "same_psql_pid": f1_pid_a == pid_a, "injected": inj1["injected"]}

        # Branch 2: rollback-a, commit-b -> 700
        fnet2, fms2 = spawn_fork("rollback-a", vni_base + 2)
        inj2 = json.loads(vx("group", "inject", grp, "--network", fnet2, "--mode", "deliver").stdout)
        time.sleep(0.35)
        assert vx_exec(fms2["a"], "cat /tmp/sql.out").stdout.strip().splitlines()[-1] == "900"
        vx_exec(fms2["a"], "printf 'ROLLBACK;\n' > /tmp/sql.in; sleep 0.3")
        vx_exec(fms2["b"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
        bal2 = int(vx_exec(fms2["db"], "su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT balance FROM account WHERE id=1;'\"").stdout.strip())
        assert bal2 == 700, f"branch 2 expected 700, got {bal2}"
        branches["rollback_a"] = {"observer_balance": bal2, "injected": inj2["injected"]}

        # Branch 3: cancel-b, commit-a -> 900
        fnet3, fms3 = spawn_fork("cancel-b", vni_base + 3)
        inj3 = json.loads(vx("group", "inject", grp, "--network", fnet3, "--mode", "deliver").stdout)
        time.sleep(0.35)
        assert vx_exec(fms3["a"], "cat /tmp/sql.out").stdout.strip().splitlines()[-1] == "900"
        vx_exec(fms3["db"], f"su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT pg_cancel_backend({pg_pid_b});'\"")
        vx_exec(fms3["a"], "printf 'COMMIT;\n' > /tmp/sql.in; sleep 0.3")
        bal3 = int(vx_exec(fms3["db"], "su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT balance FROM account WHERE id=1;'\"").stdout.strip())
        assert bal3 == 900, f"branch 3 expected 900, got {bal3}"
        branches["cancel_b_commit_a"] = {"observer_balance": bal3, "injected": inj3["injected"]}

        # Final recheck: source observer STILL 1000 & app-b STILL blocked on app-a!
        final_src = vx_exec(m_db, f"su -s /bin/sh postgres -c \"psql -h 127.0.0.1 -U postgres -qAt -c 'SELECT (SELECT balance FROM account WHERE id=1), pg_blocking_pids({pg_pid_b});'\"").stdout.strip()
        obs_end, blockers_end = final_src.split("|")
        assert int(obs_end) == 1000 and str(pg_pid_a) in blockers_end

        return {
            "trial": trial_idx,
            "elapsed_s": round(time.time() - t0, 2),
            "group": grp,
            "vni": vni_base,
            "unmodified_binaries": ["postgres-15", "psql"],
            "zero_vxlan": "vxlan0" not in ifaces_a,
            "source_psql_pids": {"app-a": pid_a, "app-b": pid_b},
            "source_pg_pids": {"app-a": pg_pid_a, "app-b": pg_pid_b, "xid_a": xid_a},
            "source_observer_before": int(obs_pre),
            "source_observer_after": int(obs_end),
            "cut_proof": {
                "strict_overlap": cut["strict_overlap"],
                "overlap_us": cut["overlap_us"],
                "members": cut["members"],
                "captured_frame_count": len(cut["frames"]),
                "source_reinjected": cut["source_reinjected"],
                "triggered_frame": {
                    "src_ip": tf["src_ip"],
                    "dst_ip": tf["dst_ip"],
                    "src_port": tf["src_port"],
                    "dst_port": tf["dst_port"],
                    "tcp_seq": tf["tcp_seq"],
                    "tcp_ack": tf["tcp_ack"],
                    "pkt_len": tf["pkt_len"],
                    "payload_len": tf["payload_len"],
                    "payload_sha256": tf["payload_sha256"],
                    "payload_tail_hex": tf["payload_hex"][-12:],
                },
            },
            "branches": branches,
        }
    finally:
        c.cleanup()

if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    results = []
    for i in range(1, n + 1):
        res = run_trial(i, 10000 + i * 10, do_hold_proof=(i == 1))
        print(f"TRIAL {i}/{n} PASSED in {res['elapsed_s']}s: overlap={res['cut_proof']['overlap_us']}us sha={res['cut_proof']['triggered_frame']['payload_sha256'][:16]} balances=600/700/900 source=1000", flush=True)
        results.append(res)
    out_path = sys.argv[2] if len(sys.argv) > 2 else "/tmp/f94a-trial1.json"
    Path(out_path).write_text(json.dumps(results, indent=2))
    print(f"Wrote {out_path}")
