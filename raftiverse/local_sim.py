#!/usr/bin/env python3
"""End-to-end Raftiverse test runner using real Go raft-node binaries + real TCP switch.py.

Exercises ALL 4 Raft modes (safe, stale-read, no-dedup, figure8) over real loopback TCP
with CRC32 framing, held in-flight AppendEntries frames, asymmetric partitions, duplicate
client retries, real SIGKILL crashes + WAL restarts, and standalone formal verification
via verify.py. Zero cloud spend, suitable for GitHub Actions CI.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

from verify import verify_universe

HERE = os.path.dirname(os.path.abspath(__file__))
RAFT_BIN = os.environ.get("RAFT_NODE_BIN", os.path.join(HERE, "raft-node"))
SWITCH_PY = os.path.join(HERE, "switch.py")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_req(url, method="GET", body=None, timeout=5.0):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"ok": False, "error": raw}


def wait_health(url, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            code, data = http_req(url + "/health", timeout=1.0)
            if code == 200 and data.get("ok"):
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError(f"service {url} did not become healthy")


def wait_switch_frames(sw_url, target_held=None, target_min_seq=None, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        _, st = http_req(sw_url + "/status")
        sw = st["switch"]
        if target_held is not None and len(sw["heldFrames"]) >= target_held:
            return sw
        if target_min_seq is not None and sw["frameSeq"] >= target_min_seq:
            return sw
        time.sleep(0.03)
    return http_req(sw_url + "/status")[1]["switch"]


def settle(duration=0.18):
    time.sleep(duration)


class LocalCluster:
    def __init__(self, mode):
        self.mode = mode
        self.tmp = tempfile.mkdtemp(prefix=f"raftiverse-{mode}-")
        self.sw_tcp = free_port()
        self.sw_http = free_port()
        self.sw_url = f"http://127.0.0.1:{self.sw_http}"
        self.sw_proc = subprocess.Popen(
            [sys.executable, "-u", SWITCH_PY,
             "--tcp", f"127.0.0.1:{self.sw_tcp}",
             "--http", f"127.0.0.1:{self.sw_http}"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        wait_health(self.sw_url)
        self.node_ports = {}
        self.node_procs = {}
        self.node_dirs = {}
        self.ids = ["node-1", "node-2", "node-3"]
        for nid in self.ids:
            self.node_dirs[nid] = os.path.join(self.tmp, nid)
            self.start_node(nid)
        # Wait for all 3 links to register on the switch
        end = time.monotonic() + 5.0
        while time.monotonic() < end:
            _, st = http_req(self.sw_url + "/status")
            if len(st["switch"]["links"]) == 3:
                break
            time.sleep(0.05)

    def start_node(self, nid):
        port = free_port()
        self.node_ports[nid] = port
        peers = ",".join(p for p in self.ids if p != nid)
        proc = subprocess.Popen(
            [RAFT_BIN,
             "--id", nid,
             "--peers", peers,
             "--mode", self.mode,
             "--data", self.node_dirs[nid],
             "--http", f"127.0.0.1:{port}",
             "--switch", f"127.0.0.1:{self.sw_tcp}"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.node_procs[nid] = proc
        wait_health(f"http://127.0.0.1:{port}")

    def kill_node(self, nid):
        proc = self.node_procs.pop(nid, None)
        if proc:
            proc.kill()
            proc.wait(timeout=5)

    def node_url(self, nid):
        return f"http://127.0.0.1:{self.node_ports[nid]}"

    def status(self, nid):
        if nid not in self.node_procs:
            return None
        code, data = http_req(self.node_url(nid) + "/status")
        return data.get("raft") if code == 200 else None

    def all_status(self):
        return {nid: self.status(nid) for nid in self.ids}

    def elect(self, nid, max_tries=4):
        for _ in range(max_tries):
            http_req(self.node_url(nid) + "/campaign", "POST", {})
            settle(0.15)
            st = self.status(nid)
            if st and st.get("role") == "leader":
                return st
        raise RuntimeError(f"{nid} failed to win election in mode={self.mode}")

    def close(self):
        for nid in list(self.node_procs):
            self.kill_node(nid)
        if self.sw_proc:
            self.sw_proc.kill()
            self.sw_proc.wait(timeout=5)
        shutil.rmtree(self.tmp, ignore_errors=True)


def run_stale_read_scenario(mode):
    c = LocalCluster(mode)
    history = []
    snaps = []
    seq = 0
    try:
        c.elect("node-1")
        seq += 1; inv = seq
        code, w1 = http_req(c.node_url("node-1") + "/submit", "POST",
                            {"command": {"kind": "set", "key": "x", "value": 1, "clientId": "c1", "seq": 1, "opId": "w1"}, "timeoutMs": 3000})
        seq += 1
        history.append({"opId": "w1", "kind": "set", "key": "x", "value": 1, "ok": w1.get("ok", False), "result": w1.get("result"), "invokeSeq": inv, "returnSeq": seq})
        snaps.append({"step": "after-w1", "nodes": c.all_status()})

        # Partition node-1 symmetrically from {node-2, node-3}
        http_req(c.sw_url + "/partition", "POST", {"from": "node-1", "to": "node-2", "symmetric": True})
        http_req(c.sw_url + "/partition", "POST", {"from": "node-1", "to": "node-3", "symmetric": True})
        c.elect("node-2")

        seq += 1; inv = seq
        code, w2 = http_req(c.node_url("node-2") + "/submit", "POST",
                            {"command": {"kind": "set", "key": "x", "value": 2, "clientId": "c1", "seq": 2, "opId": "w2"}, "timeoutMs": 3000})
        seq += 1
        history.append({"opId": "w2", "kind": "set", "key": "x", "value": 2, "ok": w2.get("ok", False), "result": w2.get("result"), "invokeSeq": inv, "returnSeq": seq})
        snaps.append({"step": "after-w2-partitioned", "nodes": c.all_status()})

        # Read from partitioned old leader node-1
        seq += 1; inv = seq
        code, r1 = http_req(c.node_url("node-1") + "/read", "POST", {"key": "x", "timeoutMs": 400})
        seq += 1
        history.append({"opId": "r1", "kind": "read", "key": "x", "ok": r1.get("ok", False), "result": r1.get("result"), "invokeSeq": inv, "returnSeq": seq})

        # Heal and converge
        http_req(c.sw_url + "/heal", "POST", {})
        http_req(c.node_url("node-2") + "/heartbeat", "POST", {})
        settle(0.2)
        final = c.all_status()
        snaps.append({"step": "after-heal", "nodes": final})
        acked = []
        for st in (final.values()):
            if st:
                acked.extend(st.get("ackedOps") or [])
        return {
            "name": f"stale-read:{mode}",
            "mode": mode,
            "scenario": "asymmetric-partition-stale-read",
            "snapshots": snaps,
            "finalNodes": final,
            "ackedOps": acked,
            "history": history,
            "trace": http_req(c.sw_url + "/trace")[1]["trace"],
        }
    finally:
        c.close()


def run_duplicate_retry_scenario(mode):
    c = LocalCluster(mode)
    snaps = []
    history = []
    seq = 0
    try:
        c.elect("node-1")
        # Hold the FIRST AppendEntriesReply from node-2 so leader stalls & client retries!
        http_req(c.sw_url + "/hold", "POST", {"match": {"type": "AppendEntriesReply", "from": "node-2", "to": "node-1"}, "count": 1})
        seq += 1; inv1 = seq
        http_req(c.node_url("node-1") + "/submit", "POST",
                 {"command": {"kind": "incr", "key": "bal", "value": 10, "clientId": "c1", "seq": 7, "opId": "i1"}, "async": True})
        wait_switch_frames(c.sw_url, target_held=1, timeout=3.0)
        snaps.append({"step": "held-reply-in-flight", "nodes": c.all_status()})
        # Release the held frame (so first write commits), then client retries same (clientId, seq)!
        http_req(c.sw_url + "/release", "POST", {"all": True})
        settle(0.2)
        seq += 1
        history.append({"opId": "i1", "kind": "incr", "key": "bal", "value": 10, "ok": False, "invokeSeq": inv1, "returnSeq": seq})
        seq += 1; inv2 = seq
        code, r2 = http_req(c.node_url("node-1") + "/submit", "POST",
                            {"command": {"kind": "incr", "key": "bal", "value": 10, "clientId": "c1", "seq": 7, "opId": "i1-retry"}, "timeoutMs": 3000})
        seq += 1
        history.append({"opId": "i1-retry", "kind": "incr", "key": "bal", "value": 10, "ok": r2.get("ok", False), "result": r2.get("result"), "invokeSeq": inv2, "returnSeq": seq})
        settle(0.2)
        final = c.all_status()
        snaps.append({"step": "after-retry", "nodes": final})
        return {
            "name": f"retry-dedup:{mode}",
            "mode": mode,
            "scenario": "held-ack-client-retry",
            "snapshots": snaps,
            "finalNodes": final,
            "history": history,
            "trace": http_req(c.sw_url + "/trace")[1]["trace"],
        }
    finally:
        c.close()


def run_figure8_scenario(mode):
    c = LocalCluster(mode)
    snaps = []
    acked = []
    try:
        # Term 1: node-1 commits x=1 on all 3 nodes
        c.elect("node-1")
        http_req(c.node_url("node-1") + "/submit", "POST",
                 {"command": {"kind": "set", "key": "x", "value": 1, "clientId": "c1", "seq": 1, "opId": "w1"}, "timeoutMs": 3000})
        settle(0.15)
        snaps.append({"step": "t1-committed-x1", "nodes": c.all_status()})

        # Term 2: kill node-3, elect node-1 (term 2), append x=2 locally only, kill node-1
        c.kill_node("node-3")
        c.elect("node-1")
        http_req(c.sw_url + "/drop", "POST", {"match": {"type": "AppendEntries"}, "count": -1})
        http_req(c.node_url("node-1") + "/submit", "POST",
                 {"command": {"kind": "set", "key": "x", "value": 2, "clientId": "c1", "seq": 2, "opId": "w2"}, "async": True})
        settle(0.12)
        snaps.append({"step": "t2-n1-local-x2", "nodes": c.all_status()})
        c.kill_node("node-1")
        http_req(c.sw_url + "/heal", "POST", {})

        # Term 3: restart node-3 (WAL intact), win election (term 3), append x=3 locally only, kill node-3
        c.start_node("node-3")
        settle(0.15)
        c.elect("node-3")
        http_req(c.sw_url + "/drop", "POST", {"match": {"type": "AppendEntries"}, "count": -1})
        http_req(c.node_url("node-3") + "/submit", "POST",
                 {"command": {"kind": "set", "key": "x", "value": 3, "clientId": "c1", "seq": 3, "opId": "w3"}, "async": True})
        settle(0.12)
        snaps.append({"step": "t3-n3-local-x3", "nodes": c.all_status()})
        c.kill_node("node-3")
        http_req(c.sw_url + "/heal", "POST", {})

        # Term 4: restart node-1 (WAL has [t1, t2]), win election on {n1, n2}, replicate t2 to n2!
        c.start_node("node-1")
        settle(0.15)
        c.elect("node-1")
        settle(0.2)
        n1_st = c.status("node-1")
        snaps.append({"step": "t4-n1-replicated-t2", "nodes": c.all_status()})
        if n1_st:
            acked.extend(n1_st.get("ackedOps") or [])

        # Crash node-1 and restart node-3 (WAL has [t1, t3] > [t1, t2]!), win term 5, commit noop!
        c.kill_node("node-1")
        c.start_node("node-3")
        settle(0.15)
        c.elect("node-3")
        http_req(c.node_url("node-3") + "/noop", "POST", {})
        settle(0.2)
        final = c.all_status()
        snaps.append({"step": "t5-n3-overwrote", "nodes": final})
        return {
            "name": f"figure8:{mode}",
            "mode": mode,
            "scenario": "raft-figure-8-crash-recovery",
            "snapshots": snaps,
            "finalNodes": final,
            "ackedOps": acked,
            "trace": http_req(c.sw_url + "/trace")[1]["trace"],
        }
    finally:
        c.close()


def main():
    universes = [
        run_stale_read_scenario("safe"),
        run_stale_read_scenario("stale-read"),
        run_duplicate_retry_scenario("safe"),
        run_duplicate_retry_scenario("no-dedup"),
        run_figure8_scenario("safe"),
        run_figure8_scenario("figure8"),
    ]
    report = {"evidenceSource": "local-tcp-real-go-raft", "universes": universes}
    out_path = os.path.join(HERE, "evidence-local.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    ok = True
    for u in universes:
        res = verify_universe(u)
        expected_ok = (u["mode"] == "safe")
        status = "PASS" if res["ok"] == expected_ok else "UNEXPECTED"
        if res["ok"] != expected_ok:
            ok = False
        invs = [v["invariant"] for v in res["violations"]]
        print(f"{status:10s} {u['name']:24s} ok={str(res['ok']):5s} expected={str(expected_ok):5s} violations={invs}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
