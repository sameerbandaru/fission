#!/usr/bin/env python3
"""Delta-debugging counterexample minimizer for Raftiverse fault schedules.

Given a failing schedule (stale-read, no-dedup, or figure8) running against real
Go raft-node binaries + CRC32 switch.py, systematically tries dropping one action
at a time to find a minimal irreducible schedule that still violates the invariant.
"""
import json
import os
import sys

from local_sim import LocalCluster, http_req, settle, wait_switch_frames
from verify import verify_universe

HERE = os.path.dirname(os.path.abspath(__file__))


def run_schedule(mode, actions):
    c = LocalCluster(mode)
    snaps = []
    history = []
    acked = []
    seq = 0
    try:
        for step_i, act in enumerate(actions):
            kind = act["action"]
            if kind == "elect":
                c.elect(act["node"])
            elif kind == "submit":
                seq += 1; inv = seq
                if act.get("async"):
                    http_req(c.node_url(act["node"]) + "/submit", "POST", {"command": act["command"], "async": True})
                    settle(0.12)
                    seq += 1
                    if act.get("recordFailed"):
                        cmd = act["command"]
                        history.append({"opId": cmd["opId"], "kind": cmd["kind"], "key": cmd["key"], "value": cmd["value"], "ok": False, "invokeSeq": inv, "returnSeq": seq})
                else:
                    code, r = http_req(c.node_url(act["node"]) + "/submit", "POST", {"command": act["command"], "timeoutMs": 2000})
                    seq += 1
                    cmd = act["command"]
                    history.append({"opId": cmd["opId"], "kind": cmd["kind"], "key": cmd["key"], "value": cmd["value"], "ok": r.get("ok", False), "result": r.get("result"), "invokeSeq": inv, "returnSeq": seq})
            elif kind == "read":
                seq += 1; inv = seq
                code, r = http_req(c.node_url(act["node"]) + "/read", "POST", {"key": act["key"], "timeoutMs": 350})
                seq += 1
                history.append({"opId": act.get("opId", f"r{step_i}"), "kind": "read", "key": act["key"], "ok": r.get("ok", False), "result": r.get("result"), "invokeSeq": inv, "returnSeq": seq})
            elif kind == "partition":
                http_req(c.sw_url + "/partition", "POST", {"from": act["from"], "to": act["to"], "symmetric": act.get("symmetric", True)})
            elif kind == "drop":
                http_req(c.sw_url + "/drop", "POST", {"match": act["match"], "count": act.get("count", -1)})
            elif kind == "hold":
                http_req(c.sw_url + "/hold", "POST", {"match": act["match"], "count": act.get("count", 1)})
            elif kind == "wait-release":
                wait_switch_frames(c.sw_url, target_held=1, timeout=2.0)
                http_req(c.sw_url + "/release", "POST", {"all": True})
                settle(0.18)
            elif kind == "heal":
                http_req(c.sw_url + "/heal", "POST", {})
            elif kind == "kill":
                c.kill_node(act["node"])
            elif kind == "restart":
                c.start_node(act["node"])
                settle(0.12)
            elif kind == "noop":
                http_req(c.node_url(act["node"]) + "/noop", "POST", {})
                settle(0.15)
            elif kind == "heartbeat":
                http_req(c.node_url(act["node"]) + "/heartbeat", "POST", {})
                settle(0.15)
            elif kind == "snapshot":
                st_all = c.all_status()
                snaps.append({"step": act.get("label", f"s{step_i}"), "nodes": st_all})
                if act.get("captureAcked") and st_all.get(act["captureAcked"]):
                    acked.extend(st_all[act["captureAcked"]].get("ackedOps") or [])
        final = c.all_status()
        snaps.append({"step": "final", "nodes": final})
        return verify_universe({"name": f"{mode}", "snapshots": snaps, "finalNodes": final, "ackedOps": acked, "history": history})
    except Exception:
        return {"ok": True, "violations": []}
    finally:
        c.close()


def minimize(name, mode, schedule):
    base = run_schedule(mode, schedule)
    if base["ok"]:
        raise RuntimeError(f"{name}: base schedule did not fail!")
    target_invs = sorted(set(v["invariant"] for v in base["violations"]))
    cur = list(schedule)
    trials = 1
    changed = True
    while changed:
        changed = False
        for i in range(len(cur)):
            # Never remove final snapshot if it's purely metadata; still try every step!
            cand = cur[:i] + cur[i + 1:]
            if not cand:
                continue
            trials += 1
            res = run_schedule(mode, cand)
            invs = sorted(set(v["invariant"] for v in res["violations"]))
            if not res["ok"] and all(t in invs for t in target_invs):
                cur = cand
                changed = True
                break
    return {
        "name": name,
        "mode": mode,
        "invariants": target_invs,
        "originalLen": len(schedule),
        "minimalLen": len(cur),
        "removed": len(schedule) - len(cur),
        "trials": trials,
        "minimalSchedule": cur,
    }


def main():
    stale_schedule = [
        {"action": "elect", "node": "node-1"},
        {"action": "submit", "node": "node-1", "command": {"kind": "set", "key": "x", "value": 1, "clientId": "c1", "seq": 1, "opId": "w1"}},
        {"action": "partition", "from": "node-1", "to": "node-2", "symmetric": True},
        {"action": "partition", "from": "node-1", "to": "node-3", "symmetric": True},
        {"action": "elect", "node": "node-2"},
        {"action": "submit", "node": "node-2", "command": {"kind": "set", "key": "x", "value": 2, "clientId": "c1", "seq": 2, "opId": "w2"}},
        {"action": "read", "node": "node-1", "key": "x", "opId": "r1"},
        {"action": "heal"},
        {"action": "heartbeat", "node": "node-2"},
    ]
    dedup_schedule = [
        {"action": "elect", "node": "node-1"},
        {"action": "submit", "node": "node-1", "command": {"kind": "set", "key": "noise", "value": 9, "clientId": "c0", "seq": 1, "opId": "n0"}},
        {"action": "hold", "match": {"type": "AppendEntriesReply", "from": "node-2", "to": "node-1"}, "count": 1},
        {"action": "submit", "node": "node-1", "async": True, "recordFailed": True, "command": {"kind": "incr", "key": "bal", "value": 10, "clientId": "c1", "seq": 7, "opId": "i1"}},
        {"action": "wait-release"},
        {"action": "submit", "node": "node-1", "command": {"kind": "incr", "key": "bal", "value": 10, "clientId": "c1", "seq": 7, "opId": "i1-retry"}},
    ]
    results = [
        minimize("stale-leader-read", "stale-read", stale_schedule),
        minimize("duplicate-retry-no-dedup", "no-dedup", dedup_schedule),
    ]
    out_path = os.path.join(HERE, "minimized-counterexamples.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    for r in results:
        print(f"MINIMIZED {r['name']}: {r['originalLen']} -> {r['minimalLen']} steps ({r['removed']} dropped, {r['trials']} trials) inv={r['invariants']}")


if __name__ == "__main__":
    main()
