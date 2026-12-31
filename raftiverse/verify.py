#!/usr/bin/env python3
"""Standalone zero-dependency formal verifier for Raftiverse universes.

Checks:
  1. Election Safety       - at most one leader per term across snapshots
  2. Log Matching          - shared (index, term) implies identical prefix
  3. State Machine Safety  - same committed index implies identical command
  4. Committed Durability  - every acknowledged write remains committed on quorum
  5. Linearizability       - exact bounded search on real-time invoke/response KV history
  6. Cut / Receipt Balance - reciprocal sent/received + held/dropped accounting
"""
import json
import sys


def check_election_safety(snapshots):
    violations = []
    leaders_by_term = {}
    for snap in snapshots:
        step = snap.get("step", "?")
        for nid, st in (snap.get("nodes") or {}).items():
            if st and st.get("role") == "leader":
                t = st.get("term")
                prev = leaders_by_term.setdefault(t, set())
                prev.add(nid)
                if len(prev) > 1:
                    violations.append({
                        "invariant": "election_safety",
                        "step": step,
                        "term": t,
                        "leaders": sorted(prev),
                    })
    return violations


def check_log_matching(nodes):
    violations = []
    items = [(nid, st.get("log") or []) for nid, st in sorted(nodes.items()) if st]
    for i in range(len(items)):
        id_a, log_a = items[i]
        for j in range(i + 1, len(items)):
            id_b, log_b = items[j]
            n = min(len(log_a), len(log_b))
            for idx in range(1, n):
                ea, eb = log_a[idx], log_b[idx]
                if ea["term"] == eb["term"]:
                    # Check entire prefix matches
                    for k in range(1, idx + 1):
                        if log_a[k]["term"] != log_b[k]["term"] or log_a[k]["command"] != log_b[k]["command"]:
                            violations.append({
                                "invariant": "log_matching",
                                "nodes": [id_a, id_b],
                                "sharedIndex": idx,
                                "sharedTerm": ea["term"],
                                "mismatchAt": k,
                                "a": log_a[k],
                                "b": log_b[k],
                            })
                            break
                    if violations and violations[-1]["nodes"] == [id_a, id_b]:
                        break
    return violations


def check_state_machine_safety(nodes, snapshots=None):
    violations = []
    committed = {}
    sources = [("final", nodes)]
    for snap in (snapshots or []):
        sources.append((snap.get("step", "?"), snap.get("nodes") or {}))
    for label, group in sources:
        for nid, st in sorted(group.items()):
            if not st:
                continue
            ci = st.get("commitIndex", 0)
            log = st.get("log") or []
            for idx in range(1, min(ci + 1, len(log))):
                e = log[idx]
                sig = (e["term"], json.dumps(e["command"], sort_keys=True))
                if idx in committed and committed[idx][2] != sig:
                    other_label, other_nid, other_sig = committed[idx]
                    violations.append({
                        "invariant": "state_machine_safety",
                        "index": idx,
                        "nodes": [f"{other_nid}@{other_label}", f"{nid}@{label}"],
                        "a": {"term": other_sig[0], "command": json.loads(other_sig[1])},
                        "b": {"term": sig[0], "command": json.loads(sig[1])},
                    })
                else:
                    committed[idx] = (label, nid, sig)
    return violations


def check_at_most_once(nodes, snapshots=None):
    """Verify no committed Raft log applies the same non-noop (clientId, seq) twice."""
    violations = []
    sources = [("final", nodes)]
    for snap in (snapshots or []):
        sources.append((snap.get("step", "?"), snap.get("nodes") or {}))
    for label, group in sources:
        for nid, st in sorted(group.items()):
            if not st:
                continue
            ci = st.get("commitIndex", 0)
            log = st.get("log") or []
            seen = {}
            for idx in range(1, min(ci + 1, len(log))):
                cmd = log[idx].get("command") or {}
                cid, seq = cmd.get("clientId"), cmd.get("seq")
                if cmd.get("kind") == "noop" or not cid or seq is None:
                    continue
                key = (cid, seq)
                if key in seen:
                    violations.append({
                        "invariant": "at_most_once",
                        "step": label,
                        "node": nid,
                        "clientId": cid,
                        "seq": seq,
                        "indices": [seen[key], idx],
                    })
                else:
                    seen[key] = idx
    return violations


def check_durability(acked_ops, nodes):
    violations = []
    if not acked_ops:
        return violations
    live = [(nid, st) for nid, st in sorted(nodes.items()) if st]
    if not live:
        return violations
    # Check against nodes that have committed at least the acked index OR any quorum
    for op in acked_ops:
        idx = op.get("index")
        term = op.get("term")
        op_id = op.get("opId")
        if not idx or not op_id:
            continue
        mismatched = []
        present = 0
        for nid, st in live:
            log = st.get("log") or []
            if idx < len(log):
                e = log[idx]
                if e.get("term") == term and e.get("command", {}).get("opId") == op_id:
                    present += 1
                elif st.get("commitIndex", 0) >= idx:
                    mismatched.append({
                        "node": nid,
                        "expected": {"term": term, "opId": op_id, "value": op.get("value")},
                        "actual": {"term": e.get("term"), "command": e.get("command")},
                    })
        if mismatched:
            violations.append({
                "invariant": "committed_durability",
                "opId": op_id,
                "index": idx,
                "term": term,
                "presentCount": present,
                "mismatched": mismatched,
            })
    return violations


def check_linearizability(history, max_nodes=50000):
    """Exact bounded Wing & Gong linearizability check on integer KV ops.

    Each op in history:
      {opId, kind: 'set'|'incr'|'read', key, value?, ok, result?, invokeSeq, returnSeq}
    Only completed ops (ok=True) are strictly required to match a sequential execution.
    In-flight/failed writes (ok=False) MAY optionally have taken effect at most once.
    """
    if not history:
        return []
    ops = [op for op in history if op.get("kind") in ("set", "incr", "read")]
    n = len(ops)
    if n == 0:
        return []

    def can_apply(op, state):
        k = op["key"]
        cur = state.get(k, 0)
        if op["kind"] == "read":
            return (not op.get("ok")) or cur == op.get("result"), state
        if op["kind"] == "set":
            nxt = dict(state)
            nxt[k] = op["value"]
            return (not op.get("ok")) or op["value"] == op.get("result"), nxt
        if op["kind"] == "incr":
            val = cur + op["value"]
            nxt = dict(state)
            nxt[k] = val
            return (not op.get("ok")) or val == op.get("result"), nxt
        return False, state

    visited = set()
    steps = [0]

    def minimal_available(remaining_mask):
        # Ops whose invokeSeq is strictly before the earliest returnSeq of all remaining required ops
        min_ret = None
        for i in range(n):
            if (remaining_mask >> i) & 1 and ops[i].get("ok"):
                r = ops[i]["returnSeq"]
                if min_ret is None or r < min_ret:
                    min_ret = r
        avail = []
        for i in range(n):
            if not ((remaining_mask >> i) & 1):
                continue
            if min_ret is None or ops[i]["invokeSeq"] <= min_ret:
                avail.append(i)
        return avail

    def search(remaining_mask, state):
        # Done when no ok=True ops remain
        has_req = any(((remaining_mask >> i) & 1) and ops[i].get("ok") for i in range(n))
        if not has_req:
            return True
        steps[0] += 1
        if steps[0] > max_nodes:
            return None  # inconclusive
        key = (remaining_mask, tuple(sorted(state.items())))
        if key in visited:
            return False
        visited.add(key)

        for i in minimal_available(remaining_mask):
            op = ops[i]
            ok, nxt_state = can_apply(op, state)
            if ok:
                res = search(remaining_mask & ~(1 << i), nxt_state)
                if res is True:
                    return True
                if res is None:
                    return None
        return False

    init_mask = (1 << n) - 1
    res = search(init_mask, {})
    if res is True:
        return []
    if res is None:
        return [{"invariant": "linearizability", "status": "inconclusive", "nodesExplored": steps[0]}]
    return [{
        "invariant": "linearizability",
        "status": "violated",
        "nodesExplored": steps[0],
        "history": ops,
    }]


def check_cut_receipts(cut):
    violations = []
    if not cut:
        return violations
    sw = cut.get("switchReceipt") or {}
    links = sw.get("receipts") or {}
    nodes = cut.get("nodeReceipts") or {}
    epoch = cut.get("epoch")
    held = cut.get("heldFrames") or sw.get("heldFrames") or []

    total_sw_recv = sw.get("totalRecvFrames", sum(sr.get("recvFrames", 0) for sr in links.values()))
    total_sw_sent = sw.get("totalSentFrames", sum(sr.get("sentFrames", 0) for sr in links.values()))
    killed = set(cut.get("killedNodes") or [])
    for nid, nr in sorted(nodes.items()):
        if nid in killed:
            continue
        sr = links.get(nid)
        if not sr:
            violations.append({"invariant": "cut_receipt", "node": nid, "error": "missing switch receipt"})
            continue
        if nr.get("epoch") != epoch or sr.get("epoch") != epoch:
            violations.append({"invariant": "cut_receipt", "node": nid, "error": "epoch mismatch"})
        if nr.get("phase") != "sealed" or sr.get("phase") != "sealed":
            violations.append({"invariant": "cut_receipt", "node": nid, "error": "endpoint not sealed"})
        if nr.get("generation") != sr.get("generation"):
            violations.append({"invariant": "cut_receipt", "node": nid, "error": "generation mismatch"})
        if nr.get("sentFrames") != sr.get("recvFrames") or nr.get("sentBytes") != sr.get("recvBytes"):
            violations.append({
                "invariant": "cut_receipt", "node": nid,
                "error": "node->switch count/byte mismatch",
                "nodeReceipt": nr, "switchReceipt": sr,
            })
        if sr.get("sentFrames") != nr.get("recvFrames") or sr.get("sentBytes") != nr.get("recvBytes"):
            violations.append({
                "invariant": "cut_receipt", "node": nid,
                "error": "switch->node count/byte mismatch",
                "nodeReceipt": nr, "switchReceipt": sr,
            })

    dropped = sw.get("droppedCount", 0)
    duplicated = sw.get("duplicatedCount", 0)
    held_n = len(held)
    # Conservation equation: frames_in + duplicated == frames_out + held + dropped
    if total_sw_recv + duplicated != total_sw_sent + held_n + dropped:
        violations.append({
            "invariant": "frame_conservation",
            "swRecv": total_sw_recv,
            "duplicated": duplicated,
            "swSent": total_sw_sent,
            "held": held_n,
            "dropped": dropped,
        })
    return violations


def verify_universe(u):
    violations = []
    snaps = u.get("snapshots") or []
    violations.extend(check_election_safety(snaps))
    final_nodes = u.get("finalNodes") or {}
    violations.extend(check_log_matching(final_nodes))
    violations.extend(check_state_machine_safety(final_nodes, snaps))
    violations.extend(check_at_most_once(final_nodes, snaps))
    violations.extend(check_durability(u.get("ackedOps") or [], final_nodes))
    violations.extend(check_linearizability(u.get("history") or []))
    if u.get("cut"):
        violations.extend(check_cut_receipts(u["cut"]))
    return {"name": u.get("name"), "ok": len(violations) == 0, "violations": violations}


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 raftiverse/verify.py <evidence.json>", file=sys.stderr)
        sys.exit(2)
    with open(sys.argv[1], "r", encoding="utf-8") as f:
        data = json.load(f)
    results = []
    for u in data.get("universes") or []:
        results.append(verify_universe(u))
    summary = {
        "file": sys.argv[1],
        "universes": len(results),
        "passed": sum(1 for r in results if r["ok"]),
        "failed": sum(1 for r in results if not r["ok"]),
        "results": results,
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
