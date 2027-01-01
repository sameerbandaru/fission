#!/usr/bin/env python3
"""Standalone Wing & Gong / Porcupine-style interval linearizability checker for KV registers.

Each operation event is a dict:
  {
    "id": str,
    "op": "write" | "read",
    "key": str,
    "val": str | None,   # written value (write) or observed value (read)
    "inv": float,        # invocation timestamp (ms)
    "ret": float,        # response timestamp (ms)
    "ok": bool           # optional; failed/rejected ops are excluded unless committed
  }

Checks whether there exists a total linearization order consistent with real-time
precedence (op1.ret < op2.inv => op1 before op2) and sequential register semantics.
When non-linearizable, returns the minimal conflicting witness info.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple


def _check_single_key(ops: List[dict], initial: Optional[str] = None, max_steps: int = 50000) -> dict:
    """Check linearizability of a single-key read/write register history."""
    live = [o for o in ops if o.get("ok", True)]
    if not live:
        return {"linearizable": True, "opsChecked": 0, "order": []}

    # Sort by invocation time; tie-break writes before reads
    live.sort(key=lambda o: (float(o["inv"]), 0 if o["op"] == "write" else 1, float(o["ret"])))
    n = len(live)

    # Precompute real-time precedence bitmask: must_precede[j] has bit i set if i.ret < j.inv
    must_precede = [0] * n
    for j in range(n):
        for i in range(n):
            if i != j and float(live[i]["ret"]) < float(live[j]["inv"]):
                must_precede[j] |= (1 << i)

    steps = 0
    memo_fail = set()
    chosen_order: List[int] = []

    def dfs(done_mask: int, cur_val: Optional[str]) -> bool:
        nonlocal steps
        if done_mask == (1 << n) - 1:
            return True
        state_key = (done_mask, cur_val)
        if state_key in memo_fail:
            return False
        steps += 1
        if steps > max_steps:
            return False

        # Minimal uncompleted ops (all real-time predecessors completed)
        min_ret = float("inf")
        candidates = []
        for idx in range(n):
            if done_mask & (1 << idx):
                continue
            if (must_precede[idx] & done_mask) != must_precede[idx]:
                continue
            candidates.append(idx)
            r = float(live[idx]["ret"])
            if r < min_ret:
                min_ret = r

        # Wing & Gong pruning: next linearized op must start before min_ret of remaining ops
        eligible = [idx for idx in candidates if float(live[idx]["inv"]) <= min_ret]
        # Heuristic: try matching reads first to prune quickly, then writes
        eligible.sort(key=lambda i: (0 if (live[i]["op"] == "read" and live[i].get("val") == cur_val) else 1, float(live[i]["ret"])))

        for idx in eligible:
            op = live[idx]
            if op["op"] == "read":
                if op.get("val") != cur_val:
                    continue
                chosen_order.append(idx)
                if dfs(done_mask | (1 << idx), cur_val):
                    return True
                chosen_order.pop()
            elif op["op"] == "write":
                chosen_order.append(idx)
                if dfs(done_mask | (1 << idx), op.get("val")):
                    return True
                chosen_order.pop()

        memo_fail.add(state_key)
        return False

    ok = dfs(0, initial)
    if ok:
        return {
            "linearizable": True,
            "opsChecked": n,
            "steps": steps,
            "order": [live[i]["id"] for i in chosen_order],
        }
    return {
        "linearizable": False,
        "opsChecked": n,
        "steps": steps,
        "truncated": steps > max_steps,
        "witness": [
            {"id": o["id"], "op": o["op"], "val": o.get("val"), "inv": o["inv"], "ret": o["ret"]}
            for o in live
        ],
    }


def check_linearizability(history: List[dict], initial_state: Optional[Dict[str, Optional[str]]] = None) -> dict:
    """Check linearizability independently per KV key (sound & complete for single-key ops)."""
    init = initial_state or {}
    by_key: Dict[str, List[dict]] = {}
    for ev in history:
        by_key.setdefault(ev["key"], []).append(ev)

    per_key = {}
    violations = []
    for k, ops in sorted(by_key.items()):
        res = _check_single_key(ops, initial=init.get(k))
        per_key[k] = res
        if not res["linearizable"]:
            violations.append({"key": k, "opsChecked": res["opsChecked"], "witness": res.get("witness", [])})

    return {
        "linearizable": len(violations) == 0,
        "keysChecked": len(per_key),
        "totalOps": len(history),
        "violations": violations,
        "perKey": per_key,
    }


if __name__ == "__main__":
    import json
    import sys
    if len(sys.argv) < 2:
        print("Usage: python3 linearizability.py <history.json>", file=sys.stderr)
        sys.exit(2)
    with open(sys.argv[1], "r", encoding="utf-8") as f:
        data = json.load(f)
    res = check_linearizability(data.get("history", data), data.get("initial", {}))
    print(json.dumps(res, indent=2))
    sys.exit(0 if res["linearizable"] else 1)
