#!/usr/bin/env python3
"""Standalone Wing & Gong / Porcupine-style interval linearizability checker for KV registers.

Each operation event is a dict:
  {
    "id": str,
    "op": "write" | "read",
    "key": str,
    "val": str | None,      # written value (write) or observed value (read)
    "inv": float,           # invocation timestamp (ms, single monotonic clock)
    "ret": float,           # response timestamp (ms, single monotonic clock)
    "ok": bool,             # optional; rejected reads are excluded
    "indeterminate": bool   # optional; ambiguous/timed-out writes may or may not apply
  }

Checks whether there exists a total linearization order consistent with real-time
precedence (op1.ret < op2.inv => op1 before op2) and sequential register semantics.
Returns explicit `status`: "linearizable" | "non_linearizable" | "unknown" (on truncation).
"""
from __future__ import annotations

from typing import Dict, List, Optional


def _check_single_key(ops: List[dict], initial: Optional[str] = None, max_steps: int = 50000) -> dict:
    """Check linearizability of a single-key read/write register history."""
    live = []
    for o in ops:
        if o.get("ok", True):
            live.append({**o, "_optional": bool(o.get("indeterminate", False) and o["op"] == "write")})
        elif o["op"] == "write" and o.get("indeterminate", False):
            # Timed-out / ambiguous write may have committed on server within [inv, ret]
            live.append({**o, "_optional": True})

    if not live:
        return {"linearizable": True, "status": "linearizable", "opsChecked": 0, "steps": 0, "order": []}

    live.sort(key=lambda o: (float(o["inv"]), 0 if o["op"] == "write" else 1, float(o["ret"])))
    n = len(live)

    # Required mask: only non-optional ops MUST be linearized.
    required_mask = 0
    for i, op in enumerate(live):
        if not op["_optional"]:
            required_mask |= (1 << i)

    must_precede = [0] * n
    for j in range(n):
        for i in range(n):
            if i != j and float(live[i]["ret"]) < float(live[j]["inv"]):
                # Only non-optional ops strictly must precede later ops
                if not live[i]["_optional"]:
                    must_precede[j] |= (1 << i)

    steps = 0
    truncated = False
    memo_fail = set()
    chosen_order: List[int] = []

    def dfs(done_mask: int, cur_val: Optional[str]) -> bool:
        nonlocal steps, truncated
        if (done_mask & required_mask) == required_mask:
            return True
        state_key = (done_mask, cur_val)
        if state_key in memo_fail:
            return False
        steps += 1
        if steps > max_steps:
            truncated = True
            return False

        # Minimal remaining required ops set the Wing & Gong min_ret bound
        min_ret = float("inf")
        candidates = []
        for idx in range(n):
            if done_mask & (1 << idx):
                continue
            if (must_precede[idx] & done_mask) != must_precede[idx]:
                continue
            candidates.append(idx)
            if not live[idx]["_optional"]:
                r = float(live[idx]["ret"])
                if r < min_ret:
                    min_ret = r

        eligible = [idx for idx in candidates if float(live[idx]["inv"]) <= min_ret]
        eligible.sort(
            key=lambda i: (
                0 if (live[i]["op"] == "read" and live[i].get("val") == cur_val) else 1,
                1 if live[i]["_optional"] else 0,
                float(live[i]["ret"]),
            )
        )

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
            if truncated:
                return False

        memo_fail.add(state_key)
        return False

    ok = dfs(0, initial)
    if ok:
        return {
            "linearizable": True,
            "status": "linearizable",
            "opsChecked": n,
            "steps": steps,
            "truncated": False,
            "order": [live[i]["id"] for i in chosen_order],
        }
    if truncated:
        return {
            "linearizable": None,
            "status": "unknown",
            "opsChecked": n,
            "steps": steps,
            "truncated": True,
            "reason": f"search exceeded max_steps={max_steps}",
        }
    return {
        "linearizable": False,
        "status": "non_linearizable",
        "opsChecked": n,
        "steps": steps,
        "truncated": False,
        "witness": [
            {"id": o["id"], "op": o["op"], "val": o.get("val"), "inv": o["inv"], "ret": o["ret"], "indeterminate": o["_optional"]}
            for o in live
        ],
    }


def check_linearizability(
    history: List[dict],
    initial_state: Optional[Dict[str, Optional[str]]] = None,
    max_steps: int = 50000,
) -> dict:
    """Check linearizability independently per KV key (sound & complete for single-key ops)."""
    init = initial_state or {}
    by_key: Dict[str, List[dict]] = {}
    for ev in history:
        by_key.setdefault(ev["key"], []).append(ev)

    per_key = {}
    violations = []
    truncated_keys = []
    for k, ops in sorted(by_key.items()):
        res = _check_single_key(ops, initial=init.get(k), max_steps=max_steps)
        per_key[k] = res
        if res["status"] == "unknown":
            truncated_keys.append({"key": k, "opsChecked": res["opsChecked"], "reason": res.get("reason")})
        elif not res["linearizable"]:
            violations.append({"key": k, "opsChecked": res["opsChecked"], "witness": res.get("witness", [])})

    if violations:
        status = "non_linearizable"
        lin = False
    elif truncated_keys:
        status = "unknown"
        lin = None
    else:
        status = "linearizable"
        lin = True

    return {
        "linearizable": lin,
        "status": status,
        "keysChecked": len(per_key),
        "totalOps": len(history),
        "violations": violations,
        "truncatedKeys": truncated_keys,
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
    sys.exit(0 if res["status"] == "linearizable" else (2 if res["status"] == "unknown" else 1))
