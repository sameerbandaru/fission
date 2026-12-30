"""F41-F44: Real PostgreSQL active lock-contention probe.

Creates a temporary private PostgreSQL cluster on loopback (zero cloud cost),
sets up two cooperative app guests (`app-a`, `app-b`) connected through a
MultiRelayHub to one `db` guest, proves:
  1. F41: PostgreSQL lock graph explicitly shows A holding the row lock and B
     blocked waiting on A (wait_event_type='Lock', pg_blocking_pids=[A]).
  2. F42: Coordinated barrier seals both sessions at epoch 1 with reciprocal
     byte counts while B's SQL operation remains actively blocked.
  3. F43: Both TCP relay links are replaced at generation 2; both app processes,
     nonces, backend PIDs, XIDs, temp UUIDs, lock ownership, blocked query and
     lock dependency graph survive unchanged.
  4. F44: All three divergent lock-resolution endings produce exact independent
     observer balances:
       - A commits, B commits  -> 600
       - A rolls back, B commits -> 700
       - Cancel B, A commits   -> 900
"""
import json
import secrets
from pathlib import Path

from contention_guest import (
    ContentionGuest,
    capture_delivery_baseline,
    coordinate_multi_capture,
    reconnect_multi,
    require_contention_state,
    wait_for_wait_edge,
)
from lock_graph import compare_lock_graphs, inspect_lock_graph
from probe import cluster


def _conn_params(params):
    return {
        "user": params["user"],
        "password": params["password"],
        "dbname": params["dbname"],
    }


def run_scenario(port, params, ending):
    """Run one complete contention + cutover + resolution scenario on real PostgreSQL."""
    conn_params = _conn_params(params)
    db = ContentionGuest("db", port=port, init_schema=True, **conn_params)
    app_a = ContentionGuest("app", port=port, session_id="app-a", **conn_params)
    app_b = ContentionGuest("app", port=port, session_id="app-b", **conn_params)
    apps = {"app-a": app_a, "app-b": app_b}
    try:
        # 1. Connect both app sessions through the multi-session relay hub (generation 1).
        reconnect_multi(db, apps)
        assert db.call("balance") == 1000

        # 2. A debits 100 and holds the row lock; B attempts to debit 300 and blocks.
        a_debit = app_a.call("debit_sync", 100)
        assert a_debit["balance"] == 900
        a_before = app_a.call("status")
        b_before = app_b.call("status")
        a_pid = a_before["backendPid"]
        b_pid = b_before["backendPid"]
        assert a_before["xid"] is not None
        assert b_before["xid"] is not None
        assert a_pid != b_pid

        app_b.call("debit_async", 300)
        delivery_baseline = capture_delivery_baseline(db, apps)
        pre_graph = wait_for_wait_edge(db, a_pid, b_pid, timeout=5.0)
        proof = require_contention_state(db, apps, baseline=delivery_baseline)
        # Observer must still see 1000 while A holds uncommitted lock and B waits.
        assert proof["observerBalance"] == 1000
        assert proof["blocker"]["insideBalance"] == 900
        assert proof["waiter"]["registeredQueryAmount"] == 300
        assert proof["expectedEdge"] == {"blocker": a_pid, "waiter": b_pid}
        assert proof["extraWriters"]["clean"] is True
        assert proof["delivery"]["unchanged"] is True
        assert len(proof["graph"]["edges"]) == 1

        # Control plane on app-b must remain responsive while its worker thread is blocked.
        b_blocked_status = app_b.call("status")
        assert b_blocked_status["queryState"] == "running"
        assert b_blocked_status["nonce"] == b_before["nonce"]

        # 3. Coordinated multi-session barrier capture while B is actively blocked (epoch 1).
        capture = coordinate_multi_capture(db, apps, epoch=1, blocker_pid=a_pid, waiter_pid=b_pid)

        # 4. Replace BOTH TCP relay links at generation 2.
        post_links = reconnect_multi(db, apps)
        for sid in ("app-a", "app-b"):
            assert post_links[sid]["generation"] == 2
            assert post_links[sid]["phase"] == "open"

        # 5. Re-inspect PostgreSQL lock graph and identities AFTER cutover.
        post_graph = inspect_lock_graph(db.observer, [a_pid, b_pid])
        diff = compare_lock_graphs(capture["lockGraph"], post_graph)
        assert diff["match"], f"lock graph drifted across cutover: {diff['mismatches']}"

        a_after = app_a.call("status")
        b_after = app_b.call("status")
        for key in ("appPid", "nonce", "backendPid", "xid", "tempUuid"):
            assert a_after[key] == a_before[key], f"app-a {key} changed"
            assert b_after[key] == b_before[key], f"app-b {key} changed"
        assert b_after["queryState"] == "running"
        assert db.call("balance") == 1000

        # 6. Execute the divergent resolution ending.
        if ending == "a-commit-b-commit":
            app_a.call("commit")
            b_res = app_b.call("wait_query", 5.0)
            assert b_res["state"] == "done", f"expected B to finish after A commit: {b_res}"
            assert b_res["result"] == 600
            app_b.call("commit")
            expected_balance = 600
        elif ending == "a-rollback-b-commit":
            app_a.call("rollback")
            b_res = app_b.call("wait_query", 5.0)
            assert b_res["state"] == "done", f"expected B to finish after A rollback: {b_res}"
            assert b_res["result"] == 700
            app_b.call("commit")
            expected_balance = 700
        elif ending == "cancel-b-a-commit":
            cancelled = db.call("cancel_backend", b_pid)
            assert cancelled is True
            b_res = app_b.call("wait_query", 5.0)
            assert b_res["state"] == "cancelled", f"expected B cancelled: {b_res}"
            app_a.call("commit")
            expected_balance = 900
        else:
            raise ValueError(f"unknown ending: {ending}")

        final_balance = db.call("balance")
        assert final_balance == expected_balance, f"{ending}: got {final_balance}, expected {expected_balance}"

        # Lock graph must be completely cleared once the ending resolves.
        final_graph = inspect_lock_graph(db.observer, [a_pid, b_pid])
        assert final_graph["summary"]["edgeCount"] == 0

        return {
            "ending": ending,
            "evidenceSource": "local-postgresql",
            "expectedBalance": expected_balance,
            "finalBalance": final_balance,
            "lockGraphPreserved": diff["match"],
            "identitiesPreserved": True,
            "receipts": capture["receipts"],
            "preEdge": pre_graph["edges"],
            "postEdge": post_graph["edges"],
            "deliveryMarker": proof["delivery"]["marker"],
            "extraWritersClean": proof["extraWriters"]["clean"],
            "finalEdgeCount": final_graph["summary"]["edgeCount"],
            "appA": {
                "backendPid": a_pid,
                "xid": a_before["xid"],
                "tempUuid": a_before["tempUuid"],
            },
            "appB": {
                "backendPid": b_pid,
                "xid": b_before["xid"],
                "tempUuid": b_before["tempUuid"],
                "queryOutcome": b_res["state"],
            },
        }
    finally:
        app_b.close()
        app_a.close()
        db.close()


def run_all():
    results = []
    with cluster() as (port, params):
        for ending in ("a-commit-b-commit", "a-rollback-b-commit", "cancel-b-a-commit"):
            results.append(run_scenario(port, params, ending))
    report = {
        "evidenceSource": "local-postgresql",
        "scenarios": results,
        "allPassed": len(results) == 3,
    }
    return report


if __name__ == "__main__":
    report = run_all()
    out_path = Path("docs/evidence/F43-F44-local-pg-contention.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
