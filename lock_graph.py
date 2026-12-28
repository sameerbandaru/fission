"""F41: PostgreSQL lock graph inspection and comparison.

Uses an independent observer connection (autocommit=True) to read
pg_stat_activity, pg_locks and pg_blocking_pids without touching the
observed transactions.
"""

LOCK_QUERY = """
SELECT
    a.pid,
    a.state,
    a.wait_event_type,
    a.wait_event,
    pg_current_xact_id_if_assigned() IS NOT NULL AS _ignore,
    a.backend_xid::text AS backend_xid,
    a.backend_xmin::text AS backend_xmin,
    pg_blocking_pids(a.pid) AS blocking_pids,
    a.query
FROM pg_stat_activity a
WHERE a.pid = ANY(%s)
ORDER BY a.pid
"""

LOCKS_DETAIL_QUERY = """
SELECT
    l.pid,
    l.locktype,
    l.relation::regclass::text AS relation,
    l.mode,
    l.granted,
    l.transactionid::text AS transactionid,
    l.page,
    l.tuple
FROM pg_locks l
WHERE l.pid = ANY(%s)
  AND l.locktype IN ('relation', 'transactionid', 'tuple')
ORDER BY l.pid, l.locktype, l.granted DESC, l.mode
"""


def inspect_lock_graph(observer, pids):
    """Return a canonical, JSON-serializable lock graph for the given backend PIDs."""
    tracked = sorted({int(p) for p in pids})
    if not tracked:
        raise ValueError("pids must be non-empty")

    rows = observer.execute(LOCK_QUERY, (tracked,)).fetchall()
    lock_rows = observer.execute(LOCKS_DETAIL_QUERY, (tracked,)).fetchall()

    locks_by_pid = {pid: [] for pid in tracked}
    for pid, locktype, relation, mode, granted, txid, page, tuple_num in lock_rows:
        locks_by_pid.setdefault(pid, []).append({
            "locktype": locktype,
            "relation": relation,
            "mode": mode,
            "granted": bool(granted),
            "transactionid": txid,
            "page": page,
            "tuple": tuple_num,
        })

    sessions = {}
    edges = []
    seen_edges = set()

    for pid, state, wait_event_type, wait_event, _ignore, backend_xid, backend_xmin, blocking_pids, query in rows:
        blockers = sorted(int(b) for b in (blocking_pids or []))
        sessions[str(pid)] = {
            "pid": int(pid),
            "state": state,
            "waitEventType": wait_event_type,
            "waitEvent": wait_event,
            "backendXid": backend_xid,
            "backendXmin": backend_xmin,
            "blockingPids": blockers,
            "query": query,
            "locks": locks_by_pid.get(pid, []),
        }
        for blocker in blockers:
            key = (blocker, int(pid))
            if key not in seen_edges:
                seen_edges.add(key)
                edges.append({"blocker": blocker, "waiter": int(pid)})

    edges.sort(key=lambda e: (e["blocker"], e["waiter"]))

    return {
        "version": 1,
        "trackedPids": tracked,
        "sessions": sessions,
        "edges": edges,
        "summary": {
            "sessionCount": len(sessions),
            "edgeCount": len(edges),
            "blockedPids": sorted(
                int(s["pid"]) for s in sessions.values()
                if s["waitEventType"] == "Lock" and s["blockingPids"]
            ),
        },
    }


def has_wait_edge(graph, blocker_pid, waiter_pid):
    """True when waiter_pid is actively blocked waiting on a lock held by blocker_pid."""
    blocker_pid = int(blocker_pid)
    waiter_pid = int(waiter_pid)
    waiter = graph["sessions"].get(str(waiter_pid))
    blocker = graph["sessions"].get(str(blocker_pid))
    if not waiter or not blocker:
        return False
    if waiter["state"] != "active" or waiter["waitEventType"] != "Lock":
        return False
    if blocker_pid not in waiter["blockingPids"]:
        return False
    if not any(e["blocker"] == blocker_pid and e["waiter"] == waiter_pid for e in graph["edges"]):
        return False
    waiter_has_ungranted = any(not l["granted"] for l in waiter["locks"])
    blocker_has_granted = any(l["granted"] for l in blocker["locks"])
    return waiter_has_ungranted and blocker_has_granted


def require_wait_edge(graph, blocker_pid, waiter_pid):
    """Raise ValueError unless PostgreSQL explicitly confirms blocker_pid blocks waiter_pid."""
    if not has_wait_edge(graph, blocker_pid, waiter_pid):
        raise ValueError(
            f"lock wait edge missing: expected {blocker_pid} blocking {waiter_pid}; "
            f"edges={graph.get('edges')}, summary={graph.get('summary')}"
        )


def compare_lock_graphs(before, after):
    """Compare two lock graphs to verify backend PIDs, XIDs, wait edges and lock state survived."""
    mismatches = []
    if before.get("trackedPids") != after.get("trackedPids"):
        mismatches.append("trackedPids changed")
    if before.get("edges") != after.get("edges"):
        mismatches.append(f"edges changed: {before.get('edges')} != {after.get('edges')}")
    for pid in before.get("trackedPids", []):
        key = str(pid)
        b = before.get("sessions", {}).get(key)
        a = after.get("sessions", {}).get(key)
        if b is None or a is None:
            mismatches.append(f"missing session {pid}")
            continue
        for field in ("state", "waitEventType", "waitEvent", "backendXid", "blockingPids"):
            if b.get(field) != a.get(field):
                mismatches.append(f"session {pid} {field} changed: {b.get(field)!r} != {a.get(field)!r}")
        b_waiting = {(l["locktype"], l["mode"], l["granted"]) for l in b.get("locks", [])}
        a_waiting = {(l["locktype"], l["mode"], l["granted"]) for l in a.get("locks", [])}
        if b_waiting != a_waiting:
            mismatches.append(f"session {pid} locks changed: {sorted(b_waiting)} != {sorted(a_waiting)}")
    return {"match": len(mismatches) == 0, "mismatches": mismatches}
