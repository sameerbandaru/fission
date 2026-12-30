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


EXTRA_SESSIONS_QUERY = """
SELECT pid, state, backend_xid::text, query
FROM pg_stat_activity
WHERE pid <> ALL(%s)
  AND pid <> pg_backend_pid()
  AND datname = current_database()
  AND (state IN ('active', 'idle in transaction', 'idle in transaction (aborted)')
       OR xact_start IS NOT NULL)
ORDER BY pid
"""

EXTRA_LOCKS_QUERY = """
SELECT DISTINCT l.pid, c.relname, l.mode, l.granted
FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
WHERE c.relname = %s
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND l.pid <> ALL(%s)
  AND l.pid <> pg_backend_pid()
ORDER BY l.pid, l.mode
"""


def _sha256(text):
    import hashlib
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()


def inspect_extra_writers(observer, tracked_pids, relation="account"):
    """Independently find database clients or account locks outside the tracked PIDs."""
    tracked = sorted({int(p) for p in tracked_pids})
    session_rows = observer.execute(EXTRA_SESSIONS_QUERY, (tracked,)).fetchall()
    lock_rows = observer.execute(EXTRA_LOCKS_QUERY, (relation, tracked)).fetchall()
    sessions = [
        {"pid": int(pid), "state": state, "backendXid": xid, "queryHash": _sha256(query)}
        for pid, state, xid, query in session_rows
    ]
    locks = [
        {"pid": int(pid), "relation": relname, "mode": mode, "granted": bool(granted)}
        for pid, relname, mode, granted in lock_rows
    ]
    return {
        "clean": len(sessions) == 0 and len(locks) == 0,
        "sessions": sessions,
        "locks": locks,
    }


def inspect_contention_state(
    observer,
    blocker_pid,
    waiter_pid,
    blocker_xid,
    waiter_xid,
    registered_query_hash,
    relation="account",
):
    """Prove the exact blocked state required before arming the contention barrier."""
    blocker_pid = int(blocker_pid)
    waiter_pid = int(waiter_pid)
    graph = inspect_lock_graph(observer, [blocker_pid, waiter_pid])
    extra = inspect_extra_writers(observer, [blocker_pid, waiter_pid], relation)
    errors = []

    blocker = graph["sessions"].get(str(blocker_pid))
    waiter = graph["sessions"].get(str(waiter_pid))
    if blocker is None:
        errors.append(f"blocker backend {blocker_pid} is not visible")
    if waiter is None:
        errors.append(f"waiter backend {waiter_pid} is not visible")
    if blocker is not None:
        if blocker["state"] != "idle in transaction":
            errors.append(f"blocker state is {blocker['state']!r}, expected idle in transaction")
        if blocker["backendXid"] != str(blocker_xid):
            errors.append(
                f"blocker XID mismatch: expected {blocker_xid}, observed {blocker['backendXid']}"
            )
        if blocker["blockingPids"]:
            errors.append(f"blocker is itself blocked by {blocker['blockingPids']}")
        if not any(lock["granted"] for lock in blocker["locks"]):
            errors.append("blocker holds no granted lock")
    if waiter is not None:
        if waiter["state"] != "active":
            errors.append(f"waiter state is {waiter['state']!r}, expected active")
        if waiter["waitEventType"] != "Lock":
            errors.append(
                f"waiter wait event type is {waiter['waitEventType']!r}, expected Lock"
            )
        if waiter["backendXid"] != str(waiter_xid):
            errors.append(
                f"waiter XID mismatch: expected {waiter_xid}, observed {waiter['backendXid']}"
            )
        if waiter["blockingPids"] != [blocker_pid]:
            errors.append(
                f"waiter blocked by {waiter['blockingPids']}, expected exactly [{blocker_pid}]"
            )
        if _sha256(waiter["query"]) != registered_query_hash:
            errors.append("waiter is not running the registered update")
        if not any(not lock["granted"] for lock in waiter["locks"]):
            errors.append("waiter holds no ungranted lock")

    expected_edges = [{"blocker": blocker_pid, "waiter": waiter_pid}]
    if graph["edges"] != expected_edges:
        errors.append(f"lock edges are {graph['edges']}, expected {expected_edges}")
    if graph["summary"]["edgeCount"] != 1:
        errors.append(f"edge count is {graph['summary']['edgeCount']}, expected 1")
    if graph["summary"]["blockedPids"] != [waiter_pid]:
        errors.append(
            f"blocked pids are {graph['summary']['blockedPids']}, expected [{waiter_pid}]"
        )
    if not extra["clean"]:
        errors.append(
            f"extra database clients or conflicting locks detected: "
            f"sessions={extra['sessions']}, locks={extra['locks']}"
        )

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "graph": graph,
        "extraWriters": extra,
        "expectedEdge": expected_edges[0],
        "relation": relation,
        "identities": {
            "blocker": None if blocker is None else {
                "backendPid": blocker["pid"],
                "state": blocker["state"],
                "backendXid": blocker["backendXid"],
                "queryHash": _sha256(blocker["query"]),
            },
            "waiter": None if waiter is None else {
                "backendPid": waiter["pid"],
                "state": waiter["state"],
                "waitEventType": waiter["waitEventType"],
                "waitEvent": waiter["waitEvent"],
                "backendXid": waiter["backendXid"],
                "blockingPids": waiter["blockingPids"],
                "queryHash": _sha256(waiter["query"]),
            },
        },
    }


def require_contention_state(observer, *args, **kwargs):
    state = inspect_contention_state(observer, *args, **kwargs)
    if not state["ok"]:
        raise ValueError("blocked contention state rejected: " + "; ".join(state["errors"]))
    return state


def verify_delivery(baseline, current=None, marker_session="app-b"):
    """Verify the exact request-delivery boundary and unchanged counters since delivery."""
    errors = []
    if not isinstance(baseline, dict):
        return {"ok": False, "errors": ["delivery baseline missing"]}
    marker = baseline.get("marker")
    sessions = baseline.get("sessions")
    if not isinstance(marker, dict):
        return {"ok": False, "errors": ["delivery marker missing"]}
    if not isinstance(sessions, dict) or not sessions:
        return {"ok": False, "errors": ["delivery session snapshots missing"]}
    sid = marker.get("sessionId")
    if sid != marker_session:
        errors.append(f"delivery marker session is {sid!r}, expected {marker_session!r}")
    generation = marker.get("generation")
    app_offset = marker.get("appTxOffset")
    if not isinstance(generation, int) or isinstance(generation, bool) or generation <= 0:
        errors.append("delivery marker generation must be a positive integer")
    if not isinstance(app_offset, int) or isinstance(app_offset, bool) or app_offset <= 0:
        errors.append("delivery marker appTxOffset must be a positive integer")
    if marker.get("messageType") not in ("S", "Q"):
        errors.append(f"delivery marker messageType is {marker.get('messageType')!r}")
    if errors:
        return {"ok": False, "errors": errors}

    for name, snap in sessions.items():
        if not isinstance(snap, dict) or not isinstance(snap.get("app"), dict) or not isinstance(snap.get("db"), dict):
            errors.append(f"session {name} delivery snapshot incomplete")
            continue
        app, db = snap["app"], snap["db"]
        if app.get("phase") != "open" or db.get("phase") != "open":
            errors.append(f"session {name} not open at delivery")
        if app.get("generation") != db.get("generation"):
            errors.append(f"session {name} generation mismatch at delivery")
        if app.get("sent") != db.get("received") or app.get("received") != db.get("sent"):
            errors.append(f"session {name} counters not reciprocal at delivery")
    if errors:
        return {"ok": False, "errors": errors}

    if sid not in sessions:
        return {"ok": False, "errors": [f"delivery marker session {sid} missing from snapshots"]}
    marker_snap = sessions[sid]
    if marker_snap["app"]["generation"] != generation or marker_snap["db"]["generation"] != generation:
        errors.append("delivery marker generation does not match relay snapshots")
    if marker_snap["app"]["sent"] != app_offset:
        errors.append(
            f"delivery marker appTxOffset {app_offset} != app.sent {marker_snap['app']['sent']} "
            "(traffic after request or missing boundary)"
        )
    if marker_snap["db"]["received"] != app_offset:
        errors.append(
            f"delivery marker appTxOffset {app_offset} != db.received {marker_snap['db']['received']}"
        )

    if current is not None:
        if not isinstance(current, dict) or set(current.get("sessions", {}).keys()) != set(sessions.keys()):
            errors.append("current session set differs from delivery baseline")
        else:
            for name, base in sessions.items():
                cur = current["sessions"].get(name, {})
                for side in ("app", "db"):
                    before = base[side]
                    now = cur.get(side)
                    if not isinstance(now, dict):
                        errors.append(f"session {name} {side} snapshot missing")
                        continue
                    for field in ("generation", "sent", "received"):
                        if now.get(field) != before.get(field):
                            errors.append(
                                f"traffic after delivery in session {name} {side}.{field}: "
                                f"{before.get(field)} -> {now.get(field)}"
                            )
                    if now.get("phase") != "open":
                        errors.append(f"session {name} {side} is not open (phase {now.get('phase')!r})")

    return {"ok": len(errors) == 0, "errors": errors}
