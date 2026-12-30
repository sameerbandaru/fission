"""Unit and real-PostgreSQL tests for F39-F44 (multi-relay, lock graph, contention guest)."""
import json
import secrets
import socket
import threading
import unittest

from contention_guest import (
    ContentionGuest,
    capture_delivery_baseline,
    make_control_server,
    prove_contention_state,
    reconnect_multi,
    require_contention_state,
    wait_for_wait_edge,
)
from lock_graph import (
    compare_lock_graphs,
    has_wait_edge,
    require_contention_state as require_db_contention_state,
    require_wait_edge,
    verify_delivery,
)
from multi_relay import encode_session_handshake, verify_multi
from relay import Boundary


class TestMultiRelayProtocol(unittest.TestCase):
    def test_verify_multi_accepts_reciprocal_sessions(self):
        verified = verify_multi(
            1,
            ["app-a", "app-b"],
            {
                "app-a": Boundary("app", 1, 1, 100, 200),
                "app-b": Boundary("app", 1, 2, 50, 75),
            },
            {
                "app-a": Boundary("db", 1, 1, 200, 100),
                "app-b": Boundary("db", 1, 2, 75, 50),
            },
        )
        self.assertEqual(verified["app-a"]["appToDb"], 100)
        self.assertEqual(verified["app-b"]["dbToApp"], 75)

    def test_verify_multi_rejects_missing_or_extra_session(self):
        with self.assertRaises(ValueError):
            verify_multi(
                1,
                ["app-a", "app-b"],
                {"app-a": Boundary("app", 1, 1, 10, 20)},
                {
                    "app-a": Boundary("db", 1, 1, 20, 10),
                    "app-b": Boundary("db", 1, 1, 20, 10),
                },
            )

    def test_verify_multi_rejects_cross_session_swap(self):
        with self.assertRaises(ValueError):
            verify_multi(
                1,
                ["app-a", "app-b"],
                {
                    "app-a": Boundary("app", 1, 1, 100, 200),
                    "app-b": Boundary("app", 1, 1, 50, 75),
                },
                {
                    "app-a": Boundary("db", 1, 1, 75, 50),
                    "app-b": Boundary("db", 1, 1, 200, 100),
                },
            )

    def test_cross_session_ticket_hijack_rejected(self):
        from multi_relay import MultiRelayHub

        # Fake loopback target standing in for PostgreSQL
        with socket.create_server(("127.0.0.1", 0)) as fake_pg:
            hub = MultiRelayHub(fake_pg.getsockname()[1])
            try:
                ticket_a = secrets.token_hex(32)
                ticket_b = secrets.token_hex(32)
                port = hub.register_ticket("app-a", ticket_a)
                hub.register_ticket("app-b", ticket_b)

                # Attempt to connect as app-a using app-b's ticket
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    sock.sendall(encode_session_handshake("app-a", ticket_b))
                    self.assertEqual(sock.recv(1), b"-")

                # Attempt to connect with unknown session id
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    sock.sendall(encode_session_handshake("app-evil", ticket_a))
                    self.assertEqual(sock.recv(1), b"-")
            finally:
                hub.close()


class TestLockGraphHelpers(unittest.TestCase):
    def _sample_graph(self):
        return {
            "version": 1,
            "trackedPids": [10, 20],
            "sessions": {
                "10": {
                    "pid": 10,
                    "state": "idle in transaction",
                    "waitEventType": "Client",
                    "waitEvent": "ClientRead",
                    "backendXid": "500",
                    "blockingPids": [],
                    "locks": [{"locktype": "transactionid", "mode": "ExclusiveLock", "granted": True}],
                },
                "20": {
                    "pid": 20,
                    "state": "active",
                    "waitEventType": "Lock",
                    "waitEvent": "transactionid",
                    "backendXid": "501",
                    "blockingPids": [10],
                    "locks": [{"locktype": "transactionid", "mode": "ShareLock", "granted": False}],
                },
            },
            "edges": [{"blocker": 10, "waiter": 20}],
            "summary": {"sessionCount": 2, "edgeCount": 1, "blockedPids": [20]},
        }

    def test_wait_edge_verification(self):
        g = self._sample_graph()
        self.assertTrue(has_wait_edge(g, 10, 20))
        self.assertFalse(has_wait_edge(g, 20, 10))
        require_wait_edge(g, 10, 20)
        with self.assertRaises(ValueError):
            require_wait_edge(g, 20, 10)

    def test_compare_lock_graphs_detects_drift(self):
        before = self._sample_graph()
        after = json.loads(json.dumps(before))
        self.assertTrue(compare_lock_graphs(before, after)["match"])

        after["sessions"]["20"]["waitEventType"] = "Client"
        res = compare_lock_graphs(before, after)
        self.assertFalse(res["match"])
        self.assertTrue(any("waitEventType" in m for m in res["mismatches"]))


class TestContentionProbeRealPG(unittest.TestCase):
    def test_threaded_control_server_responsive_and_all_three_endings(self):
        from contention_probe import run_all

        report = run_all()
        self.assertTrue(report["allPassed"])
        by_ending = {s["ending"]: s for s in report["scenarios"]}
        self.assertEqual(by_ending["a-commit-b-commit"]["finalBalance"], 600)
        self.assertEqual(by_ending["a-rollback-b-commit"]["finalBalance"], 700)
        self.assertEqual(by_ending["cancel-b-a-commit"]["finalBalance"], 900)
        for scenario in report["scenarios"]:
            self.assertTrue(scenario["lockGraphPreserved"])
            self.assertTrue(scenario["identitiesPreserved"])
            self.assertEqual(scenario["finalEdgeCount"], 0)


class TestContentionProofRealPG(unittest.TestCase):
    def test_f84_close_joins_the_blocked_waiter(self):
        from contextlib import ExitStack
        from probe import cluster

        with cluster() as (port, params), ExitStack() as stack:
            conn = {key: params[key] for key in ("user", "password", "dbname")}
            db = ContentionGuest("db", port=port, **conn)
            stack.callback(db.close)
            apps = {}
            for sid in ("app-a", "app-b"):
                apps[sid] = ContentionGuest("app", port=port, session_id=sid, **conn)
                stack.callback(apps[sid].close)
            reconnect_multi(db, apps)
            a, b = apps["app-a"], apps["app-b"]
            a.call("debit_sync", 100)
            b.call("debit_async", 300)
            wait_for_wait_edge(db, a.backend_pid, b.backend_pid)
            self.assertTrue(b._query_thread.is_alive())
            b.close()
            self.assertFalse(b._query_thread.is_alive())
            self.assertTrue(b.client.closed)
            self.assertEqual(db.call("balance"), 1000)

    def test_f84_relation_locks_are_local_to_the_observed_database(self):
        import psycopg
        from lock_graph import inspect_extra_writers
        from probe import cluster

        with cluster() as (port, params), psycopg.connect(port=port, **params) as admin:
            admin.execute("CREATE DATABASE fixture")
            with psycopg.connect(port=port, **dict(params, dbname="fixture")) as fixture:
                fixture.execute("CREATE TABLE account(balance int)")
            # A database copied from a template shares the relation OID.
            admin.execute("CREATE DATABASE sibling TEMPLATE fixture")
            with (psycopg.connect(port=port, **dict(params, dbname="fixture")) as observer,
                  psycopg.connect(port=port, **dict(params, dbname="sibling")) as other):
                other.execute("BEGIN")
                other.execute("LOCK TABLE account IN ROW EXCLUSIVE MODE")
                self.assertTrue(inspect_extra_writers(observer, [])["clean"])
                with psycopg.connect(port=port, **dict(params, dbname="fixture")) as local:
                    local.execute("BEGIN")
                    local.execute("LOCK TABLE account IN ROW EXCLUSIVE MODE")
                    proof = inspect_extra_writers(observer, [])
                    self.assertFalse(proof["clean"])
                    self.assertEqual([lock["pid"] for lock in proof["locks"]], [local.info.backend_pid])

    def test_real_pg_proof_accepts_exact_state_and_rejects_invalid_states(self):
        import psycopg
        from probe import cluster

        with cluster() as (port, params):
            conn = {k: v for k, v in params.items() if k in ("user", "password", "dbname")}
            db = ContentionGuest("db", port=port, init_schema=True, **conn)
            app_a = ContentionGuest("app", port=port, session_id="app-a", **conn)
            app_b = ContentionGuest("app", port=port, session_id="app-b", **conn)
            apps = {"app-a": app_a, "app-b": app_b}
            extra = None
            try:
                reconnect_multi(db, apps)
                app_a.call("debit_sync", 100)
                a_before = app_a.call("status")
                b_before = app_b.call("status")
                a_pid, b_pid = a_before["backendPid"], b_before["backendPid"]
                app_b.call("debit_async", 300)
                baseline = capture_delivery_baseline(db, apps)
                wait_for_wait_edge(db, a_pid, b_pid, timeout=5.0)

                proof = require_contention_state(db, apps, baseline=baseline)
                self.assertEqual(proof["blocker"]["backendPid"], a_pid)
                self.assertEqual(proof["waiter"]["backendPid"], b_pid)
                self.assertEqual(proof["blocker"]["xid"], a_before["xid"])
                self.assertEqual(proof["waiter"]["xid"], b_before["xid"])
                self.assertEqual(proof["blocker"]["insideBalance"], 900)
                self.assertEqual(proof["waiter"]["registeredQueryAmount"], 300)
                self.assertEqual(proof["observerBalance"], 1000)
                self.assertEqual(proof["graph"]["edges"], [{"blocker": a_pid, "waiter": b_pid}])
                self.assertEqual(proof["graph"]["summary"]["edgeCount"], 1)
                self.assertTrue(proof["extraWriters"]["clean"])
                self.assertTrue(proof["delivery"]["unchanged"])
                self.assertEqual(proof["delivery"]["marker"]["messageType"], "S")
                self.assertGreater(proof["delivery"]["marker"]["appTxOffset"], 0)

                # Admission closes after the registered updates.
                with self.assertRaises(ValueError):
                    app_a.call("debit_sync", 50)
                with self.assertRaises(ValueError):
                    app_b.call("debit_async", 50)

                # Wrong blocker / changed XID / missing edge are rejected.
                wrong_blocker = db.call(
                    "contention_state", b_pid, a_pid, b_before["xid"], a_before["xid"],
                    proof["waiter"]["registeredQueryHash"],
                )
                self.assertFalse(wrong_blocker["ok"])
                changed_xid = db.call(
                    "contention_state", a_pid, b_pid, "999999", b_before["xid"],
                    proof["waiter"]["registeredQueryHash"],
                )
                self.assertFalse(changed_xid["ok"])
                self.assertTrue(any("XID" in e for e in changed_xid["errors"]))
                missing_edge = db.call(
                    "contention_state", db.observer.info.backend_pid, b_pid,
                    a_before["xid"], b_before["xid"], proof["waiter"]["registeredQueryHash"],
                )
                self.assertFalse(missing_edge["ok"])

                # Missing delivery marker is rejected.
                self.assertFalse(verify_delivery({"marker": None, "sessions": baseline["sessions"]})["ok"])

                # An untracked database client in a transaction is an extra writer.
                extra = psycopg.connect(host="127.0.0.1", port=port, autocommit=True, **conn)
                extra.execute("BEGIN")
                extra.execute("SELECT balance FROM account WHERE id = 1")
                with_extra = prove_contention_state(db, apps, baseline=baseline)
                self.assertFalse(with_extra["ok"])
                self.assertTrue(any("extra database clients" in e for e in with_extra["errors"]))
                extra.execute("ROLLBACK")
                extra.close()
                extra = None

                # Traffic after delivery changes relay counters even when totals stay reciprocal.
                app_a.call("inspect")
                later = prove_contention_state(db, apps, baseline=baseline)
                self.assertFalse(later["ok"])
                self.assertTrue(any("traffic after delivery" in e for e in later["errors"]))

                # Resolve so the cluster stops cleanly; the wait edge disappears.
                db.call("cancel_backend", b_pid)
                app_b.call("wait_query", 5.0)
                gone = db.call(
                    "contention_state", a_pid, b_pid, a_before["xid"], b_before["xid"],
                    proof["waiter"]["registeredQueryHash"],
                )
                self.assertFalse(gone["ok"])
                self.assertTrue(any("edges" in e or "waiter" in e for e in gone["errors"]))
            finally:
                if extra is not None:
                    try:
                        extra.close()
                    except Exception:
                        pass
                for guest in (app_b, app_a, db):
                    guest.close()


if __name__ == "__main__":
    unittest.main()
