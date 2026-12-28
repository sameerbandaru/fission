"""Unit and real-PostgreSQL tests for F39-F44 (multi-relay, lock graph, contention guest)."""
import json
import secrets
import socket
import threading
import unittest

from contention_guest import ContentionGuest, make_control_server
from lock_graph import compare_lock_graphs, has_wait_edge, require_wait_edge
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


if __name__ == "__main__":
    unittest.main()
