"""Unit tests for the guarded relay protocol. No external services."""
import socket
import threading
import time
import unittest
from dataclasses import asdict, fields

from relay import Boundary, Relay, verify


def wait_for(predicate, timeout=2.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def recv_exact(sock, size, timeout=2.0):
    sock.settimeout(timeout)
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("unexpected EOF")
        data.extend(chunk)
    return bytes(data)


class RelayTestCase(unittest.TestCase):
    def setUp(self):
        self.sockets = []

    def tearDown(self):
        for sock in reversed(self.sockets):
            try:
                sock.close()
            except OSError:
                pass

    def sockpair(self):
        left, right = socket.socketpair()
        self.sockets.extend((left, right))
        return left, right

    def make_relay(self, role, *, timeout=5):
        local, peer = self.sockpair()
        return Relay(local, role, timeout=timeout), peer

    def make_pair(self, *, timeout=5):
        app, app_peer = self.make_relay("app", timeout=timeout)
        db, db_peer = self.make_relay("db", timeout=timeout)
        link_app, link_db = self.sockpair()
        app.attach(link_app)
        db.attach(link_db)
        return app, app_peer, db, db_peer

    def exchange(self, app_peer, db_peer, app_payload, db_payload):
        app_peer.sendall(app_payload)
        self.assertEqual(recv_exact(db_peer, len(app_payload)), app_payload)
        db_peer.sendall(db_payload)
        self.assertEqual(recv_exact(app_peer, len(db_payload)), db_payload)

    def wait_counts(self, app, db, app_sent, app_received):
        self.assertTrue(
            wait_for(
                lambda: app.sent == app_sent
                and app.received == app_received
                and db.sent == app_received
                and db.received == app_sent
            ),
            f"counters app={app.sent}/{app.received} db={db.sent}/{db.received}",
        )


class StatusAndRoleTests(RelayTestCase):
    def test_status_transitions_and_exact_keys(self):
        relay, _ = self.make_relay("app")
        self.assertEqual(
            relay.status(),
            {"role": "app", "phase": "idle", "epoch": 0, "generation": 0},
        )
        self.assertIsNone(relay.worker)

        link, _ = self.sockpair()
        relay.attach(link)
        self.assertEqual(
            relay.status(),
            {"role": "app", "phase": "open", "epoch": 0, "generation": 1},
        )
        self.assertTrue(relay.worker)

        relay.arm(1, 1, "db")
        state = relay.status()
        self.assertEqual(
            state,
            {"role": "app", "phase": "armed", "epoch": 1, "generation": 1},
        )
        self.assertEqual(set(state), {"role", "phase", "epoch", "generation"})
        self.assertIs(type(state["epoch"]), int)
        self.assertIs(type(state["generation"]), int)

        relay.disarm(1)
        self.assertEqual(
            relay.status(),
            {"role": "app", "phase": "open", "epoch": 0, "generation": 1},
        )

    def test_role_validation(self):
        local, _ = self.sockpair()
        for role in ("", "APP", "client", None, 1):
            with self.subTest(role=role):
                with self.assertRaises(ValueError):
                    Relay(local, role)
        self.assertEqual(Relay(local, "app").status()["role"], "app")
        self.assertEqual(Relay(local, "db").status()["role"], "db")

    def test_attach_increments_generation_and_is_rejected_while_active(self):
        app, app_peer, db, db_peer = self.make_pair()
        self.assertEqual(app.status()["generation"], 1)
        self.assertEqual(db.status()["generation"], 1)

        with self.assertRaises(RuntimeError):
            app.attach(self.sockpair()[0])

        app.arm(1, 1, "db")
        with self.assertRaises(RuntimeError):
            app.attach(self.sockpair()[0])
        app.disarm(1)


class CaptureCycleTests(RelayTestCase):
    def test_two_capture_cycles_across_generations(self):
        app, app_peer, db, db_peer = self.make_pair()
        cycles = [
            (1, 11, b"first request", b"first reply"),
            (2, 12, b"second request", b"second reply"),
        ]
        for index, (generation, epoch, app_payload, db_payload) in enumerate(cycles):
            with self.subTest(generation=generation, epoch=epoch):
                self.assertEqual(app.status()["generation"], generation)
                self.assertEqual(db.status()["generation"], generation)
                self.assertEqual(app.status()["phase"], "open")
                self.assertEqual(app.status()["epoch"], 0)
                self.assertEqual((app.sent, app.received), (0, 0))
                self.assertEqual((db.sent, db.received), (0, 0))

                self.exchange(app_peer, db_peer, app_payload, db_payload)
                self.wait_counts(app, db, len(app_payload), len(db_payload))

                app.arm(epoch, generation, "db")
                db.arm(epoch, generation, "app")
                self.assertEqual(app.status()["phase"], "armed")
                self.assertEqual(db.status()["phase"], "armed")

                left = app.seal(epoch)
                right = db.seal(epoch)
                verify(epoch, left, right)
                self.assertEqual(
                    left,
                    Boundary("app", epoch, generation, len(app_payload), len(db_payload)),
                )
                self.assertEqual(
                    right,
                    Boundary("db", epoch, generation, len(db_payload), len(app_payload)),
                )
                self.assertEqual(app.status()["phase"], "sealed")
                self.assertEqual(app.status()["epoch"], epoch)
                self.assertEqual(db.status()["phase"], "sealed")
                self.assertEqual(db.status()["epoch"], epoch)
                self.assertIsNone(app.worker)
                self.assertIsNone(db.worker)

                if index + 1 < len(cycles):
                    link_app, link_db = self.sockpair()
                    app.attach(link_app)
                    db.attach(link_db)
                    self.assertEqual(app.status()["generation"], generation + 1)
                    self.assertEqual(db.status()["generation"], generation + 1)

    def test_partial_seal_from_another_thread(self):
        app, app_peer, db, db_peer = self.make_pair()
        self.exchange(app_peer, db_peer, b"query", b"result")
        self.wait_counts(app, db, 5, 6)
        app.arm(1, 1, "db")
        db.arm(1, 1, "app")

        started = threading.Event()
        outcome = {}

        def seal_app():
            started.set()
            try:
                outcome["boundary"] = app.seal(1)
            except Exception as exc:  # pragma: no cover - asserted below
                outcome["error"] = exc

        thread = threading.Thread(target=seal_app)
        thread.start()
        self.assertTrue(started.wait(1))
        self.assertTrue(
            wait_for(lambda: app.status()["phase"] == "sealed", timeout=5),
            f"app phase={app.status()['phase']}",
        )
        self.assertEqual(db.status()["phase"], "armed")
        self.assertNotIn("error", outcome)
        self.assertEqual(app.status()["phase"], "sealed")

        right = db.seal(1)
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", outcome)
        verify(1, outcome["boundary"], right)
        self.assertEqual(app.status()["phase"], "sealed")
        self.assertEqual(db.status()["phase"], "sealed")

    def test_db_can_seal_first(self):
        app, app_peer, db, db_peer = self.make_pair()
        self.exchange(app_peer, db_peer, b"ping", b"pong")
        self.wait_counts(app, db, 4, 4)
        app.arm(1, 1, "db")
        db.arm(1, 1, "app")
        right = db.seal(1)
        self.assertEqual(app.status()["phase"], "armed")
        left = app.seal(1)
        verify(1, left, right)
        self.assertEqual(left, Boundary("app", 1, 1, 4, 4))
        self.assertEqual(right, Boundary("db", 1, 1, 4, 4))

    def test_epochs_are_monotonic_across_generations(self):
        app, app_peer, db, db_peer = self.make_pair()
        self.exchange(app_peer, db_peer, b"one", b"two")
        self.wait_counts(app, db, 3, 3)
        app.arm(5, 1, "db")
        db.arm(5, 1, "app")
        verify(5, app.seal(5), db.seal(5))

        link_app, link_db = self.sockpair()
        app.attach(link_app)
        db.attach(link_db)
        self.exchange(app_peer, db_peer, b"three", b"four")
        self.wait_counts(app, db, 5, 4)
        with self.assertRaises(ValueError):
            app.arm(5, 2, "db")
        with self.assertRaises(ValueError):
            app.arm(4, 2, "db")
        app.arm(6, 2, "db")
        db.arm(6, 2, "app")
        verify(6, app.seal(6), db.seal(6))


class FailureTests(RelayTestCase):
    def test_unarmed_link_eof_fails_safely(self):
        relay, _ = self.make_relay("app")
        link, link_peer = self.sockpair()
        relay.attach(link)
        link_peer.close()
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        self.assertEqual(relay.status()["epoch"], 0)
        with self.assertRaises(ValueError):
            relay.arm(1, 1, "db")
        with self.assertRaises(EOFError):
            relay.seal(1)
        with self.assertRaises(RuntimeError):
            relay.attach(self.sockpair()[0])
        self.assertEqual(relay.status()["phase"], "failed")

    def test_unarmed_local_eof_fails(self):
        relay, client = self.make_relay("app")
        link, _ = self.sockpair()
        relay.attach(link)
        client.close()
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        with self.assertRaises(EOFError):
            relay.seal(1)
        with self.assertRaises(ValueError):
            relay.arm(1, 1, "db")

    def test_local_traffic_after_arm_fails_without_forwarding(self):
        relay, client = self.make_relay("app")
        link, link_peer = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        client.sendall(b"late")
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        self.assertEqual(relay.status()["epoch"], 0)
        link_peer.settimeout(0.1)
        self.assertEqual(link_peer.recv(1), b"")
        with self.assertRaises(RuntimeError):
            relay.seal(1)

    def test_link_traffic_after_arm_fails(self):
        relay, _ = self.make_relay("app")
        link, link_peer = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        link_peer.sendall(b"late")
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        with self.assertRaises(RuntimeError):
            relay.seal(1)

    def test_local_eof_after_arm_fails(self):
        relay, client = self.make_relay("app")
        link, _ = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        client.close()
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        with self.assertRaises(EOFError):
            relay.seal(1)

    def test_failed_barrier_never_reports_boundary(self):
        relay, client = self.make_relay("app")
        link, _ = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        client.sendall(b"x")
        self.assertTrue(wait_for(lambda: relay.status()["phase"] == "failed"))
        with self.assertRaises(Exception):
            relay.seal(1)
        self.assertEqual(relay.status()["phase"], "failed")
        with self.assertRaises(ValueError):
            relay.arm(2, 1, "db")


class GuardTests(RelayTestCase):
    def test_arm_validation_rejects_wrong_peer_generation_and_epoch(self):
        relay, _ = self.make_relay("app")
        link, _ = self.sockpair()
        relay.attach(link)
        cases = [
            (1, 1, "app"),
            (1, 1, "bogus"),
            (1, 1, None),
            (1, 1, 1),
            (1, 2, "db"),
            (1, 0, "db"),
            (0, 1, "db"),
            (True, 1, "db"),
            (1, True, "db"),
        ]
        for epoch, generation, peer in cases:
            with self.subTest(epoch=epoch, generation=generation, peer=peer):
                with self.assertRaises(ValueError):
                    relay.arm(epoch, generation, peer)
        self.assertEqual(relay.status()["phase"], "open")
        relay.arm(1, 1, "db")
        self.assertEqual(relay.status()["phase"], "armed")

    def test_db_role_requires_app_peer(self):
        relay, _ = self.make_relay("db")
        link, _ = self.sockpair()
        relay.attach(link)
        with self.assertRaises(ValueError):
            relay.arm(1, 1, "db")
        relay.arm(1, 1, "app")
        self.assertEqual(relay.status()["phase"], "armed")

    def test_disarm_returns_open_and_keeps_epoch_consumed(self):
        relay, client = self.make_relay("app")
        link, link_peer = self.sockpair()
        relay.attach(link)
        with self.assertRaises(ValueError):
            relay.disarm(1)
        relay.arm(1, 1, "db")
        with self.assertRaises(ValueError):
            relay.disarm(2)
        with self.assertRaises(ValueError):
            relay.disarm(True)
        relay.disarm(1)
        self.assertEqual(
            relay.status(),
            {"role": "app", "phase": "open", "epoch": 0, "generation": 1},
        )
        client.sendall(b"after-disarm")
        self.assertEqual(recv_exact(link_peer, 12), b"after-disarm")
        with self.assertRaises(ValueError):
            relay.arm(1, 1, "db")
        relay.arm(2, 1, "db")
        self.assertEqual(relay.status()["phase"], "armed")

    def test_arm_rejects_pending_local_bytes(self):
        relay, client = self.make_relay("app")
        link, link_peer = self.sockpair()
        relay.attach(link)
        with relay._lock:
            client.sendall(b"pending")
            time.sleep(0.02)
            with self.assertRaises(ValueError):
                relay.arm(1, 1, "db")
        self.assertEqual(relay.status()["phase"], "open")
        self.assertEqual(recv_exact(link_peer, 7), b"pending")
        self.assertTrue(wait_for(lambda: relay.sent == 7))
        relay.arm(1, 1, "db")
        self.assertEqual(relay.status()["phase"], "armed")

    def test_seal_rejects_pending_local_bytes(self):
        relay, client = self.make_relay("app")
        link, _ = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        with relay._lock:
            client.sendall(b"pending")
            time.sleep(0.02)
            with self.assertRaises(RuntimeError):
                relay.seal(1)
        self.assertEqual(relay.status()["phase"], "failed")

    def test_seal_preconditions(self):
        relay, _ = self.make_relay("app")
        with self.assertRaises(ValueError):
            relay.seal(1)
        link, _ = self.sockpair()
        relay.attach(link)
        with self.assertRaises(ValueError):
            relay.seal(1)
        relay.arm(1, 1, "db")
        for epoch in (2, 0, True, "1"):
            with self.subTest(epoch=epoch):
                with self.assertRaises(ValueError):
                    relay.seal(epoch)
        self.assertEqual(relay.status()["phase"], "armed")

    def test_double_seal_rejected(self):
        app, app_peer, db, db_peer = self.make_pair()
        self.exchange(app_peer, db_peer, b"a", b"b")
        self.wait_counts(app, db, 1, 1)
        app.arm(1, 1, "db")
        db.arm(1, 1, "app")
        verify(1, app.seal(1), db.seal(1))
        with self.assertRaises(ValueError):
            app.seal(1)
        with self.assertRaises(ValueError):
            db.seal(1)
        self.assertEqual(app.status()["phase"], "sealed")

    def test_seal_timeout_marks_failed(self):
        relay, _ = self.make_relay("app", timeout=0.3)
        link, _ = self.sockpair()
        relay.attach(link)
        relay.arm(1, 1, "db")
        start = time.monotonic()
        with self.assertRaises(TimeoutError):
            relay.seal(1)
        self.assertGreaterEqual(time.monotonic() - start, 0.25)
        self.assertEqual(relay.status()["phase"], "failed")
        self.assertEqual(relay.status()["epoch"], 0)
        with self.assertRaises(TimeoutError):
            relay.seal(1)
        with self.assertRaises(ValueError):
            relay.arm(2, 1, "db")
        with self.assertRaises(RuntimeError):
            relay.attach(self.sockpair()[0])


class VerifyTests(unittest.TestCase):
    def test_boundary_field_order_and_round_trip(self):
        self.assertEqual(
            [field.name for field in fields(Boundary)],
            ["role", "epoch", "generation", "sent", "received"],
        )
        boundary = Boundary("app", 1, 1, 10, 20)
        self.assertEqual(Boundary(**asdict(boundary)), boundary)
        self.assertEqual(
            asdict(boundary),
            {"role": "app", "epoch": 1, "generation": 1, "sent": 10, "received": 20},
        )

    def test_verify_accepts_reciprocal_receipts(self):
        app = Boundary("app", 1, 1, 10, 20)
        db = Boundary("db", 1, 1, 20, 10)
        self.assertIsNone(verify(1, app, db))

    def test_verify_rejects_invalid_receipts(self):
        app = Boundary("app", 1, 1, 10, 20)
        db = Boundary("db", 1, 1, 20, 10)
        cases = [
            ("missing app", (1, None, db)),
            ("missing db", (1, app, None)),
            ("swapped", (1, db, app)),
            ("both db", (1, Boundary("db", 1, 1, 10, 20), db)),
            ("both app", (1, app, Boundary("app", 1, 1, 20, 10))),
            ("unknown role", (1, Boundary("x", 1, 1, 10, 20), db)),
            ("epoch argument", (2, app, db)),
            ("epoch app", (1, Boundary("app", 2, 1, 10, 20), db)),
            ("epoch db", (1, app, Boundary("db", 2, 1, 20, 10))),
            ("generation mismatch", (1, app, Boundary("db", 1, 2, 20, 10))),
            ("generation zero", (1, Boundary("app", 1, 0, 10, 20),
                                 Boundary("db", 1, 0, 20, 10))),
            ("generation bool", (1, Boundary("app", 1, True, 10, 20),
                                 Boundary("db", 1, True, 20, 10))),
            ("non reciprocal", (1, app, Boundary("db", 1, 1, 20, 11))),
            ("zero sent", (1, Boundary("app", 1, 1, 0, 20),
                           Boundary("db", 1, 1, 20, 0))),
            ("zero received", (1, Boundary("app", 1, 1, 10, 0),
                               Boundary("db", 1, 1, 0, 10))),
            ("negative", (1, Boundary("app", 1, 1, -1, 20),
                          Boundary("db", 1, 1, 20, -1))),
            ("bool sent", (1, Boundary("app", 1, 1, True, 20),
                           Boundary("db", 1, 1, 20, True))),
            ("bool received", (1, Boundary("app", 1, 1, 10, False),
                               Boundary("db", 1, 1, False, 10))),
            ("bool epoch arg", (True, app, db)),
            ("zero epoch arg", (0, app, db)),
            ("string counter", (1, Boundary("app", 1, 1, "10", 20),
                                Boundary("db", 1, 1, 20, "10"))),
        ]
        for label, args in cases:
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    verify(*args)


if __name__ == "__main__":
    unittest.main()
