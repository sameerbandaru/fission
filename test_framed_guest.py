"""F87: Framed transport and guest integration tests."""
import json
import socket
import threading
import time
import unittest

from framed_relay import (
    KIND_ACK,
    KIND_DATA,
    KIND_RESUME,
    BackpressureError,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    perform_resume_handshake,
    read_frame,
)
from framed_transport import FramedSide
from probe import cluster
from contention_guest import (
    ContentionGuest,
    reconnect_multi,
    wait_for_wait_edge,
)


def _tcp_pair():
    with socket.create_server(("127.0.0.1", 0)) as srv:
        a = socket.create_connection(srv.getsockname(), timeout=5)
        b, _ = srv.accept()
        a.settimeout(5)
        b.settimeout(5)
        return a, b


class TestFramedTransportPrimitives(unittest.TestCase):
    def test_backpressure_bounds_frames_and_bytes(self):
        ep = FramedChannelEndpoint("app", max_inflight=2, max_frame_bytes=8, max_inflight_bytes=12)
        ep.enqueue_data(b"12345678")
        with self.assertRaises(BackpressureError):
            ep.enqueue_data(b"123456789")
        ep.enqueue_data(b"1234")
        with self.assertRaises(BackpressureError):
            ep.enqueue_data(b"1")
        with self.assertRaises(BackpressureError):
            FramedChannelEndpoint("app", max_inflight=5, max_frame_bytes=4, max_inflight_bytes=4).enqueue_data(b"12345")

    def test_bad_ack_and_replay_bounds_are_rejected(self):
        ep = FramedChannelEndpoint("app", max_inflight=4, epoch=1)
        ep.enqueue_data(b"a")
        ep.enqueue_data(b"b")
        with self.assertRaises(ProtocolError):
            ep.receive_frame(Frame(kind=KIND_ACK, epoch=1, seq=3))
        ep.receive_frame(Frame(kind=KIND_ACK, epoch=1, seq=1))
        with self.assertRaises(ProtocolError):
            ep.receive_frame(Frame(kind=KIND_ACK, epoch=1, seq=0))
        with self.assertRaises(ProtocolError):
            ep.frames_to_retransmit(3)
        with self.assertRaises(ProtocolError):
            ep.frames_to_retransmit(-1)
        with self.assertRaises(ProtocolError):
            ep.frames_to_retransmit(0)

    def test_duplicate_suppression_and_staged_restore(self):
        sender = FramedChannelEndpoint("db", max_inflight=4, epoch=2)
        receiver = FramedChannelEndpoint("app", max_inflight=4, epoch=2)
        frame = sender.enqueue_data(b"ready")
        staged = receiver.stage_frame(frame)
        self.assertEqual(staged.seq, 1)
        state = receiver.checkpoint()
        restored = FramedChannelEndpoint("app", max_inflight=4, epoch=2)
        restored.restore_from_state(type(state).from_dict(state.to_dict()))
        self.assertIsNotNone(restored.staged_frame())
        payload, ack = restored.release_staged()
        self.assertEqual(payload, b"ready")
        self.assertEqual(ack.seq, 1)
        dup_payload, dup_ack = restored.receive_frame(frame)
        self.assertIsNone(dup_payload)
        self.assertEqual(dup_ack.seq, 1)
        self.assertEqual(restored.duplicates_suppressed, 1)

    def test_resume_handshake_finishes_before_replay_data(self):
        app = FramedChannelEndpoint("app", max_inflight=8, epoch=3)
        db = FramedChannelEndpoint("db", max_inflight=8, epoch=3)
        a1 = app.enqueue_data(b"a1")
        d1 = db.enqueue_data(b"d1")
        # Both sides delivered and ACKed seq 1 in each direction.
        self.assertEqual(db.receive_frame(a1)[0], b"a1")
        self.assertEqual(app.receive_frame(d1)[0], b"d1")
        app.receive_frame(Frame(kind=KIND_ACK, epoch=3, seq=1))
        db.receive_frame(Frame(kind=KIND_ACK, epoch=3, seq=1))
        app.enqueue_data(b"a2")
        db.enqueue_data(b"d2")
        a_sock, b_sock = _tcp_pair()
        results = {}
        errors = []

        def run(role, ep, sock):
            try:
                results[role] = perform_resume_handshake(role, sock, ep)
            except Exception as exc:
                errors.append((role, exc))

        try:
            ta = threading.Thread(target=run, args=("app", app, a_sock))
            tb = threading.Thread(target=run, args=("db", db, b_sock))
            ta.start(); tb.start(); ta.join(5); tb.join(5)
            self.assertFalse(errors, errors)
            self.assertEqual(results["app"]["replayed"], [2])
            self.assertEqual(results["db"]["replayed"], [2])
            # Both sides can now read the peer's replayed DATA frames.
            got_db = Frame(kind=KIND_DATA, epoch=3, seq=2, payload=b"a2")
            got_app = Frame(kind=KIND_DATA, epoch=3, seq=2, payload=b"d2")
            self.assertEqual(app.receive_frame(Frame(kind=KIND_DATA, epoch=3, seq=2, payload=b"d2"))[0], b"d2")
            self.assertEqual(db.receive_frame(Frame(kind=KIND_DATA, epoch=3, seq=2, payload=b"a2"))[0], b"a2")
        finally:
            a_sock.close(); b_sock.close()

    def test_backend_message_splitter_handles_segmented_and_combined_reads(self):
        local_a, local_b = socket.socketpair()
        side = FramedSide("db", local_a)
        # RowDescription 'T' (length 4 => total 5), DataRow 'D' (length 4 => 5), ReadyForQuery 'Z'(T)
        msg_t = b"T" + (4).to_bytes(4, "big")
        msg_d = b"D" + (4).to_bytes(4, "big")
        msg_z = b"Z" + (5).to_bytes(4, "big") + b"T"
        combined = msg_t + msg_d + msg_z
        out = []
        for chunk in (combined[:3], combined[3:7], combined[7:12], combined[12:]):
            out.extend(side._split_backend(chunk))
        self.assertEqual(out, [msg_t, msg_d, msg_z])
        side.local.close()
        local_b.close()

    def test_quiesce_stops_worker_and_reports_receipt(self):
        local_a, local_b = socket.socketpair()
        link_a, link_b = socket.socketpair()
        side = FramedSide("app", local_a)
        try:
            side.attach(link_a)
            self.assertTrue(side.status()["workerAlive"])
            result = side.quiesce()
            self.assertTrue(result["stopped"])
            self.assertTrue(result["localQuiet"])
            self.assertFalse(result["workerAlive"])
            self.assertEqual(result["receipt"]["phase"], "open")
        finally:
            side.close(); local_b.close(); link_a.close(); link_b.close()


    def test_seal_fails_closed_on_unread_link_and_socket_error(self):
        local_a, local_b = socket.socketpair()
        link_a, link_b = socket.socketpair()
        side = FramedSide("app", local_a)
        try:
            side.phase = "armed"
            side.epoch = 1
            side.last_epoch = 1
            side.link = link_a
            link_b.sendall(b"pending")
            with self.assertRaises(RuntimeError):
                side.seal(1)
            self.assertEqual(side.phase, "failed")
            self.assertIn("unread", str(side.error))
        finally:
            side.close(); local_b.close(); link_b.close()
        local_a, local_b = socket.socketpair()
        side = FramedSide("app", local_a)
        closed = socket.socket()
        closed.close()
        try:
            side.phase = "armed"
            side.epoch = 1
            side.last_epoch = 1
            side.link = closed
            with self.assertRaises(RuntimeError):
                side.seal(1)
            self.assertEqual(side.phase, "failed")
            self.assertIn("state check failed", str(side.error))
        finally:
            side.close(); local_b.close()

    def test_release_held_local_write_failure_keeps_staged_state_and_fails_closed(self):
        local_a, local_b = socket.socketpair()
        link_a, link_b = socket.socketpair()
        side = FramedSide("app", local_a, gate=True)
        try:
            side.attach(link_a)
            side.arm_hold()
            frame = Frame(kind=KIND_DATA, epoch=1, seq=1, payload=b"Z\x00\x00\x00\x05T")
            link_b.sendall(frame.encode())
            self.assertIsNotNone(side.wait_held(3.0))
            self.assertTrue(side._stop_worker(close_link=False))
            local_a.close()
            with self.assertRaises(RuntimeError):
                side.release_held()
            self.assertEqual(side.phase, "failed")
            self.assertIsNotNone(side.ep.staged_frame())
            self.assertEqual(side.release_count, 0)
            self.assertEqual(side.bytes_to_local, 0)
        finally:
            side.close(); local_b.close(); link_b.close()

    def test_release_held_ack_failure_counts_delivery_once_and_fails_closed(self):
        class FailingLink:
            def sendall(self, data):
                raise OSError("link down")
            def close(self):
                pass

        local_a, local_b = socket.socketpair()
        side = FramedSide("app", local_a, gate=True)
        try:
            side.phase = "open"
            side.generation = 1
            side.ep.next_generation()
            frame = Frame(kind=KIND_DATA, epoch=1, seq=1, payload=b"Z\x00\x00\x00\x05T")
            side.ep.stage_frame(frame)
            side.link = FailingLink()
            with self.assertRaises(RuntimeError):
                side.release_held()
            self.assertEqual(side.phase, "failed")
            self.assertIsNone(side.ep.staged_frame())
            self.assertEqual(side.release_count, 1)
            self.assertEqual(side.released_ready_t, 1)
            self.assertEqual(local_b.recv(6), b"Z\x00\x00\x00\x05T")
            with self.assertRaises(ProtocolError):
                side.release_held()
        finally:
            side.close(); local_b.close()

    def test_pump_local_write_failure_does_not_advance_delivery_state(self):
        class FailingLocal:
            def __init__(self, sock):
                self.sock = sock
            def fileno(self):
                return self.sock.fileno()
            def recv(self, n):
                return self.sock.recv(n)
            def sendall(self, data):
                raise OSError("local write failed")
            def settimeout(self, t):
                return self.sock.settimeout(t)
            def close(self):
                return self.sock.close()

        local_a, local_b = socket.socketpair()
        link_a, link_b = socket.socketpair()
        side = FramedSide("app", FailingLocal(local_a))
        try:
            side.attach(link_a)
            frame = Frame(kind=KIND_DATA, epoch=1, seq=1, payload=b"Z\x00\x00\x00\x05T")
            link_b.sendall(frame.encode())
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline and side.phase != "failed":
                time.sleep(0.01)
            self.assertEqual(side.phase, "failed")
            self.assertIn("local write failed", str(side.error))
            self.assertEqual(side.ep.receipt_state()["receivedOffset"], 0)
            self.assertEqual(side.ep.delivered_messages(), [])
        finally:
            side.close(); local_b.close(); link_b.close()

    def test_resume_handshake_rejects_wrong_role_generation_and_session(self):
        for payload in (
            {"role": "app", "generation": 1, "sessionId": "app-a"},
            {"role": "db", "generation": 2, "sessionId": "app-a"},
            {"role": "db", "generation": 1, "sessionId": "app-b"},
            {"role": "db", "generation": 1, "sessionId": None},
            {"role": "db", "generation": 1},
        ):
            a, b = _tcp_pair()
            ep = FramedChannelEndpoint("app", max_inflight=4, epoch=3)
            ep.next_generation()
            errors = []

            def peer():
                try:
                    read_frame(b)  # app RESUME
                    b.sendall(Frame(kind=KIND_RESUME, epoch=3, seq=0,
                                    payload=json.dumps(payload).encode()).encode())
                except Exception as exc:
                    errors.append(exc)

            t = threading.Thread(target=peer)
            t.start()
            try:
                with self.assertRaises(ProtocolError):
                    perform_resume_handshake("app", a, ep, session_id="app-a")
            finally:
                t.join(3)
                a.close(); b.close()


class TestFramedGuestRealPG(unittest.TestCase):
    def test_two_framed_sessions_hold_release_and_seal(self):
        with cluster() as (port, params):
            conn = {k: v for k, v in params.items() if k in ("user", "password", "dbname")}
            db = ContentionGuest("db", port=port, init_schema=True, transport="framed", **conn)
            a = ContentionGuest("app", port=port, session_id="app-a", transport="framed", **conn)
            b = ContentionGuest("app", port=port, session_id="app-b", transport="framed", **conn)
            apps = {"app-a": a, "app-b": b}
            try:
                reconnect_multi(db, apps)
                for sid, guest in apps.items():
                    st = guest.call("status")
                    self.assertEqual(st["relay"]["phase"], "open")
                    self.assertEqual(st["relay"]["generation"], 1)
                self.assertEqual(db.call("balance"), 1000)
                debit = a.call("debit_sync", 100)
                self.assertEqual(debit["balance"], 900)
                a_before = a.call("status")
                b_before = b.call("status")
                a_pid, b_pid = a_before["backendPid"], b_before["backendPid"]

                a.call("arm_hold")
                a.call("read_async")
                staged = a.call("wait_held", 5.0)
                self.assertIsNotNone(staged)
                self.assertEqual(staged["length"], 6)
                self.assertEqual(a.call("status")["queryState"], "running")
                row = db.observer.execute(
                    "SELECT state, backend_xid::text FROM pg_stat_activity WHERE pid=%s", (a_pid,)
                ).fetchone()
                self.assertEqual(row[0], "idle in transaction")
                self.assertEqual(row[1], a_before["xid"])

                b.call("debit_async", 300)
                wait_for_wait_edge(db, a_pid, b_pid, timeout=5.0)
                self.assertEqual(b.call("wait_query", 0.0)["state"], "running")
                self.assertEqual(db.call("balance"), 1000)

                a_rec = a.call("framed_receipts")
                b_rec = b.call("framed_receipts")
                db_recs = db.call("framed_receipts")
                self.assertEqual(a_rec["staged"]["seq"], staged["seq"])
                held = [f for f in db_recs["app-a"]["undelivered"] if f["seq"] == staged["seq"]]
                self.assertEqual(len(held), 1)
                self.assertEqual(held[0]["digest"], staged["digest"])
                self.assertEqual(db_recs["app-a"]["sentOffset"], a_rec["receivedOffset"] + 1)
                for sid in ("app-a", "app-b"):
                    app_rec = apps[sid].call("framed_receipts")
                    db_rec = db_recs[sid]
                    if sid == "app-b":
                        self.assertEqual(app_rec["sentOffset"], app_rec["ackedOffset"])
                        self.assertEqual(app_rec["sentOffset"], db_rec["receivedOffset"])
                        self.assertEqual(db_rec["sentOffset"], db_rec["ackedOffset"])
                        self.assertEqual(db_rec["sentOffset"], app_rec["receivedOffset"])

                released = a.call("release_held")
                self.assertEqual(released["bytes"], 6)
                self.assertEqual(released["seq"], staged["seq"])
                with self.assertRaises(ValueError):
                    a.call("release_held")
                done = a.call("wait_query", 5.0)
                self.assertEqual(done["state"], "done")
                self.assertEqual(done["result"], 900)
                self.assertEqual(b.call("wait_query", 0.0)["state"], "running")
                wait_for_wait_edge(db, a_pid, b_pid, timeout=2.0)
                self.assertEqual(db.call("balance"), 1000)

                # Cancel the waiter, then arm and seal all four framed endpoints.
                self.assertTrue(db.call("cancel_backend", b_pid))
                self.assertEqual(b.call("wait_query", 5.0)["state"], "cancelled")
                for _ in range(200):
                    aligned = True
                    db_recs = db.call("framed_receipts")
                    for sid in ("app-a", "app-b"):
                        app_rec = apps[sid].call("framed_receipts")
                        db_rec = db_recs[sid]
                        if not (app_rec["ackedOffset"] == app_rec["sentOffset"] == db_rec["receivedOffset"] and
                                db_rec["ackedOffset"] == db_rec["sentOffset"] == app_rec["receivedOffset"]):
                            aligned = False
                    if aligned:
                        break
                    import time
                    time.sleep(0.01)
                self.assertTrue(aligned)
                gens = {sid: apps[sid].call("status")["relay"]["generation"] for sid in ("app-a", "app-b")}
                for sid in ("app-a", "app-b"):
                    app_ack = apps[sid].call("arm", 1, gens[sid])
                    db_ack = db.call("arm_session", sid, 1, gens[sid])
                    self.assertEqual(app_ack["phase"], "armed")
                    self.assertEqual(db_ack["phase"], "armed")
                receipts = {}
                for sid in ("app-a", "app-b"):
                    receipts[sid] = {
                        "app": apps[sid].call("seal", 1),
                        "db": db.call("seal_session", sid, 1),
                    }
                for sid in ("app-a", "app-b"):
                    app_r, db_r = receipts[sid]["app"], receipts[sid]["db"]
                    self.assertEqual(app_r["role"], "app")
                    self.assertEqual(db_r["role"], "db")
                    self.assertEqual(app_r["epoch"], 1)
                    self.assertEqual(db_r["epoch"], 1)
                    self.assertEqual(app_r["generation"], db_r["generation"])
                    self.assertEqual(app_r["sentOffset"], db_r["receivedOffset"])
                    self.assertEqual(app_r["ackedOffset"], app_r["sentOffset"])
                    self.assertEqual(db_r["sentOffset"], app_r["receivedOffset"])
                    self.assertEqual(db_r["ackedOffset"], db_r["sentOffset"])
            finally:
                for guest in (b, a, db):
                    guest.close()


if __name__ == "__main__":
    unittest.main()
