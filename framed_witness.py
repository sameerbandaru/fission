"""F86: Local real-PostgreSQL held-frame witness.

One registered read on app-a produces a genuine ReadyForQuery(T) frame. The
app-a relay stages that complete frame before delivery and before ACK while
app-b is blocked on app-a's row lock. Release delivers exactly one result.
"""
import hashlib
import secrets
import select
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg

from framed_relay import (
    KIND_ACK,
    KIND_DATA,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    read_frame,
)

HOME = "127.0.0.1"
POLL = 0.01


def _is_ready_t(payload: bytes) -> bool:
    return (len(payload) == 6 and payload[0] == ord("Z") and
            int.from_bytes(payload[1:5], "big") == 5 and payload[5] == ord("T"))


def _is_ready_any(payload: bytes) -> bool:
    return (len(payload) == 6 and payload[0] == ord("Z") and
            int.from_bytes(payload[1:5], "big") == 5)


class ProxySide:
    def __init__(self, role, local, link, *, gate=False):
        self.role = role
        self.local = local
        self.link = link
        self.ep = FramedChannelEndpoint(role, max_inflight=512, epoch=1)
        self.ep.next_generation()
        self._net_lock = threading.RLock()
        self._stop = threading.Event()
        self._thread = None
        self.error = None
        self.gate = gate
        self._hold_armed = False
        self._held_event = threading.Event()
        self.release_count = 0
        self.released_ready_t = 0
        self.delivered_ready_t = 0
        self._fe_watch = False
        self._fe_buf = bytearray()
        self._delivery_event = threading.Event()
        self.delivery_marker = None
        self._be_buf = bytearray()

    def start(self):
        self._thread = threading.Thread(target=self._pump, daemon=True)
        self._thread.start()

    def close(self):
        self._stop.set()
        for sock in (self.link, self.local):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def arm_hold(self):
        with self._net_lock:
            if self.ep.staged_frame() is not None:
                raise RuntimeError("a frame is already staged")
            self._held_event.clear()
            self._hold_armed = True

    def wait_held(self, timeout=5.0):
        if not self._held_event.wait(timeout):
            return None
        return self.ep.staged_frame()

    def release_held(self):
        with self._net_lock:
            if self.ep.staged_frame() is None:
                raise ProtocolError("no staged frame to release")
            payload, ack = self.ep.release_staged()
            self.local.sendall(payload)
            self.link.sendall(ack.encode())
            self.release_count += 1
            if _is_ready_any(payload):
                self.released_ready_t += 1
            self._held_event.clear()
            return len(payload)

    def arm_frontend_delivery(self):
        with self._net_lock:
            self._fe_buf = bytearray()
            self.delivery_marker = None
            self._delivery_event.clear()
            self._fe_watch = True

    def wait_delivery_marker(self, timeout=5.0):
        if not self._delivery_event.wait(timeout):
            return None
        return dict(self.delivery_marker) if self.delivery_marker else None

    def _observe_frontend(self, data):
        if not self._fe_watch:
            return
        self._fe_buf.extend(data)
        while len(self._fe_buf) >= 5:
            tag = self._fe_buf[0]
            length = int.from_bytes(self._fe_buf[1:5], "big")
            if length < 4:
                raise ProtocolError("malformed frontend message")
            total = 1 + length
            if len(self._fe_buf) < total:
                return
            del self._fe_buf[:total]
            if tag in (ord("S"), ord("Q")):
                state = self.ep.receipt_state()
                self.delivery_marker = {
                    "session": self._session,
                    "messageType": chr(tag),
                    "sentOffset": state["sentOffset"],
                    "ackedOffset": state["ackedOffset"],
                    "receivedOffset": state["receivedOffset"],
                }
                self._fe_watch = False
                self._delivery_event.set()
                return

    def _split_backend(self, data):
        self._be_buf.extend(data)
        messages = []
        while len(self._be_buf) >= 5:
            length = int.from_bytes(self._be_buf[1:5], "big")
            if length < 4 or length > 64 * 1024 * 1024:
                raise ProtocolError(f"invalid backend message length {length}")
            total = 1 + length
            if len(self._be_buf) < total:
                break
            messages.append(bytes(self._be_buf[:total]))
            del self._be_buf[:total]
        return messages

    def _pump(self):
        try:
            while not self._stop.is_set():
                try:
                    ready, _, _ = select.select([self.local, self.link], [], [], POLL)
                except (OSError, ValueError):
                    return
                if self._stop.is_set():
                    return
                if self.local in ready:
                    data = self.local.recv(65536)
                    if not data:
                        return
                    if self.role == "db":
                        for msg in self._split_backend(data):
                            frame = self.ep.enqueue_data(msg)
                            with self._net_lock:
                                self.link.sendall(frame.encode())
                    else:
                        frame = self.ep.enqueue_data(data)
                        with self._net_lock:
                            self.link.sendall(frame.encode())
                        self._observe_frontend(data)
                if self.link in ready:
                    frame = read_frame(self.link)
                    if self.role == "app" and self.gate and self._hold_armed and \
                            self.ep.staged_frame() is None and _is_ready_t(frame.payload):
                        self.ep.stage_frame(frame)
                        self._hold_armed = False
                        self._held_event.set()
                        continue
                    payload, ack = self.ep.receive_frame(frame)
                    if payload is not None:
                        with self._net_lock:
                            self.local.sendall(payload)
                            if _is_ready_any(payload):
                                self.delivered_ready_t += 1
                            if ack is not None:
                                self.link.sendall(ack.encode())
                    elif ack is not None:
                        with self._net_lock:
                            self.link.sendall(ack.encode())
        except Exception as exc:
            if not self._stop.is_set():
                self.error = exc


class FramedSession:
    def __init__(self, session_id, pg_port, params, *, gate=False):
        self.session_id = session_id
        self.proxy = None
        self.client = None
        self._listener = socket.create_server((HOME, 0))
        self._listener.settimeout(10)
        port = self._listener.getsockname()[1]
        self._pool = ThreadPoolExecutor(1)
        future = self._pool.submit(
            psycopg.connect, host=HOME, port=port, autocommit=True,
            connect_timeout=8, sslmode="disable", gssencmode="disable",
            prepare_threshold=None, **params,
        )
        local = self._listener.accept()[0]
        local.settimeout(10)
        db_local = socket.create_connection((HOME, pg_port), timeout=5)
        db_local.settimeout(10)
        link_srv = socket.create_server((HOME, 0))
        link_srv.settimeout(5)
        link_app = socket.create_connection(link_srv.getsockname(), timeout=5)
        link_db, _ = link_srv.accept()
        link_srv.close()
        link_app.settimeout(10)
        link_db.settimeout(10)
        self.app_side = ProxySide("app", local, link_app, gate=gate)
        self.app_side._session = session_id
        self.db_side = ProxySide("db", db_local, link_db)
        self.app_side.start()
        self.db_side.start()
        self.client = future.result()
        self.client.execute("SET statement_timeout = 0")
        self.client.execute("SET idle_in_transaction_session_timeout = 0")
        self.client.execute("SET lock_timeout = 0")

    def close(self):
        try:
            self.client.close()
        except Exception:
            pass
        self.app_side.close()
        self.db_side.close()
        try:
            self._listener.close()
        except OSError:
            pass
        self._pool.shutdown(wait=False)


def _receipts(sessions):
    out = {}
    for sid, session in sessions.items():
        app = session.app_side.ep.receipt_state()
        db = session.db_side.ep.receipt_state()
        out[sid] = {
            "appToDb": {
                "S": app["sentOffset"], "D": db["receivedOffset"], "K": app["ackedOffset"],
                "appUndelivered": app["undelivered"], "dbStaged": db["staged"],
            },
            "dbToApp": {
                "S": db["sentOffset"], "D": app["receivedOffset"], "K": db["ackedOffset"],
                "dbUndelivered": db["undelivered"], "appStaged": app["staged"],
            },
        }
    return out


def _wait_quiescent(sessions, timeout=5.0, held=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ok = True
        for sid, session in sessions.items():
            app = session.app_side.ep.receipt_state()
            db = session.db_side.ep.receipt_state()
            if not (app["ackedOffset"] == app["sentOffset"] == db["receivedOffset"]):
                ok = False
                break
            if sid == held:
                staged = app["staged"]
                und = db["undelivered"]
                held_ok = (staged is not None and len(und) == 1 and
                           und[0]["seq"] == staged["seq"] == db["sentOffset"] and
                           db["sentOffset"] == app["receivedOffset"] + 1 and
                           db["ackedOffset"] == app["receivedOffset"] and
                           und[0]["digest"] == staged["digest"] and
                           und[0]["length"] == staged["length"])
                if not held_ok:
                    ok = False
                    break
            elif not (db["ackedOffset"] == db["sentOffset"] == app["receivedOffset"]):
                ok = False
                break
        if ok:
            return True
        time.sleep(0.01)
    return False


def _pg_state(observer, pid):
    row = observer.execute(
        "SELECT state, wait_event_type, wait_event, backend_xid::text, "
        "pg_blocking_pids(pid), query FROM pg_stat_activity WHERE pid=%s",
        (pid,),
    ).fetchone()
    if row is None:
        return None
    return {
        "state": row[0], "waitEventType": row[1], "waitEvent": row[2],
        "backendXid": row[3], "blockingPids": sorted(row[4] or []),
        "queryHash": hashlib.sha256((row[5] or "").encode("utf-8")).hexdigest(),
    }


def run_framed_witness(port, params, *, hold=True, timeout=8.0):
    conn = {k: v for k, v in params.items() if k in ("user", "password", "dbname")}
    observer = psycopg.connect(host=HOME, port=port, autocommit=True, **conn)
    sessions = {}
    pool = ThreadPoolExecutor(2)
    b_pid = None
    try:
        observer.execute("DROP TABLE IF EXISTS account")
        observer.execute("CREATE TABLE account(id int primary key, balance int not null)")
        observer.execute("INSERT INTO account VALUES (1, 1000)")

        a = FramedSession("app-a", port, conn, gate=hold)
        b = FramedSession("app-b", port, conn, gate=False)
        sessions = {"app-a": a, "app-b": b}

        # Preserve A's completed debit proof.
        a.client.execute("BEGIN")
        a.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
        a_pid, a_xid, a_temp = a.client.execute(
            "SELECT pg_backend_pid(), pg_current_xact_id()::text, token::text FROM proof"
        ).fetchone()
        a_balance = a.client.execute(
            "UPDATE account SET balance = balance - 100 WHERE id = 1 RETURNING balance"
        ).fetchone()[0]
        if a_balance != 900:
            raise AssertionError(f"expected blocker debit 900, got {a_balance}")
        if not _wait_quiescent(sessions, timeout):
            raise TimeoutError("framed links did not quiesce after blocker debit")

        # B identity only; its registered update starts after the frame is held.
        b.client.execute("BEGIN")
        b.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
        b_pid, b_xid, b_temp = b.client.execute(
            "SELECT pg_backend_pid(), pg_current_xact_id()::text, token::text FROM proof"
        ).fetchone()
        if not _wait_quiescent(sessions, timeout):
            raise TimeoutError("framed links did not quiesce after waiter identity")

        if hold:
            a.app_side.arm_hold()
        read_future = pool.submit(
            lambda: a.client.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]
        )
        if not hold:
            value = read_future.result(timeout=timeout)
            return {
                "ok": False,
                "reason": "frame already delivered before hold",
                "readResult": value,
                "staged": a.app_side.ep.receipt_state()["staged"],
                "releasedReadyT": a.app_side.released_ready_t,
            }

        staged = a.app_side.wait_held(timeout)
        if staged is None:
            if read_future.done():
                return {
                    "ok": False,
                    "reason": "frame already delivered before hold",
                    "readResult": read_future.result(),
                    "staged": None,
                }
            raise TimeoutError("registered response frame was not staged")

        # A's client worker must still be awaiting completion.
        if read_future.done():
            return {"ok": False, "reason": "driver completed before frame release"}
        a_state = _pg_state(observer, a_pid)
        if a_state["state"] != "idle in transaction" or a_state["backendXid"] != a_xid:
            return {
                "ok": False, "reason": "blocker not idle in transaction with unchanged XID",
                "aState": a_state,
            }

        # Start B's registered update and prove the exact wait edge.
        b.app_side.arm_frontend_delivery()
        b_future = pool.submit(
            lambda: b.client.execute(
                "UPDATE account SET balance = balance - 300 WHERE id = 1 RETURNING balance"
            ).fetchone()[0]
        )
        delivery = b.app_side.wait_delivery_marker(timeout)
        if delivery is None:
            raise TimeoutError("waiter delivery marker not observed")

        deadline = time.monotonic() + timeout
        wait_state = None
        while time.monotonic() < deadline:
            a_now = _pg_state(observer, a_pid)
            b_now = _pg_state(observer, b_pid)
            if (a_now and b_now and a_now["state"] == "idle in transaction" and
                    a_now["backendXid"] == a_xid and b_now["state"] == "active" and
                    b_now["waitEventType"] == "Lock" and b_now["blockingPids"] == [a_pid] and
                    b_now["backendXid"] == b_xid):
                wait_state = {"blocker": a_now, "waiter": b_now}
                break
            time.sleep(0.02)
        if wait_state is None:
            return {"ok": False, "reason": "exact wait edge was not observed"}

        if not _wait_quiescent(sessions, timeout, held="app-a"):
            return {"ok": False, "reason": "links did not quiesce after waiter delivery"}
        observer_balance = observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]
        extra = observer.execute(
            "SELECT pid, state FROM pg_stat_activity WHERE pid <> ALL(%s) AND pid <> pg_backend_pid() "
            "AND datname = current_database() AND (state IN ('active','idle in transaction',"
            "'idle in transaction (aborted)') OR xact_start IS NOT NULL)",
            ([a_pid, b_pid],),
        ).fetchall()

        receipts_before = _receipts(sessions)
        # The held frame must match the sender's single retained frame.
        a_rec = receipts_before["app-a"]["dbToApp"]
        staged_meta = a_rec["appStaged"]
        sender_undelivered = a_rec["dbUndelivered"]
        frame_matches = (
            staged_meta is not None and len(sender_undelivered) == 1 and
            sender_undelivered[0]["seq"] == staged_meta["seq"] and
            sender_undelivered[0]["length"] == staged_meta["length"] and
            sender_undelivered[0]["digest"] == staged_meta["digest"] and
            a_rec["S"] == a_rec["D"] + 1 and a_rec["K"] == a_rec["D"]
        )
        all_other_dirs = True
        for sid in ("app-a", "app-b"):
            for direction in ("appToDb", "dbToApp"):
                rec = receipts_before[sid][direction]
                if sid == "app-a" and direction == "dbToApp":
                    continue
                if not (rec["K"] == rec["D"] == rec["S"]):
                    all_other_dirs = False
        if not frame_matches or not all_other_dirs or extra or observer_balance != 1000:
            return {
                "ok": False, "reason": "pre-release receipt or graph proof failed",
                "frameMatches": frame_matches, "allOtherDirs": all_other_dirs,
                "extraWriters": extra, "observerBalance": observer_balance,
                "receipts": receipts_before,
            }
        if read_future.done():
            return {"ok": False, "reason": "driver completed while frame held"}

        time.sleep(0.15)
        receipts_proof = _receipts(sessions)
        unchanged = receipts_proof == receipts_before
        if not unchanged or a.app_side.ep.receipt_state()["staged"] is None:
            return {"ok": False, "reason": "delivery counters changed while frame held"}

        # Release exactly once; duplicate release must fail.
        released_bytes = a.app_side.release_held()
        duplicate_rejected = False
        try:
            a.app_side.release_held()
        except ProtocolError:
            duplicate_rejected = True
        read_result = read_future.result(timeout=timeout)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if _wait_quiescent(sessions, 0.2):
                break
            time.sleep(0.01)
        receipts_after = _receipts(sessions)
        a_after = _pg_state(observer, a_pid)
        b_after = _pg_state(observer, b_pid)
        observer_after = observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]
        aligned_after = all(
            receipts_after[sid][direction]["K"] == receipts_after[sid][direction]["D"] ==
            receipts_after[sid][direction]["S"]
            for sid in ("app-a", "app-b") for direction in ("appToDb", "dbToApp")
        )
        released_once = (
            read_result == 900 and a.app_side.release_count == 1 and
            a.app_side.released_ready_t == 1 and duplicate_rejected and
            aligned_after and not b_future.done() and observer_after == 1000 and
            a_after["state"] == "idle in transaction" and a_after["backendXid"] == a_xid and
            b_after["state"] == "active" and b_after["blockingPids"] == [a_pid]
        )
        return {
            "ok": bool(released_once),
            "evidenceSource": "local-postgresql",
            "identities": {
                "app-a": {"backendPid": a_pid, "xid": a_xid, "tempUuid": a_temp, "insideBalance": a_balance},
                "app-b": {"backendPid": b_pid, "xid": b_xid, "tempUuid": b_temp},
            },
            "heldFrame": staged_meta,
            "senderUndelivered": sender_undelivered,
            "frameMatches": frame_matches,
            "receiptsBefore": receipts_before,
            "receiptsProof": receipts_proof,
            "unchangedWhileHeld": unchanged,
            "release": {
                "bytes": released_bytes, "count": a.app_side.release_count,
                "releasedReadyT": a.app_side.released_ready_t,
                "duplicateRejected": duplicate_rejected,
            },
            "readResult": read_result,
            "blockerAfter": a_after,
            "waiterAfter": b_after,
            "observerBefore": observer_balance,
            "observerAfter": observer_after,
            "waiterStillBlocked": not b_future.done(),
            "alignedAfter": aligned_after,
        }
    finally:
        if b_pid is not None:
            try:
                observer.execute("SELECT pg_cancel_backend(%s)", (b_pid,))
            except Exception:
                pass
        for session in sessions.values():
            session.close()
        try:
            observer.close()
        except Exception:
            pass
        pool.shutdown(wait=False)


if __name__ == "__main__":
    # A small, reproducible demonstration, not a VM continuity test.
    import json
    from probe import cluster

    print("Local PostgreSQL | two sessions, one observer | no VMs", flush=True)
    with cluster() as (port, params):
        result = run_framed_witness(port, params)
    if not result["ok"]:
        raise SystemExit(result.get("reason", "release or wait-edge check failed"))
    print(json.dumps({key: result[key] for key in (
        "evidenceSource", "heldFrame", "frameMatches", "unchangedWhileHeld",
        "release", "readResult", "waiterStillBlocked", "observerAfter", "alignedAfter",
    )}, indent=2))
