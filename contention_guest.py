"""F40 & F42: Threaded contention guest separating control RPC from blocking SQL.

Supports:
- 'db' role: PostgreSQL observer, LockGraph inspection, MultiRelayHub managing
  multiple app sessions (app-a, app-b), pg_cancel_backend / pg_terminate_backend.
- 'app' role: non-blocking ThreadingTCPServer control plane while workload queries
  execute on a dedicated background thread (so status/inspect/arm/seal/disarm
  stay responsive even while a query is actively blocked on a PostgreSQL row lock).
"""
import hashlib
import json
import os
import secrets
import socket
import socketserver
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

import psycopg

from lock_graph import (
    inspect_contention_state,
    inspect_lock_graph,
    require_wait_edge,
    verify_delivery,
)
from multi_relay import MultiRelayHub, encode_session_handshake
from framed_transport import FramedHub, FramedSide
from relay import Relay

HOME = "127.0.0.1"
EVIDENCE_NO_BAL = """SELECT pg_backend_pid(), pg_current_xact_id_if_assigned()::text, token::text FROM proof"""


def validate_debit(value):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("debit must be an integer")
    if not 1 <= value <= 800:
        raise ValueError("debit must be between 1 and 800")
    return value


class ContentionGuest:
    def __init__(self, role, port=5432, bind=HOME, *, session_id=None, init_schema=True,
                 transport="relay", framed_options=None, **params):
        if role not in ("db", "app"):
            raise ValueError("unknown guest role")
        if transport not in ("relay", "framed"):
            raise ValueError(f"unknown transport {transport!r}")
        self.role = role
        self.transport = transport
        self.framed_options = dict(framed_options or {})
        self.port = int(port)
        self.bind = bind
        self.params = params
        self._lock = threading.RLock()

        if role == "db":
            self.session_id = "db"
            self.observer = psycopg.connect(host=HOME, port=self.port, autocommit=True, **params)
            if init_schema:
                self.observer.execute("DROP TABLE IF EXISTS account")
                self.observer.execute("CREATE TABLE account(id int primary key, balance int not null)")
                self.observer.execute("INSERT INTO account VALUES (1, 1000)")
            if transport == "framed":
                self.hub = FramedHub(self.port, bind=bind, **self.framed_options)
            else:
                self.hub = MultiRelayHub(self.port, bind=bind)
        else:
            if not session_id or not isinstance(session_id, str):
                raise ValueError("app role requires session_id")
            self.session_id = session_id
            self.nonce = secrets.token_hex(16)
            self.relay = None
            self.client = None
            self.backend_pid = None
            self.xid = None
            self.temp_uuid = None
            self.query_state = "idle"
            self.query_result = None
            self.query_error = None
            self.query_sql = None
            self._query_thread = None
            self.admission_closed = False
            self.registered_query_sql = None
            self.registered_query_hash = None
            self.registered_query_amount = None
            self.registered_read_admitted = False
            self.registered_read_hash = None
            self.debit_proof = None

    def close(self):
        if self.role == "db":
            self.hub.close()
            try:
                self.observer.close()
            except Exception:
                pass
        else:
            if self.client is not None:
                # A blocked execute() owns libpq. Wake it through the local
                # relay socket and join it before releasing the connection.
                worker = self._query_thread
                if worker is not None and worker.is_alive():
                    try:
                        self.relay.local.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    worker.join(timeout=10)
                    if worker.is_alive():
                        raise TimeoutError("query worker still active during guest teardown")
                try:
                    self.client.close()
                except Exception:
                    pass

    def _start_app_session(self, link):
        with socket.create_server((HOME, 0)) as listener, ThreadPoolExecutor(1) as pool:
            listener.settimeout(10)
            future = pool.submit(
                psycopg.connect,
                host=HOME,
                port=listener.getsockname()[1],
                autocommit=True,
                connect_timeout=8,
                sslmode="disable",
                **self.params,
            )
            local_sock = listener.accept()[0]
            if self.transport == "framed":
                self.relay = FramedSide(
                    "app", local_sock, session_id=self.session_id,
                    gate=(self.session_id == "app-a"), timeout=10, **self.framed_options,
                )
            else:
                self.relay = Relay(local_sock, "app", timeout=10)
            self.relay.attach(link)
            self.client = future.result()

        # Disable server-side timeouts that would abort a blocked query during capture pause.
        self.client.execute("SET statement_timeout = 0")
        self.client.execute("SET idle_in_transaction_session_timeout = 0")
        self.client.execute("SET lock_timeout = 0")

        # Open transaction, create temp proof table and force XID assignment before any blocking lock wait.
        self.client.execute("BEGIN")
        self.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
        pid, xid, token = self.client.execute(EVIDENCE_NO_BAL).fetchone()
        with self._lock:
            self.backend_pid = int(pid)
            self.xid = xid
            self.temp_uuid = token

    def _run_query_async(self, label, fn, *, watch_delivery=False,
                         registered_sql=None, registered_amount=None, allow_closed=False):
        with self._lock:
            if self.admission_closed and not allow_closed:
                raise ValueError("workload admission closed")
            if self.query_state == "running":
                raise ValueError("another query is already running")
            if self.relay is None or self.relay.status()["phase"] != "open":
                raise ValueError("application admission closed")
            if watch_delivery:
                if not isinstance(registered_sql, str) or not registered_sql:
                    raise ValueError("registered SQL is required for a watched delivery")
                self.relay.watch_delivery()
                self.admission_closed = True
                self.registered_query_sql = registered_sql
                self.registered_query_hash = hashlib.sha256(
                    registered_sql.encode("utf-8")
                ).hexdigest()
                self.registered_query_amount = registered_amount
            self.query_state = "running"
            self.query_sql = label
            self.query_result = None
            self.query_error = None

        def worker():
            try:
                value = fn()
                with self._lock:
                    self.query_result = value
                    self.query_state = "done"
            except psycopg.errors.QueryCanceled as exc:
                with self._lock:
                    self.query_error = f"QueryCanceled: {exc}"
                    self.query_state = "cancelled"
            except Exception as exc:
                with self._lock:
                    self.query_error = f"{type(exc).__name__}: {exc}"
                    self.query_state = "error"

        t = threading.Thread(target=worker, daemon=True)
        with self._lock:
            self._query_thread = t
        t.start()
        return {"started": True, "query": label}

    def wait_query(self, timeout=10):
        with self._lock:
            t = self._query_thread
        if t is not None:
            t.join(timeout=timeout)
        with self._lock:
            return {
                "state": self.query_state,
                "query": self.query_sql,
                "result": self.query_result,
                "error": self.query_error,
            }

    def call(self, op, *args):
        if op == "ping":
            return {"role": self.role, "sessionId": self.session_id}

        if self.role == "db":
            if op == "listen_session":
                session_id, ticket_hex = args
                port = self.hub.register_ticket(session_id, ticket_hex)
                return {"port": port, "sessionId": session_id}
            if op == "wait_attached":
                session_id = args[0]
                return self.hub.wait_attached(session_id)
            if op == "status":
                session_id = args[0] if args else None
                return self.hub.status(session_id)
            if op == "snapshot":
                return self.hub.snapshot(args[0])
            if op == "framed_receipts":
                if self.transport != "framed":
                    raise ValueError("framed transport not enabled")
                return self.hub.receipts(args[0] if args else None)
            if op == "quiesce_session":
                if self.transport != "framed":
                    raise ValueError("framed transport not enabled")
                return self.hub.quiesce(args[0] if args else None)
            if op == "backend_state":
                pid = int(args[0])
                row = self.observer.execute(
                    "SELECT pid, state, wait_event_type, backend_xid::text "
                    "FROM pg_stat_activity WHERE pid=%s",
                    (pid,),
                ).fetchone()
                if row is None:
                    return {"pid": pid, "exists": False}
                return {
                    "pid": int(row[0]),
                    "exists": True,
                    "state": row[1],
                    "waitEventType": row[2],
                    "backendXid": row[3],
                }
            if op == "contention_state":
                blocker_pid, waiter_pid, blocker_xid, waiter_xid, query_hash = args[:5]
                relation = args[5] if len(args) > 5 else "account"
                return inspect_contention_state(
                    self.observer, int(blocker_pid), int(waiter_pid),
                    str(blocker_xid), str(waiter_xid), str(query_hash), relation,
                )
            if op == "arm_session":
                session_id, epoch, generation = args[:3]
                return self.hub.arm(session_id, int(epoch), int(generation), "app")
            if op == "disarm_session":
                session_id, epoch = args[:2]
                return self.hub.disarm(session_id, int(epoch))
            if op == "seal_session":
                session_id, epoch = args[:2]
                return self.hub.seal_as_dict(session_id, int(epoch))
            if op == "balance":
                return self.observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]
            if op == "lock_graph":
                pids = [int(p) for p in args[0]]
                return inspect_lock_graph(self.observer, pids)
            if op == "require_wait_edge":
                blocker_pid, waiter_pid = int(args[0]), int(args[1])
                graph = inspect_lock_graph(self.observer, [blocker_pid, waiter_pid])
                require_wait_edge(graph, blocker_pid, waiter_pid)
                return graph
            if op == "cancel_backend":
                pid = int(args[0])
                return bool(self.observer.execute("SELECT pg_cancel_backend(%s)", (pid,)).fetchone()[0])
            if op == "terminate_backend":
                pid = int(args[0])
                return bool(self.observer.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0])
            raise ValueError(f"unknown db op: {op}")

        # app role
        if op == "status":
            with self._lock:
                relay_status = self.relay.status() if self.relay else {
                    "role": "app", "phase": "idle", "epoch": 0, "generation": 0,
                }
                return {
                    "sessionId": self.session_id,
                    "appPid": os.getpid(),
                    "nonce": self.nonce,
                    "backendPid": self.backend_pid,
                    "xid": self.xid,
                    "tempUuid": self.temp_uuid,
                    "relay": relay_status,
                    "queryState": self.query_state,
                    "querySql": self.query_sql,
                    "queryResult": self.query_result,
                    "queryError": self.query_error,
                    "admissionClosed": self.admission_closed,
                    "registeredQueryHash": self.registered_query_hash,
                    "registeredQueryAmount": self.registered_query_amount,
                    "registeredReadAdmitted": self.registered_read_admitted,
                    "registeredReadHash": self.registered_read_hash,
                    "debitBalance": self.debit_proof["balance"] if self.debit_proof else None,
                    "debitXid": self.debit_proof["xid"] if self.debit_proof else None,
                }
        if op == "snapshot":
            if self.relay is None:
                return {"role": "app", "phase": "idle", "epoch": 0, "generation": 0,
                        "sent": 0, "received": 0}
            return self.relay.snapshot()
        if op == "delivery":
            with self._lock:
                return {
                    "sessionId": self.session_id,
                    "marker": None if self.relay is None else self.relay.delivery(),
                    "relay": None if self.relay is None else self.relay.snapshot(),
                    "queryState": self.query_state,
                    "queryResult": self.query_result,
                    "queryError": self.query_error,
                    "admissionClosed": self.admission_closed,
                    "registeredQueryHash": self.registered_query_hash,
                    "registeredQueryAmount": self.registered_query_amount,
                }
        if op == "framed_receipts":
            if self.transport != "framed" or self.relay is None:
                raise ValueError("framed transport not enabled")
            return self.relay.receipt_state()
        if op == "arm_hold":
            if self.transport != "framed" or self.relay is None:
                raise ValueError("framed transport not enabled")
            self.relay.arm_hold()
            return True
        if op == "wait_held":
            if self.transport != "framed" or self.relay is None:
                raise ValueError("framed transport not enabled")
            timeout = float(args[0]) if args else 5.0
            return self.relay.wait_held(timeout)
        if op == "release_held":
            if self.transport != "framed" or self.relay is None:
                raise ValueError("framed transport not enabled")
            return self.relay.release_held()
        if op == "quiesce":
            if self.transport != "framed" or self.relay is None:
                raise ValueError("framed transport not enabled")
            return self.relay.quiesce()
        if op == "join_session":
            host, port, ticket_hex = args[0], int(args[1]), args[2]
            link = socket.create_connection((host, port), timeout=8)
            link.sendall(encode_session_handshake(self.session_id, ticket_hex))
            if link.recv(1) != b"+":
                link.close()
                raise ValueError("session link rejected")
            if self.relay is None:
                self._start_app_session(link)
            else:
                self.relay.attach(link)
            return self.relay.status()
        if op == "arm":
            epoch, generation = int(args[0]), int(args[1])
            self.relay.arm(epoch, generation, "db")
            return self.relay.status()
        if op == "disarm":
            self.relay.disarm(int(args[0]))
            return self.relay.status()
        if op == "seal":
            receipt = self.relay.seal(int(args[0]))
            return receipt if self.transport == "framed" else asdict(receipt)
        if op == "read_async":
            if self.transport != "framed":
                raise ValueError("registered read is only available with framed transport")
            with self._lock:
                if self.registered_read_admitted:
                    raise ValueError("registered read already admitted")
                self.registered_read_admitted = True
                self.registered_read_hash = hashlib.sha256(
                    b"SELECT balance FROM account WHERE id = 1"
                ).hexdigest()
            return self._run_query_async(
                "SELECT balance FROM account WHERE id = 1",
                lambda: self.client.execute(
                    "SELECT balance FROM account WHERE id = 1"
                ).fetchone()[0],
                allow_closed=True,
            )
        if op == "debit_sync":
            amount = validate_debit(int(args[0]))
            if self.admission_closed:
                raise ValueError("workload admission closed")
            if self.relay is None or self.relay.status()["phase"] != "open":
                raise ValueError("application admission closed")
            cur = self.client.execute(
                "UPDATE account SET balance = balance - %s WHERE id = 1 RETURNING balance",
                (amount,),
            )
            bal = cur.fetchone()[0]
            with self._lock:
                self.query_state = "done"
                self.query_result = bal
                self.admission_closed = True
                self.debit_proof = {
                    "balance": bal, "backendPid": self.backend_pid, "xid": self.xid,
                }
            return {"balance": bal, "backendPid": self.backend_pid, "xid": self.xid}
        if op == "debit_async":
            amount = validate_debit(int(args[0]))
            sql = "UPDATE account SET balance = balance - %s WHERE id = 1 RETURNING balance"
            registered_sql = sql.replace("%s", "$1")
            return self._run_query_async(
                f"UPDATE account SET balance = balance - {amount} WHERE id = 1",
                lambda: self.client.execute(sql, (amount,)).fetchone()[0],
                watch_delivery=True,
                registered_sql=registered_sql,
                registered_amount=amount,
            )
        if op == "wait_query":
            timeout = float(args[0]) if args else 10.0
            return self.wait_query(timeout=timeout)
        if op == "commit":
            if self.relay is None or self.relay.status()["phase"] != "open":
                raise ValueError("application admission closed")
            self.client.execute("COMMIT")
            return True
        if op == "rollback":
            if self.relay is None or self.relay.status()["phase"] != "open":
                raise ValueError("application admission closed")
            self.client.execute("ROLLBACK")
            return True
        if op == "inspect":
            # Safe to call while query_state == 'idle' or 'done'; returns cached identity while blocked.
            with self._lock:
                busy = self.query_state == "running"
                base = {
                    "version": 1,
                    "sessionId": self.session_id,
                    "appPid": os.getpid(),
                    "nonce": self.nonce,
                    "backendPid": self.backend_pid,
                    "xid": self.xid,
                    "tempUuid": self.temp_uuid,
                    "queryState": self.query_state,
                }
            if not busy and self.relay and self.relay.status()["phase"] == "open":
                pid, xid, token = self.client.execute(EVIDENCE_NO_BAL).fetchone()
                base["backendPid"] = int(pid)
                base["xid"] = xid
                base["tempUuid"] = token
                base["balance"] = self.client.execute(
                    "SELECT balance FROM account WHERE id = 1"
                ).fetchone()[0]
            return base
        raise ValueError(f"unknown app op: {op}")


def make_control_server(guest, bind=HOME, port=0):
    """Create a ThreadingTCPServer so control RPCs never stall behind blocked SQL."""
    class ThreadedHandler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                raw = self.rfile.readline()
                if not raw:
                    return
                req = json.loads(raw)
                result = {"value": guest.call(*req)}
            except Exception as exc:
                result = {"error": str(exc)}
            self.wfile.write(json.dumps(result).encode() + b"\n")

    class ReusableThreadingServer(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    return ReusableThreadingServer((bind, port), ThreadedHandler)


def wait_for_wait_edge(db_guest, blocker_pid, waiter_pid, timeout=5.0):
    """Poll PostgreSQL lock graph until blocker_pid explicitly blocks waiter_pid."""
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            return db_guest.call("require_wait_edge", blocker_pid, waiter_pid)
        except ValueError as exc:
            last_error = exc
            time.sleep(0.05)
    raise TimeoutError(f"wait edge {blocker_pid} -> {waiter_pid} not observed: {last_error}")


def coordinate_multi_capture(db_guest, app_guests, epoch, blocker_pid, waiter_pid):
    """F42: Coordinated barrier capture of actively blocked transactions.

    1. Require PostgreSQL lock graph proof of wait edge blocker -> waiter.
    2. Arm every relay (db + app) for `epoch` with matching generation.
    3. Seal every relay concurrently so both peers complete TCP FIN handshake.
    4. Verify reciprocal byte counts per session (no missing/stale/mismatched receipts).
    """
    from multi_relay import verify_multi
    from relay import Boundary

    pre_graph = wait_for_wait_edge(db_guest, blocker_pid, waiter_pid)

    session_ids = sorted(app_guests.keys())
    generations = {}
    for sid in session_ids:
        app_st = app_guests[sid].call("status")["relay"]
        db_st = db_guest.call("status", sid)
        if app_st["generation"] != db_st["generation"]:
            raise ValueError(f"session {sid} generation mismatch before arm")
        generations[sid] = app_st["generation"]

    # Arm all participants before sealing any link.
    armed = []
    try:
        for sid in session_ids:
            gen = generations[sid]
            app_guests[sid].call("arm", epoch, gen)
            armed.append(("app", sid))
            db_guest.call("arm_session", sid, epoch, gen)
            armed.append(("db", sid))
    except Exception:
        for role, sid in reversed(armed):
            try:
                if role == "app":
                    app_guests[sid].call("disarm", epoch)
                else:
                    db_guest.call("disarm_session", sid, epoch)
            except Exception:
                pass
        raise

    # Seal both ends of every session concurrently.
    app_boundaries = {}
    db_boundaries = {}
    with ThreadPoolExecutor(max_workers=len(session_ids) * 2) as pool:
        app_futs = {sid: pool.submit(app_guests[sid].call, "seal", epoch) for sid in session_ids}
        db_futs = {sid: pool.submit(db_guest.call, "seal_session", sid, epoch) for sid in session_ids}
        for sid in session_ids:
            app_boundaries[sid] = Boundary(**app_futs[sid].result())
            db_boundaries[sid] = Boundary(**db_futs[sid].result())

    receipts = verify_multi(epoch, session_ids, app_boundaries, db_boundaries)
    return {
        "epoch": epoch,
        "sessions": session_ids,
        "receipts": receipts,
        "lockGraph": pre_graph,
    }


def reconnect_multi(db_guest, app_guests, host=HOME):
    """Reconnect every app session to the DB hub using fresh one-use tickets."""
    session_ids = sorted(app_guests.keys())
    tickets = {sid: secrets.token_hex(32) for sid in session_ids}
    port = None
    for sid in session_ids:
        res = db_guest.call("listen_session", sid, tickets[sid])
        port = res["port"]
    for sid in session_ids:
        app_guests[sid].call("join_session", host, port, tickets[sid])
        db_guest.call("wait_attached", sid)
    return {sid: db_guest.call("status", sid) for sid in session_ids}


def capture_delivery_baseline(db_guest, app_guests, waiter_session="app-b", timeout=5.0):
    """Wait for the waiter's exact request boundary and record both sides' counters."""
    deadline = time.monotonic() + timeout
    marker = None
    while time.monotonic() < deadline:
        state = app_guests[waiter_session].call("delivery")
        marker = state.get("marker")
        if marker is not None:
            break
        if state.get("queryState") != "running":
            raise ValueError(
                f"waiter query ended before delivery marker: {state.get('queryState')}"
            )
        time.sleep(0.02)
    if marker is None:
        raise TimeoutError("delivery marker not observed")
    marker = {**marker, "sessionId": waiter_session}
    db_snap = None
    while time.monotonic() < deadline:
        db_snap = db_guest.call("snapshot", waiter_session)
        if db_snap.get("received") == marker["appTxOffset"]:
            break
        if db_snap.get("received", 0) > marker["appTxOffset"]:
            raise ValueError("database received traffic beyond the delivery marker")
        time.sleep(0.02)
    else:
        raise TimeoutError("database relay did not receive the delivered request bytes")

    sessions = {}
    for sid, app in app_guests.items():
        sessions[sid] = {
            "app": app.call("snapshot"),
            "db": db_guest.call("snapshot", sid),
        }
    baseline = {"marker": marker, "sessions": sessions}
    result = verify_delivery(baseline, marker_session=waiter_session)
    if not result["ok"]:
        raise ValueError("delivery baseline rejected: " + "; ".join(result["errors"]))
    return baseline


def prove_contention_state(
    db_guest,
    app_guests,
    *,
    baseline,
    blocker_session="app-a",
    waiter_session="app-b",
    relation="account",
    opening=1000,
    blocker_debit=100,
    waiter_debit=300,
    timeout=5.0,
):
    """Independently verify delivery, PIDs, XIDs, the exact wait edge and no extra writers."""
    blocker_status = app_guests[blocker_session].call("status")
    waiter_status = app_guests[waiter_session].call("status")
    errors = []

    if blocker_status.get("queryState") != "done":
        errors.append(
            f"blocker query state is {blocker_status.get('queryState')!r}, expected done"
        )
    if blocker_status.get("queryResult") != opening - blocker_debit:
        errors.append(
            f"blocker inside balance is {blocker_status.get('queryResult')!r}, "
            f"expected {opening - blocker_debit}"
        )
    if waiter_status.get("queryState") != "running":
        errors.append(
            f"waiter query state is {waiter_status.get('queryState')!r}, expected running"
        )
    if waiter_status.get("registeredQueryAmount") != waiter_debit:
        errors.append(
            f"waiter registered amount is {waiter_status.get('registeredQueryAmount')!r}, "
            f"expected {waiter_debit}"
        )
    if waiter_status.get("admissionClosed") is not True:
        errors.append("waiter workload admission is not closed")
    if waiter_status.get("backendPid") is None or waiter_status.get("xid") is None:
        errors.append("waiter backend identity missing")
    if blocker_status.get("backendPid") is None or blocker_status.get("xid") is None:
        errors.append("blocker backend identity missing")

    current = {"sessions": {}}
    for sid, app in app_guests.items():
        current["sessions"][sid] = {
            "app": app.call("snapshot"),
            "db": db_guest.call("snapshot", sid),
        }
    delivery = verify_delivery(baseline, current, marker_session=waiter_session)
    errors.extend(delivery["errors"])

    observer_balance = db_guest.call("balance")
    if observer_balance != opening:
        errors.append(f"observer balance is {observer_balance}, expected {opening}")

    if errors:
        return {
            "ok": False,
            "errors": errors,
            "delivery": delivery,
            "observerBalance": observer_balance,
        }

    db_state = db_guest.call(
        "contention_state",
        blocker_status["backendPid"],
        waiter_status["backendPid"],
        blocker_status["xid"],
        waiter_status["xid"],
        waiter_status["registeredQueryHash"],
        relation,
    )
    errors.extend(db_state["errors"])
    proof = {
        "version": 1,
        "ok": len(errors) == 0,
        "errors": errors,
        "blocker": {
            "sessionId": blocker_session,
            "appPid": blocker_status["appPid"],
            "nonce": blocker_status["nonce"],
            "backendPid": blocker_status["backendPid"],
            "xid": blocker_status["xid"],
            "tempUuid": blocker_status["tempUuid"],
            "queryState": blocker_status["queryState"],
            "insideBalance": blocker_status["queryResult"],
            "registeredQueryHash": blocker_status["registeredQueryHash"],
        },
        "waiter": {
            "sessionId": waiter_session,
            "appPid": waiter_status["appPid"],
            "nonce": waiter_status["nonce"],
            "backendPid": waiter_status["backendPid"],
            "xid": waiter_status["xid"],
            "tempUuid": waiter_status["tempUuid"],
            "queryState": waiter_status["queryState"],
            "registeredQueryHash": waiter_status["registeredQueryHash"],
            "registeredQueryAmount": waiter_status["registeredQueryAmount"],
            "admissionClosed": waiter_status["admissionClosed"],
        },
        "observerBalance": observer_balance,
        "delivery": {
            "marker": baseline["marker"],
            "baseline": baseline["sessions"],
            "current": current["sessions"],
            "unchanged": delivery["ok"],
        },
        "graph": db_state["graph"],
        "identities": db_state["identities"],
        "extraWriters": db_state["extraWriters"],
        "expectedEdge": db_state["expectedEdge"],
    }
    return proof


def require_contention_state(db_guest, app_guests, **kwargs):
    proof = prove_contention_state(db_guest, app_guests, **kwargs)
    if not proof["ok"]:
        raise ValueError("contention state rejected: " + "; ".join(proof["errors"]))
    return proof


CONTROL_PORT = 7820


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "rpc":
        op = sys.argv[2]
        raw_args = sys.argv[3:]
        parsed_args = []
        for item in raw_args:
            try:
                parsed_args.append(json.loads(item))
            except Exception:
                parsed_args.append(item)
        with socket.create_connection((HOME, CONTROL_PORT), timeout=30) as sock:
            sock.sendall(json.dumps([op, *parsed_args]).encode() + b"\n")
            line = sock.makefile().readline()
            print(line, end="")
    else:
        role = sys.argv[1]
        session_id = os.environ.get("SESSION_ID") or role
        guest = ContentionGuest(
            role,
            port=5432,
            bind="0.0.0.0",
            session_id=session_id,
            init_schema=(role == "db"),
            transport=os.environ.get("FISSION_TRANSPORT", "relay"),
            dbname="postgres",
            user="postgres",
        )
        # Pre-start listener on db so the port is ready before any session joins.
        if role == "db":
            guest.hub._listen_port = 7811
            guest.hub.start_listener()
        server = make_control_server(guest, bind=HOME, port=CONTROL_PORT)
        try:
            server.serve_forever()
        finally:
            server.server_close()
            guest.close()
