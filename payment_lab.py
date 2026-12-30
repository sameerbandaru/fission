"""Phase 5 guest. The client sees SQL results and connection failures only."""
import secrets
import socket
import socketserver
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg

import guest
from commit_gate import CommitGate
from guest import Guest, HOME, CONTROL
from relay import Relay


class Payment:
    def __init__(self, key, amount):
        self.key = key
        self.amount = amount
        self.history = []

    def begin(self, conn, *, retry=None):
        conn.execute("BEGIN")
        xid = conn.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
        self.history.append({"action": "retry" if retry else "submit", "xid": xid})
        if retry == "reconcile":
            prior = conn.execute("SELECT amount FROM payments WHERE id=%s", (self.key,)).fetchone()
            if prior:
                if prior[0] != self.amount:
                    raise ValueError("payment identity conflict")
                conn.execute("ROLLBACK")
                self.history.append({"result": "reconciled"})
                return False
        inserted = conn.execute(
            "INSERT INTO payments VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING id",
            (self.key, self.amount)).fetchone()
        # The blind implementation ignores whether its insert actually won.
        if not inserted and retry != "blind":
            prior = conn.execute("SELECT amount FROM payments WHERE id=%s", (self.key,)).fetchone()
            if prior != (self.amount,):
                raise ValueError("payment identity conflict")
            conn.execute("ROLLBACK")
            self.history.append({"result": "deduplicated"})
            return False
        conn.execute("UPDATE account SET balance=balance-%s", (self.amount,))
        conn.execute("INSERT INTO effects VALUES (%s,%s,pg_current_xact_id()::text)",
                     (self.key, self.amount))
        return True

    def finish(self, conn, policy, reconnect):
        if policy not in ("blind", "keyed", "reconcile"):
            raise ValueError("unknown recovery strategy")
        try:
            conn.execute("COMMIT")
        except psycopg.OperationalError as exc:
            if exc.sqlstate is not None or not conn.closed:
                raise
            self.history.append({"result": "connection-lost", "error": type(exc).__name__})
            with reconnect() as fresh:
                if self.begin(fresh, retry=policy):
                    fresh.execute("COMMIT")
                    self.history.append({"result": "retry-committed"})
        else:
            self.history.append({"result": "committed"})


class LabGuest(Guest):
    def __init__(self, role, **kwargs):
        super().__init__(role, **kwargs)
        self.recovery = None
        if role == "db":
            self.observer.execute("CREATE TABLE payments(id text PRIMARY KEY, amount integer NOT NULL)")
            self.observer.execute("CREATE TABLE effects(id text, amount integer, xid text PRIMARY KEY)")
        else:
            self.payment = Payment("payment-1", self.debit)

    def connect_client(self, link):
        with socket.create_server((HOME, 0)) as listener, ThreadPoolExecutor(1) as pool:
            listener.settimeout(10)
            future = pool.submit(psycopg.connect, host=HOME, port=listener.getsockname()[1],
                                 autocommit=True, connect_timeout=8, sslmode="disable",
                                 gssencmode="disable", prepare_threshold=None, **self.params)
            sock = listener.accept()[0]
            if self.relay is None:
                self.gate = CommitGate(sock)
                self.relay = Relay(self.gate, "app")
                self.relay.attach(link)
            else:
                self.recovery = Relay(sock, "app")
                self.recovery.attach(link)
            return future.result()

    def attach(self, link):
        if self.role == "db" or self.relay:
            return super().attach(link)
        self.client = self.connect_client(link)
        self.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
        self.payment.begin(self.client)

    def observe(self):
        with self.observer.transaction():
            self.observer.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            balance = self.call("balance")
            items = self.observer.execute("SELECT id, amount, xid FROM effects ORDER BY xid").fetchall()
            markers = self.observer.execute("SELECT id, amount FROM payments ORDER BY id").fetchall()
            return {"balance": balance, "effects": [list(x) for x in items],
                    "markers": [list(x) for x in markers]}

    def prepare_recovery(self, ticket, pid):
        # A second, single-use authenticated path accepts a fresh client session.
        self.listener = socket.create_server((self.bind, 7812))
        self.listener.settimeout(45)
        self.retry_ticket = ticket
        self.pool = ThreadPoolExecutor(1)
        self.pending_recovery = self.pool.submit(self.recover_db, pid)
        return True

    def recover_db(self, pid):
        # Wait until the original peer actually disconnected, then close its backend.
        self.relay.worker.join(6)
        if self.relay.worker.is_alive() or not isinstance(self.relay.error, EOFError):
            raise RuntimeError("original link did not close cleanly")
        self.relay.local.close()
        deadline = time.monotonic() + 5
        while self.observer.execute("SELECT 1 FROM pg_stat_activity WHERE pid=%s", (pid,)).fetchone():
            if time.monotonic() > deadline:
                raise TimeoutError("backend still active")
            time.sleep(0.02)
        before = self.observe()
        with self.listener:
            link = self.listener.accept()[0]
            link.settimeout(8)
            with link.makefile("rb") as stream:
                if not secrets.compare_digest(stream.read(32), bytes.fromhex(self.retry_ticket)):
                    link.close()
                    raise ValueError("wrong peer")
            link.sendall(b"+")
            self.recovery = Relay(socket.create_connection((HOME, self.port), timeout=5), "db")
            self.recovery.attach(link)
        return before

    def call(self, op, *args):
        if self.role == "db":
            if op == "observe":
                return self.observe()
            if op == "prepare":
                return self.prepare_recovery(args[0], int(args[1]))
            if op == "recover":
                try:
                    return self.pending_recovery.result(timeout=10)
                finally:
                    self.pool.shutdown(wait=False)
        elif op == "savepoint" and not self.finished and self.relay.status()["phase"] == "open":
            self.client.execute("SAVEPOINT before_commit")
            return True
        elif op == "finish" and not self.finished and self.relay.status()["phase"] == "open":
            mode, policy, host, ticket = args
            self.finished = True
            self.gate.arm(mode)

            def reconnect():
                link = socket.create_connection((host, 7812), timeout=8)
                link.settimeout(20)
                link.sendall(bytes.fromhex(ticket))
                if link.recv(1) != b"+":
                    raise RuntimeError("recovery link refused")
                return self.connect_client(link)

            self.payment.finish(self.client, policy, reconnect)
            return {"key": self.payment.key, "history": self.payment.history,
                    "wire": self.gate.receipt()}
        if op not in ("ping", "listen", "join", "joined", "inspect", "balance",
                      "status", "arm", "seal", "disarm"):
            raise ValueError("unsupported experiment operation")
        return super().call(op, *args)

    def close(self):
        if hasattr(self, "pool"):
            self.pool.shutdown(wait=False)
        for attr in ("listener", "client", "observer"):
            item = getattr(self, attr, None)
            if item is not None:
                item.close()
        for relay in (self.relay, self.recovery):
            if relay:
                relay.local.close()
                if relay.worker:
                    relay.worker.join(2)


if __name__ == "__main__":
    guest.guest = LabGuest(sys.argv[1], bind="0.0.0.0", debit=guest.debit_from_env(),
                           dbname="postgres", user="postgres")
    with socketserver.TCPServer(CONTROL, guest.Handler) as server:
        server.serve_forever()
