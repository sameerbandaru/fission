"""FISSION synthetic workload. Commands are serialized through loopback."""
import json
import os
import secrets
import socket
import socketserver
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

import psycopg

from relay import Relay

HOME = "127.0.0.1"
CONTROL = (HOME, 7810)
EVIDENCE = """SELECT pg_backend_pid(), pg_current_xact_id()::text,
                     token::text, balance FROM proof, account"""


def validate_debit(value):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("debit must be an integer")
    if not 1 <= value <= 800:
        raise ValueError("debit must be between 1 and 800")
    return value


def debit_from_env():
    raw = os.environ.get("DEBIT", "100")
    if not raw or any(ch not in "0123456789" for ch in raw):
        raise SystemExit("DEBIT must contain only decimal digits")
    try:
        return validate_debit(int(raw, 10))
    except ValueError as exc:
        raise SystemExit(f"invalid DEBIT: {exc}") from exc


class Guest:
    def __init__(self, role, port=5432, bind=HOME, *, debit=100, **params):
        self.debit = validate_debit(debit)
        if role not in ("db", "app"):
            raise ValueError("unknown guest role")
        self.role = role
        self.relay = None
        self.accepting = None
        self.bind = bind
        if role == "db":
            self.port = port
            self.observer = psycopg.connect(host=HOME, port=port, autocommit=True, **params)
            self.observer.execute("CREATE TABLE account(balance int)")
            self.observer.execute("INSERT INTO account VALUES (1000)")
        else:
            self.nonce = secrets.token_hex(16)
            self.params = params
            self.finished = False

    def attach(self, link):
        if self.relay:
            self.relay.attach(link)
        elif self.role == "db":
            self.relay = Relay(socket.create_connection((HOME, self.port), timeout=5), self.role)
            self.relay.attach(link)
        else:
            with socket.create_server((HOME, 0)) as listener, ThreadPoolExecutor(1) as pool:
                listener.settimeout(10)
                future = pool.submit(psycopg.connect, host=HOME, port=listener.getsockname()[1],
                                     autocommit=True, connect_timeout=8, sslmode="disable", **self.params)
                self.relay = Relay(listener.accept()[0], self.role)
                self.relay.attach(link)
                self.client = future.result()
            self.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
            self.client.execute("BEGIN")
            self.client.execute("UPDATE account SET balance=balance-%s", (self.debit,))

    def call(self, op, *args):
        if op == "ping":
            return self.role
        state = self.relay.status() if self.relay else {
            "role": self.role, "phase": "idle", "generation": 0, "epoch": 0,
        }
        if op == "status":
            return state
        if self.relay and op == "arm":
            epoch, generation, peer = args
            self.relay.arm(int(epoch), int(generation), peer)
            return self.relay.status()
        if self.relay and op == "disarm":
            self.relay.disarm(int(args[0]))
            return self.relay.status()
        if self.relay and op == "seal":
            return asdict(self.relay.seal(int(args[0])))
        if op in ("join", "listen") and state["phase"] not in ("idle", "sealed"):
            raise ValueError("link already active or failed")
        if op in ("inspect", "commit", "rollback", "extra") and state["phase"] != "open":
            raise ValueError("application admission closed")
        if self.role == "db":
            if op == "listen" and self.accepting is None:
                self.accepting = socket.create_server((self.bind, 7811))
                self.accepting.settimeout(15)
                self.ticket = args[0]
                self.thread = ThreadPoolExecutor(1)
                self.pending = self.thread.submit(self.accept)
                return True
            if op == "joined":
                try:
                    self.pending.result()
                finally:
                    self.thread.shutdown()
                    self.accepting = self.thread = self.pending = self.ticket = None
                return True
            if op == "balance":
                return self.observer.execute("SELECT balance FROM account").fetchone()[0]
        elif op == "join":
            host, ticket = args
            link = socket.create_connection((host, 7811), timeout=8)
            link.sendall(bytes.fromhex(ticket))
            if link.recv(1) != b"+":
                raise ValueError("link rejected")
            self.attach(link)
            return True
        elif not self.finished and self.relay and self.relay.worker:
            if op == "inspect":
                backend_pid, xid, temp_uuid, balance = self.client.execute(EVIDENCE).fetchone()
                return {
                    "version": 1,
                    "appPid": os.getpid(),
                    "nonce": self.nonce,
                    "backendPid": backend_pid,
                    "xid": xid,
                    "tempUuid": temp_uuid,
                    "balance": balance,
                }
            if op in ("commit", "rollback", "extra"):
                self.finished = True
                if op == "extra":
                    self.client.execute("UPDATE account SET balance=balance-%s", (200,))
                self.client.execute("ROLLBACK" if op == "rollback" else "COMMIT")
                return True
        raise ValueError("invalid command or phase")

    def accept(self):
        with self.accepting:
            link = self.accepting.accept()[0]
            link.settimeout(8)
            with link.makefile("rb", buffering=0) as stream:
                ticket = bytearray()
                while len(ticket) < 32:
                    chunk = stream.read(32 - len(ticket))
                    if not chunk:
                        raise EOFError("short ticket")
                    ticket.extend(chunk)
            if not secrets.compare_digest(ticket, bytes.fromhex(self.ticket)):
                link.close()
                raise ValueError("wrong branch")
            link.sendall(b"+")
            self.attach(link)


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            result = {"value": guest.call(*json.loads(self.rfile.readline()))}
        except Exception as exc:
            result = {"error": str(exc)}
        self.wfile.write(json.dumps(result).encode() + b"\n")


if __name__ == "__main__":
    if sys.argv[1] == "rpc":
        with socket.create_connection(CONTROL, timeout=25) as sock:
            sock.sendall(json.dumps(sys.argv[2:]).encode() + b"\n")
            print(sock.makefile().readline())
    else:
        guest = Guest(sys.argv[1], bind="0.0.0.0", debit=debit_from_env(),
                      dbname="postgres", user="postgres")
        with socketserver.TCPServer(CONTROL, Handler) as server:
            server.serve_forever()
