"""Run against a private temporary PostgreSQL cluster only."""
import secrets
import socket
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import psycopg

from relay import Relay, verify

HOST = "127.0.0.1"


def listen():
    sock = socket.create_server((HOST, 0))
    sock.settimeout(8)
    return sock


@contextmanager
def cluster():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        data = root / "pg"
        password = secrets.token_hex(24)
        key = root / "key"
        key.write_text(password + "\n")
        subprocess.run(["initdb", "-D", data, "-U", "probe", "-A", "scram-sha-256",
                        "--pwfile", key, "--no-locale", "-E", "UTF8"], check=True,
                       stdout=subprocess.DEVNULL)
        key.unlink()
        with listen() as reservation:
            port = reservation.getsockname()[1]
        ctl = ["pg_ctl", "-D", data, "-w"]
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"\nlisten_addresses = '{HOST}'\nport = {port}\nunix_socket_directories = ''\n")
        log = root / "pg.log"
        try:
            subprocess.run([*ctl, "-l", log, "start"], check=True)
        except subprocess.CalledProcessError:
            if log.exists():
                print(log.read_text(errors="replace"))
            raise
        try:
            yield port, dict(host=HOST, user="probe", password=password, dbname="postgres",
                             autocommit=True, connect_timeout=8, sslmode="disable",
                             options="-c statement_timeout=5000")
        finally:
            subprocess.run([*ctl, "-m", "immediate", "stop"], check=True)


def bridge(app, db):
    with listen() as server:
        link = socket.create_connection(server.getsockname(), timeout=5)
        db.attach(server.accept()[0])
        app.attach(link)
        return server.getsockname()[1]


def check(actual, expected):
    if actual != expected:
        raise AssertionError(f"{actual!r} != {expected!r}")


def run(port, params):
    with listen() as frontend, socket.create_connection((HOST, port), timeout=5) as backend, psycopg.connect(port=port, **params) as observer, ThreadPoolExecutor(1) as pool:
        observer.execute("CREATE TABLE account(balance int)")
        observer.execute("INSERT INTO account VALUES (1000)")
        pending = pool.submit(psycopg.connect, port=frontend.getsockname()[1], **params)
        with frontend.accept()[0] as local:
            app, db = Relay(local, "app"), Relay(backend, "db")
            previous = bridge(app, db)
            with pending.result() as client:
                client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
                evidence = "SELECT pg_backend_pid(), pg_current_xact_id()::text, token, balance FROM proof, account"
                balance = "SELECT balance FROM account"
                for epoch, (action, expected) in enumerate([
                    ("commit", 900), ("rollback", 1000), ("extra", 700)
                ], 1):
                    observer.execute("UPDATE account SET balance=1000")
                    client.execute("BEGIN")
                    client.execute("UPDATE account SET balance=balance-100")
                    before = client.execute(evidence).fetchone()
                    check(before[-1], 900)
                    check(observer.execute(balance).fetchone(), (1000,))
                    # No new requests until both sides have exchanged FINs.
                    app.arm(epoch, epoch, "db")
                    db.arm(epoch, epoch, "app")
                    left, right = app.seal(epoch), db.seal(epoch)
                    verify(epoch, left, right)
                    current = bridge(app, db)
                    check(client.execute(evidence).fetchone(), before)
                    check(observer.execute(balance).fetchone(), (1000,))
                    if action == "extra":
                        client.execute("UPDATE account SET balance=balance-200")
                    client.execute("ROLLBACK" if action == "rollback" else "COMMIT")
                    check(observer.execute(balance).fetchone(), (expected,))
                    print(f"PASS {action} pid={before[0]} xid={before[1]} token={before[2]} "
                          f"link={previous}->{current} bytes={left.sent}/{left.received} balance={expected}")
                    previous = current
                app.arm(4, 4, "db")
                db.arm(4, 4, "app")
                verify(4, app.seal(4), db.seal(4))


if __name__ == "__main__":
    with cluster() as args:
        run(*args)
