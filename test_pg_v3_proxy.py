"""F61: Unit tests and real unmodified `psql` integration test for pg_v3_proxy."""
import os
import secrets
import socket
import subprocess
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

import psycopg

from pg_v3_protocol import PgV3StreamParser, PgWireState, PROTOCOL_V3_CODE, SSL_REQUEST_CODE
from pg_v3_proxy import TransparentPgV3Proxy
from probe import cluster
import struct


def _free_port():
    with socket.create_server(("127.0.0.1", 0)) as s:
        return s.getsockname()[1]


class TestPgV3Parser(unittest.TestCase):
    def test_parses_startup_backend_key_command_and_ready_for_query(self):
        state = PgWireState()
        fe = PgV3StreamParser("frontend", state)
        be = PgV3StreamParser("backend", state)

        # SSLRequest followed by StartupMessage
        fe.feed(struct.pack("!II", 8, SSL_REQUEST_CODE))
        self.assertFalse(state.startup_done)
        be.feed(b"N")
        fe.feed(struct.pack("!II", 12, PROTOCOL_V3_CODE) + b"user")
        self.assertTrue(state.startup_done)

        # BackendKeyData ('K'): pid=4242, secret=99
        be.feed(b"K" + struct.pack("!III", 12, 4242, 99))
        self.assertEqual(state.backend_pid, 4242)

        # Query ('Q') marks query in flight
        fe.feed(b"Q" + struct.pack("!I", 10) + b"BEGIN\x00")
        self.assertTrue(state.query_in_flight)

        # CommandComplete ('C') + ReadyForQuery ('Z', 'T' = in transaction)
        cmd = b"BEGIN\x00"
        be.feed(b"C" + struct.pack("!I", 4 + len(cmd)) + cmd)
        be.feed(b"Z" + struct.pack("!Ic", 5, b"T"))
        self.assertEqual(state.last_command_tag, "BEGIN")
        self.assertEqual(state.tx_state, "T")
        self.assertFalse(state.query_in_flight)

        # Split chunk boundary test
        full_z = b"Z" + struct.pack("!Ic", 5, b"I")
        be.feed(full_z[:2])
        be.feed(full_z[2:])
        self.assertEqual(state.tx_state, "I")


class TestTransparentProxyRealPsql(unittest.TestCase):
    def test_unmodified_psql_survives_framed_cutover_mid_transaction(self):
        with cluster() as (pg_port, params):
            observer = psycopg.connect(
                host="127.0.0.1", port=pg_port, user=params["user"],
                password=params["password"], dbname=params["dbname"], autocommit=True,
            )
            observer.execute("CREATE TABLE account(id int primary key, balance int not null)")
            observer.execute("INSERT INTO account VALUES (1, 1000)")

            client_port = _free_port()
            db_proxy = TransparentPgV3Proxy("db", pg_port=pg_port, data_port=0)
            app_proxy = TransparentPgV3Proxy("app", local_listen_port=client_port)
            psql = None
            try:
                t1 = secrets.token_hex(32)
                data_port = db_proxy.call("listen", t1, False)["port"]
                app_proxy.call("join", "127.0.0.1", data_port, t1, False)

                env = os.environ.copy()
                env["PGPASSWORD"] = params["password"]
                psql = subprocess.Popen(
                    ["psql", "-h", "127.0.0.1", "-p", str(client_port), "-U", params["user"], "-d", params["dbname"], "-v", "ON_ERROR_STOP=1", "-q", "-t", "-A"],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=env,
                    bufsize=1,
                )
                app_proxy.call("wait_client")
                db_proxy.call("wait_attached")

                # Drive unmodified psql into an open transaction
                psql.stdin.write("BEGIN;\n")
                psql.stdin.write("UPDATE account SET balance = balance - 100 WHERE id = 1;\n")
                psql.stdin.write("SELECT balance FROM account WHERE id = 1;\n")
                psql.stdin.flush()
                inside_bal = psql.stdout.readline().strip()
                self.assertEqual(inside_bal, "900")
                self.assertEqual(observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0], 1000)

                # Wait briefly for ReadyForQuery('T') byte to be parsed
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline and app_proxy.status()["wire"]["txState"] != "T":
                    time.sleep(0.02)
                st = app_proxy.status()
                self.assertEqual(st["wire"]["txState"], "T")
                self.assertIsNotNone(st["wire"]["backendPid"])

                # Pause & checkpoint BOTH proxies concurrently (advance epoch 1 -> 2)
                with ThreadPoolExecutor(2) as pool:
                    fa = pool.submit(app_proxy.call, "checkpoint", 2, False)
                    fd = pool.submit(db_proxy.call, "checkpoint", 2, False)
                    app_cut, db_cut = fa.result(), fd.result()
                self.assertEqual(app_cut["wire"]["txState"], "T")
                self.assertEqual(app_cut["channel"]["sentOffset"], db_cut["channel"]["receivedOffset"])

                # Verify stale-epoch rejection & duplicate suppression before resume
                self.assertTrue(db_proxy.call("inject_stale_epoch", 1, 1)["rejected"])
                self.assertFalse(db_proxy.call("inject_duplicate", 2, 1)["delivered"])

                # Replace TCP link transparently underneath unmodified psql!
                t2 = secrets.token_hex(32)
                db_proxy.call("listen", t2, True)
                app_proxy.call("join", "127.0.0.1", data_port, t2, True)
                db_proxy.call("wait_attached")

                # Same unmodified psql process commits without reconnecting!
                psql.stdin.write("COMMIT;\n")
                psql.stdin.write("SELECT balance FROM account WHERE id = 1;\n")
                psql.stdin.flush()
                after_bal = psql.stdout.readline().strip()
                self.assertEqual(after_bal, "900")
                self.assertEqual(observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0], 900)
                psql.stdin.write("\\q\n")
                psql.stdin.flush()
                psql.wait(timeout=5)
                self.assertEqual(psql.returncode, 0)
            finally:
                if psql and psql.poll() is None:
                    psql.kill()
                observer.close()
                app_proxy.close()
                db_proxy.close()


if __name__ == "__main__":
    unittest.main()
