"""Exercise the guest commands against PostgreSQL without a VM."""
import secrets

import psycopg
from psycopg import sql

from guest import Guest, HOME
from probe import cluster, check
from relay import Boundary, verify


def _base_params(params):
    base = dict(params)
    for key in ("host", "port", "autocommit", "connect_timeout", "sslmode"):
        base.pop(key, None)
    return base


def _fresh_database(port, base):
    name = f"fission_smoke_{secrets.token_hex(8)}"
    admin = psycopg.connect(
        host=HOME,
        port=port,
        autocommit=True,
        connect_timeout=8,
        sslmode="disable",
        **base,
    )
    try:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    finally:
        admin.close()
    return name


def _close_guest(guest):
    for attr in ("client", "observer"):
        conn = getattr(guest, attr, None)
        if conn is not None:
            conn.close()
    relay = getattr(guest, "relay", None)
    if relay is not None:
        relay.local.close()


def exercise(port, params, debit):
    base = _base_params(params)
    dbname = _fresh_database(port, base)
    case_params = dict(base)
    case_params["dbname"] = dbname
    db = Guest("db", port, **case_params)
    app = None
    try:
        app = Guest("app", debit=debit, **case_params)
        expected = 1000 - debit
        saved = None
        for epoch in (1, 2):
            ticket = secrets.token_hex(32)
            db.call("listen", ticket)
            app.call("join", HOME, ticket)
            db.call("joined")
            proof = app.call("inspect")
            print(debit, epoch, proof)
            check(sorted(proof), sorted([
                "version", "appPid", "nonce", "backendPid",
                "xid", "tempUuid", "balance",
            ]))
            check(proof["version"], 1)
            check(isinstance(proof["xid"], str), True)
            check(proof["balance"], expected)
            check(db.call("balance"), 1000)
            if epoch == 1:
                saved = proof
            else:
                check(saved, proof)
                app.call("commit")
                check(db.call("balance"), expected)
            cut = epoch + 10
            app.call("arm", cut, epoch, "db")
            db.call("arm", cut, epoch, "app")
            try:
                app.call("inspect")
            except ValueError:
                pass
            else:
                raise AssertionError("admission remained open")
            left = Boundary(**app.call("seal", cut))
            right = Boundary(**db.call("seal", cut))
            verify(cut, left, right)
            print(left, right)
    finally:
        if app is not None:
            _close_guest(app)
        _close_guest(db)


def smoke(port, params):
    for debit in (100, 125):
        exercise(port, params, debit)


if __name__ == "__main__":
    with cluster() as args:
        smoke(*args)
