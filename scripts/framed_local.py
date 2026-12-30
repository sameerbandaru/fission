"""F91 loopback framed guest process. Each local universe owns a separate database.

The parent sends JSON lines over stdin. Seal calls must run concurrently.
Only lines prefixed with F91 are RPC replies (pg_ctl also writes stdout).
"""
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Lock

import psycopg
from psycopg import sql

from contention_guest import ContentionGuest, reconnect_multi
from probe import cluster


def serve():
    groups = {}
    output = Lock()
    with ExitStack() as stack:
        port, params = stack.enter_context(cluster())
        admin = stack.enter_context(psycopg.connect(port=port, **params))

        def execute(group, role, op, args):
            if op == "create":
                if group in groups:
                    raise ValueError("duplicate local group")
                admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(group)))
                conn = dict(port=port, user=params["user"], password=params["password"], dbname=group)
                db = ContentionGuest("db", transport="framed", **conn)
                apps = {sid: ContentionGuest("app", session_id=sid, transport="framed", **conn)
                        for sid in ("app-a", "app-b")}
                # ExitStack unwinds B, A, then DB. Stop the waiter before the
                # blocker releases its lock, even when the test fails early.
                for guest in [db, *apps.values()]:
                    stack.callback(guest.close)
                groups[group] = {"db": db, **apps}
            guests = groups[group]
            if op in ("create", "link"):
                return reconnect_multi(guests["db"], {k: guests[k] for k in ("app-a", "app-b")})
            return guests[role].call(op, *args)

        def respond(message):
            seq, *request = message
            try:
                reply = json.dumps([seq, None, execute(*request)])
            except Exception as exc:
                reply = json.dumps([seq, f"{type(exc).__name__}: {exc}", None])
            with output:
                print("F91 " + reply, flush=True)

        with ThreadPoolExecutor(8) as pool:
            for line in sys.stdin:
                pool.submit(respond, json.loads(line))


if __name__ == "__main__":
    serve()
