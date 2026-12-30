"""Local transport for the same guest commands used by the Virtax driver."""
import json
import secrets
import sys

import psycopg
from psycopg import sql

from payment_lab import LabGuest
from probe import cluster


def serve(port, params):
    pair = {}
    with psycopg.connect(port=port, **params) as admin:
        params = {k: v for k, v in params.items()
                  if k not in ("host", "autocommit", "connect_timeout", "sslmode")}
        for line in sys.stdin:
            try:
                role, op, *args = json.loads(line)
                if op == "create":
                    if pair:
                        raise RuntimeError("pair still running")
                    schema = "lab_" + secrets.token_hex(8)
                    admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
                    for name in ("db", "app"):
                        pair[name] = LabGuest(name, port=port, debit=args[0],
                                             **{**params, "options": f"-c search_path={schema} -c statement_timeout=5000"})
                    value = True
                elif op == "close":
                    for name in ("app", "db"):
                        if name in pair:
                            pair.pop(name).close()
                    value = True
                else:
                    value = pair[role].call(op, *args)
                print(json.dumps({"value": value}), flush=True)
            except Exception as exc:
                print(json.dumps({"error": type(exc).__name__, "operation": op}), flush=True)


if __name__ == "__main__":
    with cluster() as args:
        serve(*args)
