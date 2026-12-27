#!/usr/bin/env python3
"""Verify a local FISSION image using disposable Docker containers."""
import json
import secrets
import subprocess
import sys
import time

TIMEOUT = 45
START_TIMEOUT = 120
REMOVE_TIMEOUT = 90

class CheckError(Exception):
    pass


def run(*args, timeout=TIMEOUT):
    try:
        p = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired):
        raise CheckError("docker invocation failed") from None
    if p.returncode:
        raise CheckError("docker invocation failed")
    return p.stdout.strip()


def rpc(cid, *args, timeout=TIMEOUT):
    try:
        obj = json.loads(run("docker", "exec", cid, "python3", "guest.py", "rpc", *args, timeout=timeout))
    except Exception:
        raise CheckError("bad rpc response") from None
    if "error" in obj:
        raise CheckError("rpc error")
    return obj["value"]


def wait_rpc(cid, role, deadline):
    while time.monotonic() < deadline:
        try:
            if rpc(cid, "ping", timeout=min(5, max(1, deadline - time.monotonic()))) == role:
                return
        except CheckError:
            time.sleep(0.5)
    raise CheckError("ping timeout")


def bridge(db_id, app_id, db_name):
    ticket = secrets.token_hex(32)
    rpc(db_id, "listen", ticket)
    rpc(app_id, "join", db_name, ticket)
    rpc(db_id, "joined")


def seal(app_id, db_id):
    for cid, peer in [(app_id, "db"), (db_id, "app")]:
        state = rpc(cid, "arm", "1", "1", peer)
        if state["phase"] != "armed":
            raise CheckError("guest failed to arm")
    a = rpc(app_id, "seal", "1")
    b = rpc(db_id, "seal", "1")
    if a["role"] != "app" or b["role"] != "db" or a["generation"] != b["generation"]:
        raise CheckError("wrong participant")
    if (a["epoch"] != 1 or b["epoch"] != 1 or a["sent"] != b["received"]
            or b["sent"] != a["received"] or min(a["sent"], b["sent"]) <= 0):
        raise CheckError("inconsistent relay boundary")


def check(tag):
    if not tag or tag.startswith("-"):
        raise CheckError("invalid tag")
    info = run("docker", "image", "inspect", "--format", "{{.Id}} {{.Architecture}}", tag).split()
    if len(info) != 2:
        raise CheckError("bad image inspect")
    print(f"local_id={info[0]} architecture={info[1]}")
    suffix = secrets.token_hex(8)
    net_name, db_name, app_name = f"fission-net-{suffix}", f"fission-db-{suffix}", f"fission-app-{suffix}"
    net_id = db_id = app_id = None
    try:
        net_id = run("docker", "network", "create", "--internal", net_name, timeout=20)
        db_id = run("docker", "run", "--pull=never", "-d", "--network", net_id, "--name", db_name, "-e", "ROLE=db", info[0], timeout=30)
        app_id = run("docker", "run", "--pull=never", "-d", "--network", net_id, "--name", app_name, "-e", "ROLE=app", info[0], timeout=30)
        deadline = time.monotonic() + START_TIMEOUT
        wait_rpc(db_id, "db", deadline)
        wait_rpc(app_id, "app", deadline)
        if rpc(db_id, "balance") != 1000:
            raise CheckError("initial balance")
        bridge(db_id, app_id, db_name)
        proof = rpc(app_id, "inspect")
        if proof.get("version") != 1 or proof.get("balance") != 900:
            raise CheckError("initial proof")
        seal(app_id, db_id)
        bridge(db_id, app_id, db_name)
        if rpc(app_id, "inspect") != proof:
            raise CheckError("proof changed")
        if rpc(db_id, "balance") != 1000:
            raise CheckError("uncommitted debit visible")
        rpc(app_id, "commit")
        if rpc(db_id, "balance") != 900:
            raise CheckError("final balance")
    finally:
        remaining = []
        for rid, cmd in ((app_id, ("rm", "-f")), (db_id, ("rm", "-f")),
                         (net_id, ("network", "rm"))):
            if rid:
                try:
                    run("docker", *cmd, rid, timeout=REMOVE_TIMEOUT)
                except CheckError:
                    remaining.append(rid)
        if remaining:
            raise CheckError("check cleanup for " + ", ".join(remaining))
    print("PASS app and db, session continuity, 1000 -> 900, Docker teardown")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: check_image.py IMAGE_TAG", file=sys.stderr)
        sys.exit(2)
    try:
        check(sys.argv[1])
    except CheckError as exc:
        print(f"check failed: {exc}", file=sys.stderr)
        sys.exit(1)
    except Exception:
        print("check failed", file=sys.stderr)
        sys.exit(1)
