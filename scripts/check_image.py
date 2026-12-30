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


def check(tag, *, fault=None, policy=None):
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
        if fault:
            ticket = secrets.token_hex(32)
            rpc(db_id, "prepare", ticket, str(proof["backendPid"]))
            result = rpc(app_id, "finish", fault, policy, db_name, ticket)
            before = rpc(db_id, "recover")
            after = rpc(db_id, "observe")
            applied = int(fault == "response-loss")
            count = 1 + int(applied and policy == "blind")
            if (before["balance"] != 1000 - 100 * applied or len(before["effects"]) != applied
                    or len(after["effects"]) != count or after["balance"] != 1000 - 100 * count
                    or result["history"][1]["result"] != "connection-lost"
                    or result["wire"]["delivered"] or result["wire"]["commitComplete"] != bool(applied)):
                raise CheckError("fault or recovery mismatch")
            print(fault, policy, before["balance"], after["balance"])
        else:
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
    print("PASS app and db, session continuity, Docker teardown")



def rpc_contention(cid, *args, timeout=TIMEOUT):
    try:
        obj = json.loads(run(
            "docker", "exec", cid, "python3", "contention_guest.py", "rpc", *args,
            timeout=timeout,
        ))
    except Exception:
        raise CheckError("bad contention rpc response") from None
    if "error" in obj:
        raise CheckError("contention rpc error")
    return obj["value"]


def wait_contention_ping(cid, role, session_id, deadline):
    while time.monotonic() < deadline:
        try:
            answer = rpc_contention(cid, "ping", timeout=min(5, max(1, deadline - time.monotonic())))
            if isinstance(answer, dict) and answer.get("role") == role and answer.get("sessionId") == session_id:
                return
        except CheckError:
            time.sleep(0.5)
    raise CheckError("contention ping timeout")


def check_phase7(tag):
    if not tag or tag.startswith("-"):
        raise CheckError("invalid tag")
    info = run("docker", "image", "inspect", "--format", "{{.Id}} {{.Architecture}}", tag).split()
    if len(info) != 2:
        raise CheckError("bad image inspect")
    suffix = secrets.token_hex(8)
    net_name = f"fission7-net-{suffix}"
    names = {role: f"fission7-{role}-{suffix}" for role in ("db", "app-a", "app-b")}
    net_id = None
    ids = {}
    try:
        net_id = run("docker", "network", "create", "--internal", net_name, timeout=20)
        for role, cid_name in names.items():
            env_role = "db" if role == "db" else "app"
            ids[role] = run(
                "docker", "run", "--pull=never", "-d", "--network", net_id, "--name", cid_name,
                "-e", f"ROLE={env_role}", "-e", f"SESSION_ID={role}",
                "-e", "FISSION_TRANSPORT=framed", info[0], timeout=30,
            )
        deadline = time.monotonic() + START_TIMEOUT
        wait_contention_ping(ids["db"], "db", "db", deadline)
        wait_contention_ping(ids["app-a"], "app", "app-a", deadline)
        wait_contention_ping(ids["app-b"], "app", "app-b", deadline)
        if rpc_contention(ids["db"], "balance") != 1000:
            raise CheckError("initial balance")
        for sid in ("app-a", "app-b"):
            ticket = secrets.token_hex(32)
            listen = rpc_contention(ids["db"], "listen_session", sid, ticket)
            port = listen.get("port") if isinstance(listen, dict) else None
            if not port:
                raise CheckError("missing framed listen port")
            rpc_contention(ids[sid], "join_session", names["db"], str(port), ticket)
            attached = rpc_contention(ids["db"], "wait_attached", sid)
            if attached.get("phase") != "open":
                raise CheckError("framed session did not attach")
            status = rpc_contention(ids[sid], "status")
            if status.get("relay", {}).get("phase") != "open" or status["relay"].get("generation") != 1:
                raise CheckError("framed app status invalid")
        debit = rpc_contention(ids["app-a"], "debit_sync", "100")
        if debit.get("balance") != 900 or rpc_contention(ids["db"], "balance") != 1000:
            raise CheckError("framed debit proof")
        receipts = rpc_contention(ids["db"], "framed_receipts")
        if set(receipts.keys()) != {"app-a", "app-b"}:
            raise CheckError("framed receipts missing sessions")
        print("PASS framed contention db, app-a and app-b, guest packaging and teardown")
    finally:
        remaining = []
        for rid in ids.values():
            try:
                run("docker", "rm", "-f", rid, timeout=REMOVE_TIMEOUT)
            except CheckError:
                remaining.append(rid)
        if net_id:
            try:
                run("docker", "network", "rm", net_id, timeout=REMOVE_TIMEOUT)
            except CheckError:
                remaining.append(net_id)
        if remaining:
            raise CheckError("phase7 cleanup for " + ", ".join(remaining))

if __name__ == "__main__":
    if len(sys.argv) not in (2, 3) or (len(sys.argv) == 3 and sys.argv[2] not in ("--phase5", "--phase7")):
        print("usage: check_image.py IMAGE_TAG [--phase5|--phase7]", file=sys.stderr)
        sys.exit(2)
    try:
        if len(sys.argv) == 3 and sys.argv[2] == "--phase7":
            check_phase7(sys.argv[1])
        elif len(sys.argv) == 3:
            for fault, policy in (("request-loss", "blind"), ("response-loss", "blind"),
                                  ("response-loss", "keyed")):
                check(sys.argv[1], fault=fault, policy=policy)
        else:
            check(sys.argv[1])
    except CheckError as exc:
        print(f"check failed: {exc}", file=sys.stderr)
        sys.exit(1)
    except Exception:
        print("check failed", file=sys.stderr)
        sys.exit(1)
