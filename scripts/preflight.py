#!/usr/bin/env python3
"""Check local FISSION prerequisites and optional live config presence."""

import argparse
import importlib.util
import os
import re
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass

NODE_MIN = 22
PYTHON_MIN = (3, 11)
POSTGRES_MIN = 15
SMOKE_PORT = 7811
LOOPBACK = "127.0.0.1"
LIVE_VARS = ("VIRTAX_API", "VIRTAX_API_KEY", "FISSION_IMAGE")
COMMAND_TIMEOUT_SECONDS = 10


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def _run_version(executable):
    label = os.path.basename(executable) or executable
    try:
        completed = subprocess.run(
            [executable, "--version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=COMMAND_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return None, f"could not run {label} --version: {exc}"

    if completed.returncode != 0:
        return None, f"{label} --version failed with exit code {completed.returncode}"

    output = (completed.stdout or completed.stderr or "").strip()
    if not output:
        return None, f"{label} --version returned no version"
    return output, None


def check_node():
    name = f"Node.js >= {NODE_MIN}"
    executable = shutil.which("node")
    if executable is None:
        return Check(name, False, f"node not found on PATH; install Node.js {NODE_MIN}+")

    output, error = _run_version(executable)
    if error:
        return Check(name, False, error)

    match = re.search(r"v?(\d+)\.(\d+)\.(\d+)", output)
    if match is None:
        return Check(
            name,
            False,
            f"could not determine Node.js version; install Node.js {NODE_MIN}+ and check PATH",
        )

    major = int(match.group(1))
    if major < NODE_MIN:
        return Check(name, False, f"found {output}; install Node.js {NODE_MIN}+")
    return Check(name, True, output)


def check_npm():
    if shutil.which("npm") is None:
        return Check(
            "npm",
            False,
            f"npm not found on PATH; install Node.js {NODE_MIN}+ (includes npm)",
        )
    return Check("npm", True, "found on PATH")


def check_python(version_info=None):
    info = sys.version_info if version_info is None else version_info
    version = f"{info[0]}.{info[1]}.{info[2]}"
    name = f"Python >= {PYTHON_MIN[0]}.{PYTHON_MIN[1]}"
    if (info[0], info[1]) < PYTHON_MIN:
        return Check(
            name,
            False,
            f"found Python {version}; install Python {PYTHON_MIN[0]}.{PYTHON_MIN[1]}+",
        )
    return Check(name, True, f"Python {version}")


def check_psycopg():
    try:
        installed = importlib.util.find_spec("psycopg") is not None
    except (ImportError, AttributeError, ValueError):
        installed = False

    if not installed:
        return Check(
            "psycopg",
            False,
            "psycopg not installed; run `python -m pip install -r requirements.txt` in your virtual environment",
        )
    return Check("psycopg", True, "installed")


def check_postgres_tool(tool):
    name = f"{tool} >= {POSTGRES_MIN}"
    executable = shutil.which(tool)
    if executable is None:
        return Check(
            name,
            False,
            f"{tool} not found on PATH; install PostgreSQL {POSTGRES_MIN}+ and add its bin directory to PATH",
        )

    output, error = _run_version(executable)
    if error:
        return Check(name, False, error)

    match = re.search(r"\(PostgreSQL\)\s+(\d+)", output)
    if match is None:
        match = re.search(r"\b(\d+)(?:\.\d+)?\b", output)
    if match is None:
        return Check(
            name,
            False,
            f"could not determine {tool} version; install PostgreSQL {POSTGRES_MIN}+",
        )

    major = int(match.group(1))
    if major < POSTGRES_MIN:
        return Check(name, False, f"found {output}; install PostgreSQL {POSTGRES_MIN}+")
    return Check(name, True, output)


def check_port(host=LOOPBACK, port=SMOKE_PORT):
    name = f"port {port} on {host}"
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    except OSError as exc:
        return Check(name, False, f"could not check port {port}: {exc}")

    try:
        if sys.platform != "win32":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, port))
    except OSError:
        return Check(
            name,
            False,
            f"port {port} is unavailable on {host}; stop the process using it",
        )
    finally:
        sock.close()
    return Check(name, True, "available")


def check_live_config(environ=None):
    env = os.environ if environ is None else environ
    checks = []
    for variable in LIVE_VARS:
        value = env.get(variable)
        if value is None or not value.strip():
            checks.append(
                Check(
                    f"config {variable}",
                    False,
                    f"{variable} is not set; export {variable} before live operations",
                )
            )
        else:
            checks.append(Check(f"config {variable}", True, "present"))
    return checks


def run_checks(live=False):
    checks = [
        check_node(),
        check_npm(),
        check_python(),
        check_psycopg(),
        check_postgres_tool("initdb"),
        check_postgres_tool("pg_ctl"),
        check_port(),
    ]
    if live:
        checks.extend(check_live_config())
    return checks


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check local prerequisites for FISSION."
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="also verify required live configuration variables are present",
    )
    args = parser.parse_args(argv)

    checks = run_checks(live=args.live)
    failed = 0
    for check in checks:
        status = "OK" if check.ok else "FAIL"
        print(f"[{status}] {check.name}: {check.detail}")
        if not check.ok:
            failed += 1

    if failed:
        print(f"Preflight failed: {failed} requirement(s) not met.")
        return 1

    print("Preflight passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
