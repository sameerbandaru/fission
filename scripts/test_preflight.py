import contextlib
import io
import os
import subprocess
import unittest
from unittest import mock

try:
    from scripts import preflight
except ModuleNotFoundError:
    import preflight


@contextlib.contextmanager
def local_checks_ok():
    names = (
        "check_node",
        "check_npm",
        "check_python",
        "check_psycopg",
        "check_postgres_tool",
        "check_port",
    )
    with contextlib.ExitStack() as stack:
        for name in names:
            stack.enter_context(
                mock.patch.object(
                    preflight,
                    name,
                    return_value=preflight.Check(name, True, "ok"),
                )
            )
        yield


class PreflightTests(unittest.TestCase):
    def test_live_output_never_prints_secret_values(self):
        env = {
            "VIRTAX_API": "https://api.invalid/secret-path",
            "VIRTAX_API_KEY": "do-not-print-this-key",
            "FISSION_IMAGE": "registry.invalid/fission:private-tag",
        }
        stdout = io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), local_checks_ok():
            with contextlib.redirect_stdout(stdout):
                code = preflight.main(["--live"])

        output = stdout.getvalue()
        self.assertEqual(code, 0, output)
        for value in env.values():
            self.assertNotIn(value, output)
        for variable in preflight.LIVE_VARS:
            self.assertIn(f"config {variable}", output)

    def test_live_reports_missing_config_without_leaking_values(self):
        env = {
            "VIRTAX_API": "https://api.invalid/secret-path",
            "VIRTAX_API_KEY": "do-not-print-this-key",
        }
        stdout = io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), local_checks_ok():
            with contextlib.redirect_stdout(stdout):
                code = preflight.main(["--live"])

        output = stdout.getvalue()
        self.assertNotEqual(code, 0)
        self.assertIn("config FISSION_IMAGE", output)
        self.assertIn("FISSION_IMAGE is not set", output)
        for value in env.values():
            self.assertNotIn(value, output)

    def test_older_versions_fail(self):
        node_version = subprocess.CompletedProcess(
            [], 0, stdout="v20.11.0\n", stderr=""
        )
        with mock.patch.object(preflight.shutil, "which", return_value="node"), mock.patch.object(
            preflight.subprocess, "run", return_value=node_version
        ):
            node = preflight.check_node()
        self.assertFalse(node.ok)
        self.assertIn("Node.js 22+", node.detail)

        postgres_version = subprocess.CompletedProcess(
            [], 0, stdout="initdb (PostgreSQL) 14.10\n", stderr=""
        )
        with mock.patch.object(preflight.shutil, "which", return_value="initdb"), mock.patch.object(
            preflight.subprocess, "run", return_value=postgres_version
        ):
            postgres = preflight.check_postgres_tool("initdb")
        self.assertFalse(postgres.ok)
        self.assertIn("14.10", postgres.detail)
        self.assertIn("PostgreSQL 15+", postgres.detail)

        python = preflight.check_python((3, 10, 14))
        self.assertFalse(python.ok)
        self.assertIn("Python 3.11+", python.detail)

    def test_missing_commands_fail(self):
        with mock.patch.object(preflight.shutil, "which", return_value=None):
            results = {
                "node": preflight.check_node(),
                "npm": preflight.check_npm(),
                "initdb": preflight.check_postgres_tool("initdb"),
                "pg_ctl": preflight.check_postgres_tool("pg_ctl"),
            }
        for command, result in results.items():
            with self.subTest(command=command):
                self.assertFalse(result.ok)
                self.assertIn(command, result.detail)
                self.assertIn("PATH", result.detail)

    def test_missing_psycopg_fails(self):
        with mock.patch.object(preflight.importlib.util, "find_spec", return_value=None):
            result = preflight.check_psycopg()
        self.assertFalse(result.ok)
        self.assertIn("pip install", result.detail)

    def test_busy_port_fails(self):
        sock = mock.Mock()
        sock.bind.side_effect = OSError("address already in use")
        with mock.patch.object(preflight.socket, "socket", return_value=sock):
            result = preflight.check_port()
        self.assertFalse(result.ok)
        self.assertIn("7811", result.name)
        sock.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
