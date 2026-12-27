"""Concurrent CLI + web console integration test for FISSION (F26).

Starts scripts/console_test_server.mjs with a temporary store and short
capture/decision delays, keeps a headless Chromium page open on the console,
and drives the CLI as subprocesses against the same coordinator.

Covers:
1. Double-clicking the in-page confirmation dispatches one decision.
2. Two competing CLI decisions with the same expectedRevision: one wins, one
   exits 4, and only one dispatch happens.
3. SSE event ordering across live CLI mutations and the comparison panel.
4. Browser offline/online reconnect: stale confirmation is cleared with a
   visible notice, controls are disabled while offline, event seqs continue
   strictly increasing, and the CLI decision is dispatched once.
5. A stale --expected-revision from the CLI is rejected with exit 4 and no
   dispatch.
6. Two concurrent captures with the same requestId create one operation and
   one dispatch.

Every test asserts that the page only issues same-origin requests and that the
session secret never appears in a URL or CLI output.

Run with: python -m unittest scripts.test_concurrent -v
"""

import json
import os
import shutil
import subprocess
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parent.parent
SERVER_SCRIPT = ROOT / "scripts" / "console_test_server.mjs"
CLI_SCRIPT = ROOT / "server" / "cli" / "cli.mjs"
CAPTURE_DELAY_MS = 300
DECISION_DELAY_MS = 400

# Never route loopback API calls through an environment proxy.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class ConsoleServer:
    """Subprocess wrapper around scripts/console_test_server.mjs."""

    def __init__(self, store_path, capture_delay_ms=CAPTURE_DELAY_MS, decision_delay_ms=DECISION_DELAY_MS):
        self.proc = subprocess.Popen(
            [
                "node",
                str(SERVER_SCRIPT),
                "--store",
                str(store_path),
                "--capture-delay-ms",
                str(capture_delay_ms),
                "--decision-delay-ms",
                str(decision_delay_ms),
            ],
            cwd=str(ROOT),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        line = self.proc.stdout.readline()
        if not line:
            stderr = ""
            try:
                stderr = self.proc.stderr.read()
            except Exception:
                pass
            self.terminate()
            raise RuntimeError(f"console test server did not start: {stderr.strip()}")
        info = json.loads(line)
        self.url = info["url"]
        self.secret = info["secret"]
        self._stopped = False

    def terminate(self, graceful=False):
        if self._stopped:
            return
        self._stopped = True
        try:
            if self.proc.poll() is None:
                if graceful and self.proc.stdin is not None:
                    try:
                        self.proc.stdin.close()
                    except Exception:
                        pass
                    try:
                        self.proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        pass
                if self.proc.poll() is None:
                    self.proc.terminate()
                    try:
                        self.proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        self.proc.kill()
                        self.proc.wait(timeout=5)
        finally:
            for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
                try:
                    if stream is not None:
                        stream.close()
                except Exception:
                    pass


def api_call(server, method, path, body=None):
    data = None
    headers = {"X-Fission-Secret": server.secret, "Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(server.url + path, data=data, method=method, headers=headers)
    with _OPENER.open(request, timeout=10) as response:
        return response.status, json.loads(response.read().decode("utf-8"))


class ConcurrentCliConsoleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.playwright = sync_playwright().start()
        cls.browser = cls.playwright.chromium.launch(headless=True)

    @classmethod
    def tearDownClass(cls):
        try:
            cls.browser.close()
        finally:
            cls.playwright.stop()

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="fission-concurrent-")
        self.server = ConsoleServer(Path(self.tmpdir) / "store.sqlite")
        self.requests = []
        self.page_errors = []
        self.context = self.browser.new_context(viewport={"width": 1440, "height": 900})
        self.page = self.context.new_page()
        self._track(self.page)

    def tearDown(self):
        try:
            self.context.close()
        finally:
            try:
                self.server.terminate(graceful=True)
            finally:
                shutil.rmtree(self.tmpdir, ignore_errors=True)

    # -- helpers -----------------------------------------------------------

    def _track(self, page):
        page.on("request", lambda request: self.requests.append((request.method, request.url)))
        page.on("pageerror", lambda error: self.page_errors.append(str(error)))

    def _cli_env(self):
        env = os.environ.copy()
        env["FISSION_URL"] = self.server.url
        env["FISSION_SECRET"] = self.server.secret
        return env

    def _cli_command(self, args):
        return ["node", str(CLI_SCRIPT), *args, "--json"]

    def run_cli(self, *args, timeout=30):
        proc = subprocess.run(
            self._cli_command(list(args)),
            cwd=str(ROOT),
            env=self._cli_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
        )
        self._assert_cli_safe(proc)
        return proc

    def spawn_cli(self, *args):
        return subprocess.Popen(
            self._cli_command(list(args)),
            cwd=str(ROOT),
            env=self._cli_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )

    def finish_cli(self, proc, timeout=30):
        stdout, stderr = proc.communicate(timeout=timeout)
        proc.stdout_text = stdout
        proc.stderr_text = stderr
        self._assert_cli_safe(proc)
        return proc.returncode

    def _assert_cli_safe(self, proc):
        for attr in ("stdout_text", "stderr_text", "stdout", "stderr"):
            text = getattr(proc, attr, None)
            if isinstance(text, str):
                self.assertNotIn(self.server.secret, text, "secret leaked into CLI output")

    def _assert_page_safety(self):
        self.assertNotIn(self.server.secret, self.server.url)
        self.assertNotIn(self.server.secret, self.page.url)
        for method, url in self.requests:
            self.assertTrue(
                url.startswith(self.server.url),
                f"cross-origin request ({method}): {url}",
            )
            self.assertNotIn(self.server.secret, url, f"secret leaked into URL: {url}")
        self.assertEqual([], self.page_errors, f"uncaught page errors: {self.page_errors}")

    def open_page(self, run_id):
        self.page.goto(f"{self.server.url}/#run={run_id}", wait_until="domcontentloaded")
        expect(self.page.locator("#connection-status")).to_have_text("Live", timeout=10000)
        self.page.wait_for_function(
            "(id) => { const s = window.fissionSnapshot(); return !!(s && s.run && s.run.id === id); }",
            arg=run_id,
            timeout=10000,
        )

    def wait_api(self, run_id, predicate, timeout=15, message="condition"):
        deadline = time.time() + timeout
        snapshot = None
        while time.time() < deadline:
            _, snapshot = api_call(self.server, "GET", f"/v1/runs/{run_id}")
            if predicate(snapshot):
                return snapshot
            time.sleep(0.05)
        self.fail(f"timed out waiting for {message}; snapshot={json.dumps(snapshot)[:800]}")

    def cli_init(self, run_id="payments", debit=100):
        proc = self.run_cli("init", run_id, "--debit", str(debit))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return proc

    def cli_capture_ready(self, run_id="payments", name="before-commit"):
        proc = self.run_cli("capture", run_id, "--name", name)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return self.wait_api(
            run_id,
            lambda s: any(cp["status"] == "ready" for cp in s["checkpoints"])
            and not any(op["state"] in ("queued", "running") for op in s["operations"]),
            message="capture ready",
        )

    def cli_fork_verified(self, run_id="payments", copies=2, name="before-commit"):
        proc = self.run_cli("fork", name, "--copies", str(copies), "--run", run_id)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return self.wait_api(
            run_id,
            lambda s: len(s["branches"]) == copies
            and all(branch["state"] == "verified" for branch in s["branches"])
            and not any(op["state"] in ("queued", "running") for op in s["operations"]),
            message=f"{copies} verified branches",
        )

    def cli_decide(self, branch_arg, decision, run_id="payments", extra=None):
        args = ["decide", branch_arg, decision, "--run", run_id]
        if extra:
            args.extend(extra)
        return self.run_cli(*args)

    def wait_branch_api(self, run_id, branch_id, state, final_observer=None):
        return self.wait_api(
            run_id,
            lambda s: any(
                branch["branchId"] == branch_id
                and branch["state"] == state
                and (final_observer is None or branch["finalObserver"] == final_observer)
                for branch in s["branches"]
            ),
            message=f"branch {branch_id} {state} observer={final_observer}",
        )

    def wait_page_branch(self, branch_id, state, final_observer=None):
        self.page.wait_for_function(
            "([id, st, obs]) => {"
            " const s = window.fissionSnapshot(); if (!s) return false;"
            " const b = (s.branches || []).find(x => x.branchId === id);"
            " if (!b || b.state !== st) return false;"
            " if (obs !== null && b.finalObserver !== obs) return false;"
            " return true; }",
            arg=[branch_id, state, final_observer],
            timeout=15000,
        )

    def branch_by_index(self, snapshot, index):
        matches = [branch for branch in snapshot["branches"] if branch["branchId"].endswith(f"-{index}")]
        self.assertEqual(len(matches), 1, f"expected one branch ending in -{index}: {snapshot['branches']}")
        return matches[0]["branchId"]

    def dispatched_events(self, snapshot, branch_id=None, request_id=None, op_type=None):
        events = []
        for event in snapshot["events"]:
            if event["type"] != "test.dispatched":
                continue
            data = event.get("data") or {}
            if branch_id is not None and data.get("branchId") != branch_id:
                continue
            if request_id is not None and data.get("requestId") != request_id:
                continue
            if op_type is not None and data.get("type") != op_type:
                continue
            events.append(event)
        return events

    # -- 1. double-click confirmation --------------------------------------

    def test_01_double_click_confirmation_dispatches_once(self):
        self.cli_init("payments", 100)
        self.cli_capture_ready("payments")
        snapshot = self.cli_fork_verified("payments", copies=2)
        branch_1 = self.branch_by_index(snapshot, 1)
        branch_2 = self.branch_by_index(snapshot, 2)

        self.open_page("payments")
        self.page.wait_for_function(
            "() => { const s = window.fissionSnapshot();"
            " return !!(s && (s.branches || []).length === 2"
            " && s.branches.every(b => b.state === 'verified')); }",
            timeout=10000,
        )

        select = self.page.locator(f'[data-testid="decision-select-{branch_1}"]')
        expect(select).to_be_enabled(timeout=5000)
        select.select_option("commit")
        self.page.locator(f'[data-testid="decide-button-{branch_1}"]').click()
        confirm = self.page.locator('[data-testid="decision-confirm"]')
        expect(confirm).to_be_visible(timeout=5000)
        self.assertIn(branch_1, confirm.inner_text())

        # First click starts the delayed decision and disables/hides the
        # confirmation before any await.
        self.page.locator('[data-testid="confirm-decide"]').click()
        immediate = self.page.evaluate(
            "() => {"
            " const c = document.querySelector('[data-testid=\"confirm-decide\"]');"
            " return { disabled: c.disabled, hidden: document.getElementById('decision-confirm').hidden };"
            " }"
        )
        self.assertTrue(
            immediate["disabled"] or immediate["hidden"],
            f"confirm must disable or hide after the first click: {immediate}",
        )

        # A second click on the same control (and on the decide button) while
        # the decision is in flight must not dispatch anything.
        self.page.evaluate(
            "() => {"
            " const confirmBtn = document.querySelector('[data-testid=\"confirm-decide\"]');"
            " if (confirmBtn) confirmBtn.click();"
            " const decideBtn = document.querySelector('[data-testid^=\"decide-button-\"]');"
            " if (decideBtn) decideBtn.click();"
            " }"
        )

        self.wait_page_branch(branch_1, "decided", 900)
        expect(self.page.locator(f'[data-testid="decision-row-{branch_1}"]')).to_have_attribute(
            "data-state", "decided", timeout=10000
        )
        expect(self.page.locator(f'[data-testid="decision-outcome-{branch_1}"]')).to_have_attribute(
            "data-match", "pass", timeout=5000
        )
        comparison = self.page.locator(f'[data-testid="comparison-row-{branch_1}"]')
        self.assertEqual(comparison.locator('[data-col="observed"]').inner_text().strip(), "900")
        self.assertEqual(comparison.locator('[data-col="match"]').inner_text().strip(), "PASS")

        page_snapshot = self.page.evaluate("() => window.fissionSnapshot()")
        dispatched = self.dispatched_events(page_snapshot, branch_id=branch_1)
        self.assertEqual(len(dispatched), 1, f"expected one dispatch for {branch_1}: {dispatched}")
        decision_ops = [
            op for op in page_snapshot["operations"]
            if (op.get("payload") or {}).get("type") == "decision"
            and (op.get("payload") or {}).get("branchId") == branch_1
        ]
        self.assertEqual(len(decision_ops), 1, "expected one decision operation")
        branch = next(b for b in page_snapshot["branches"] if b["branchId"] == branch_1)
        self.assertEqual(branch["state"], "decided")
        self.assertEqual(branch["finalObserver"], 900)
        other = next(b for b in page_snapshot["branches"] if b["branchId"] == branch_2)
        self.assertEqual(other["state"], "verified")
        self.assertEqual(self.dispatched_events(page_snapshot, branch_id=branch_2), [])
        self._assert_page_safety()

    # -- 2. competing CLI decisions ----------------------------------------

    def test_02_competing_cli_decisions_dispatch_once(self):
        self.cli_init("payments", 100)
        self.cli_capture_ready("payments")
        snapshot = self.cli_fork_verified("payments", copies=2)
        branch_2 = self.branch_by_index(snapshot, 2)
        revision = snapshot["run"]["revision"]
        self.open_page("payments")

        # Both processes receive the same expectedRevision and race for the
        # single active mutation slot.
        proc_a = self.spawn_cli(
            "decide", "B", "commit", "--run", "payments", "--expected-revision", str(revision)
        )
        proc_b = self.spawn_cli(
            "decide", "B", "commit", "--run", "payments", "--expected-revision", str(revision)
        )
        codes = sorted([self.finish_cli(proc_a), self.finish_cli(proc_b)])
        self.assertEqual(codes, [0, 4], f"expected one success and one conflict, saw {codes}")

        final = self.wait_branch_api("payments", branch_2, "decided", 900)
        dispatched = self.dispatched_events(final, branch_id=branch_2)
        self.assertEqual(len(dispatched), 1, f"expected one dispatch for {branch_2}: {dispatched}")
        decision_ops = [
            op for op in final["operations"]
            if (op.get("payload") or {}).get("type") == "decision"
            and (op.get("payload") or {}).get("branchId") == branch_2
        ]
        self.assertEqual(len(decision_ops), 1, "exactly one decision operation may be recorded")
        self.assertEqual(
            [event["type"] for event in final["events"]].count("branch.decided"),
            1,
            "exactly one branch.decided event",
        )

        # The console observes the same single decided branch.
        self.wait_page_branch(branch_2, "decided", 900)
        row = self.page.locator(f'[data-testid="decision-row-{branch_2}"]')
        expect(row).to_have_attribute("data-state", "decided", timeout=10000)
        self.assertIn("900", row.inner_text())
        self._assert_page_safety()

    # -- 3. SSE ordering and live updates ----------------------------------

    def test_03_sse_ordering_and_live_updates(self):
        self.cli_init("payments", 100)
        self.open_page("payments")

        self.cli_capture_ready("payments")
        snapshot = self.cli_fork_verified("payments", copies=2)
        branch_a = self.branch_by_index(snapshot, 1)
        branch_b = self.branch_by_index(snapshot, 2)

        proc = self.cli_decide("A", "commit")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.wait_branch_api("payments", branch_a, "decided", 900)

        proc = self.cli_decide("B", "rollback")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        final = self.wait_branch_api("payments", branch_b, "decided", 1000)

        # Wait for the page to catch up to the final snapshot.
        last_event_seq = final["events"][-1]["seq"]
        self.page.wait_for_function(
            "([a, b, last]) => {"
            " const s = window.fissionSnapshot(); if (!s) return false;"
            " const branches = s.branches || [];"
            " const ba = branches.find(x => x.branchId === a);"
            " const bb = branches.find(x => x.branchId === b);"
            " const events = s.events || [];"
            " if (!ba || ba.state !== 'decided' || ba.finalObserver !== 900) return false;"
            " if (!bb || bb.state !== 'decided' || bb.finalObserver !== 1000) return false;"
            " return events.length > 0 && events[events.length - 1].seq >= last; }",
            arg=[branch_a, branch_b, last_event_seq],
            timeout=15000,
        )

        seqs = self.page.evaluate("() => window.__fissionEventSeqs.slice()")
        self.assertGreater(len(seqs), 0, "no SSE event seqs were recorded")
        for previous, current in zip(seqs, seqs[1:]):
            self.assertLess(previous, current, f"event seqs must be strictly increasing: {seqs}")
        self.assertEqual(len(seqs), len(set(seqs)), f"duplicate event seqs across stream: {seqs}")

        stream = self.page.evaluate("() => window.__fissionStreamState()")
        page_snapshot = self.page.evaluate("() => window.fissionSnapshot()")
        page_last_seq = page_snapshot["events"][-1]["seq"]
        self.assertTrue(stream["connected"], f"stream should be connected: {stream}")
        self.assertEqual(stream["lastSeq"], page_last_seq, "stream cursor must match the snapshot")
        self.assertEqual(seqs[-1], page_last_seq, "last SSE seq must equal the last snapshot event seq")

        # Map the received seqs back to event types and verify their order.
        by_seq = {event["seq"]: event for event in page_snapshot["events"]}
        received = [by_seq[seq] for seq in seqs if seq in by_seq]
        self.assertEqual(len(received), len(seqs), "every received seq must exist in the snapshot")
        types = [event["type"] for event in received]
        for required in (
            "command.accepted",
            "test.dispatched",
            "capture.started",
            "checkpoint.ready",
            "branch.verified",
            "branch.decision.intent",
            "branch.decided",
            "operation.succeeded",
        ):
            self.assertIn(required, types, f"missing {required} in SSE event types: {types}")

        expected_types = (
            ["command.accepted", "test.dispatched", "operation.running",
             "capture.started", "checkpoint.ready", "operation.succeeded"]
            + ["command.accepted", "test.dispatched", "operation.running",
               "branch.verified", "branch.verified", "operation.succeeded"]
            + ["command.accepted", "test.dispatched", "operation.running",
               "branch.decision.intent", "branch.decided", "operation.succeeded"]
            + ["command.accepted", "test.dispatched", "operation.running",
               "branch.decision.intent", "branch.decided", "operation.succeeded"]
        )
        self.assertEqual(types, expected_types, "SSE event order must match command order")

        # Comparison panel: source 1000, A 900 (commit), B 1000 (rollback).
        source_row = self.page.locator('[data-testid="comparison-row-source"]')
        row_a = self.page.locator(f'[data-testid="comparison-row-{branch_a}"]')
        row_b = self.page.locator(f'[data-testid="comparison-row-{branch_b}"]')
        expect(source_row).to_be_visible()
        expect(row_a).to_be_visible()
        expect(row_b).to_be_visible()
        self.assertEqual(source_row.locator('[data-col="observed"]').inner_text().strip(), "1000")
        self.assertEqual(row_a.locator('[data-col="observed"]').inner_text().strip(), "900")
        self.assertEqual(row_a.locator('[data-col="match"]').inner_text().strip(), "PASS")
        self.assertEqual(row_b.locator('[data-col="observed"]').inner_text().strip(), "1000")
        self.assertEqual(row_b.locator('[data-col="match"]').inner_text().strip(), "PASS")
        self._assert_page_safety()

    # -- 4. SSE reconnect and stale actions --------------------------------

    def test_04_sse_reconnect_preserves_order_and_blocks_stale_actions(self):
        self.cli_init("payments", 100)
        self.cli_capture_ready("payments")
        snapshot = self.cli_fork_verified("payments", copies=3)
        branch_c = self.branch_by_index(snapshot, 3)

        self.open_page("payments")
        self.page.wait_for_function(
            "() => { const s = window.fissionSnapshot();"
            " return !!(s && (s.branches || []).length === 3"
            " && s.branches.every(b => b.state === 'verified')); }",
            timeout=10000,
        )

        # Open the confirmation for branch C, then take the browser offline.
        select = self.page.locator(f'[data-testid="decision-select-{branch_c}"]')
        expect(select).to_be_enabled(timeout=5000)
        select.select_option("extra")
        self.page.locator(f'[data-testid="decide-button-{branch_c}"]').click()
        confirm = self.page.locator('[data-testid="decision-confirm"]')
        expect(confirm).to_be_visible(timeout=5000)
        self.assertIn(branch_c, confirm.inner_text())
        self.assertIn("700", confirm.inner_text())

        self.context.set_offline(True)
        expect(self.page.locator("#connection-status")).to_contain_text("Disconnected", timeout=10000)
        self.page.wait_for_function(
            "() => window.__fissionStreamState && window.__fissionStreamState().connected === false",
            timeout=5000,
        )

        disabled = self.page.evaluate(
            "() => ({"
            " init: document.getElementById('init-btn').disabled,"
            " capture: document.getElementById('capture-btn').disabled,"
            " fork: document.getElementById('fork-btn').disabled,"
            " reconcile: document.querySelector('[data-testid=\"reconcile-button\"]').disabled,"
            " destroy: document.querySelector('[data-testid=\"destroy-button\"]').disabled,"
            " decide: [...document.querySelectorAll('[data-testid^=\"decide-button-\"]')].every(b => b.disabled),"
            " selects: [...document.querySelectorAll('[data-testid^=\"decision-select-\"]')].every(s => s.disabled),"
            " confirm: document.querySelector('[data-testid=\"confirm-decide\"]').disabled,"
            "})"
        )
        for name, value in disabled.items():
            self.assertTrue(value, f"{name} must be disabled while disconnected: {disabled}")

        # The CLI advances branch C while the console is offline.
        proc = self.cli_decide("C", "extra")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        offline_final = self.wait_branch_api("payments", branch_c, "decided", 700)
        offline_last_seq = offline_final["events"][-1]["seq"]
        self.assertEqual(len(self.dispatched_events(offline_final, branch_id=branch_c)), 1)

        # Bring the browser back online and wait for reconnect + refresh.
        self.context.set_offline(False)
        expect(self.page.locator("#connection-status")).to_have_text("Live", timeout=15000)
        self.wait_page_branch(branch_c, "decided", 700)
        self.page.wait_for_function(
            "(last) => { const s = window.fissionSnapshot(); if (!s) return false;"
            " const events = s.events || [];"
            " return events.length > 0 && events[events.length - 1].seq >= last; }",
            arg=offline_last_seq,
            timeout=15000,
        )

        # The stale confirmation is gone and a visible stale notice explains it.
        expect(self.page.locator('[data-testid="decision-confirm"]')).to_be_hidden(timeout=5000)
        notice = self.page.locator('[data-testid="stale-notice"]')
        expect(notice).to_be_visible(timeout=5000)
        notice_text = notice.inner_text().strip().lower()
        self.assertIn("state changed", notice_text)
        self.assertIn("not sent", notice_text)
        self.assertIn(branch_c.lower(), notice_text)
        self.assertEqual(self.page.locator(f'[data-testid="decide-button-{branch_c}"]').count(), 0)

        # Branch C is decided with 700 and is not decidable; comparison agrees.
        row_c = self.page.locator(f'[data-testid="decision-row-{branch_c}"]')
        expect(row_c).to_have_attribute("data-state", "decided", timeout=5000)
        self.assertIn("700", row_c.inner_text())
        comparison_c = self.page.locator(f'[data-testid="comparison-row-{branch_c}"]')
        self.assertEqual(comparison_c.locator('[data-col="observed"]').inner_text().strip(), "700")
        self.assertEqual(comparison_c.locator('[data-col="match"]').inner_text().strip(), "PASS")

        # Reconnect preserved strict SSE ordering with no duplicates.
        seqs = self.page.evaluate("() => window.__fissionEventSeqs.slice()")
        self.assertGreater(len(seqs), 0)
        for previous, current in zip(seqs, seqs[1:]):
            self.assertLess(previous, current, f"event seqs must stay strictly increasing: {seqs}")
        self.assertEqual(len(seqs), len(set(seqs)), f"duplicate event seqs across reconnect: {seqs}")
        page_snapshot = self.page.evaluate("() => window.fissionSnapshot()")
        page_last_seq = page_snapshot["events"][-1]["seq"]
        self.assertEqual(seqs[-1], page_last_seq, "last SSE seq must equal the last snapshot event seq")
        stream = self.page.evaluate("() => window.__fissionStreamState()")
        self.assertEqual(stream["lastSeq"], page_last_seq)
        self.assertTrue(stream["connected"])

        # The missed CLI decision events arrived over the reconnected stream.
        by_seq = {event["seq"]: event for event in page_snapshot["events"]}
        received = [by_seq[seq] for seq in seqs if seq in by_seq]
        self.assertEqual(len(received), len(seqs))
        decided_events = [
            event for event in received
            if event["type"] == "branch.decided"
            and (event.get("data") or {}).get("branchId") == branch_c
        ]
        self.assertEqual(len(decided_events), 1, "branch C decision event must be replayed once")

        # Exactly one dispatch exists for branch C: no second dispatch on reconnect.
        dispatched = self.dispatched_events(page_snapshot, branch_id=branch_c)
        self.assertEqual(len(dispatched), 1, f"expected one dispatch for {branch_c}: {dispatched}")
        self._assert_page_safety()

    # -- 5. stale revision rejected ----------------------------------------

    def test_05_stale_revision_from_cli_rejected(self):
        self.cli_init("payments", 100)
        self.open_page("payments")
        self.cli_capture_ready("payments")
        snapshot = self.cli_fork_verified("payments", copies=2)
        branch_a = self.branch_by_index(snapshot, 1)
        branch_b = self.branch_by_index(snapshot, 2)
        stale_revision = snapshot["run"]["revision"]

        # First mutation consumes stale_revision.
        first = self.cli_decide(
            "A", "commit", extra=["--expected-revision", str(stale_revision), "--request-id", "fresh-decide"]
        )
        self.assertEqual(first.returncode, 0, first.stderr)
        self.wait_branch_api("payments", branch_a, "decided", 900)

        # The second command still carries the old revision and must conflict.
        second = self.cli_decide(
            "B", "rollback", extra=["--expected-revision", str(stale_revision), "--request-id", "stale-decide"]
        )
        self.assertEqual(second.returncode, 4, f"expected exit 4, got {second.returncode}: {second.stderr}")
        error_payload = None
        for line in second.stderr.splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    error_payload = json.loads(line)
                except json.JSONDecodeError:
                    pass
        self.assertIsNotNone(error_payload, f"expected a JSON error payload: {second.stderr}")
        self.assertEqual(error_payload.get("code"), "revision-conflict")

        final = self.wait_api("payments", lambda s: True)
        self.assertFalse(
            any(op["requestId"] == "stale-decide" for op in final["operations"]),
            "rejected request must not create an operation",
        )
        self.assertEqual(self.dispatched_events(final, request_id="stale-decide"), [])
        self.assertEqual(self.dispatched_events(final, branch_id=branch_b), [])
        branch_b_state = next(b for b in final["branches"] if b["branchId"] == branch_b)
        self.assertEqual(branch_b_state["state"], "verified")
        self.assertIsNone(branch_b_state.get("decisionIntent"))

        # The console keeps branch B decidable and branch A decided.
        self.wait_page_branch(branch_a, "decided", 900)
        expect(self.page.locator(f'[data-testid="decide-button-{branch_b}"]')).to_be_enabled(timeout=10000)
        self._assert_page_safety()

    # -- 6. concurrent duplicate capture requestId -------------------------

    def test_06_concurrent_capture_same_request_id_dispatches_once(self):
        self.cli_init("payments", 100)
        self.open_page("payments")

        proc_a = self.spawn_cli(
            "capture", "payments", "--name", "before-commit", "--request-id", "same-cap-id"
        )
        proc_b = self.spawn_cli(
            "capture", "payments", "--name", "before-commit", "--request-id", "same-cap-id"
        )
        code_a = self.finish_cli(proc_a)
        code_b = self.finish_cli(proc_b)
        codes = sorted([code_a, code_b])
        self.assertEqual(codes[0], 0, f"one capture must succeed, saw {codes}")
        self.assertIn(
            codes[1],
            (0, 4),
            f"duplicate must be accepted (0) or conflict/busy (4), saw {codes}: "
            f"a={proc_a.stderr_text!r} b={proc_b.stderr_text!r}",
        )

        final = self.wait_api(
            "payments",
            lambda s: any(cp["status"] == "ready" for cp in s["checkpoints"])
            and not any(op["state"] in ("queued", "running") for op in s["operations"]),
            message="capture ready",
        )
        capture_ops = [
            op for op in final["operations"]
            if (op.get("payload") or {}).get("type") == "capture"
        ]
        self.assertEqual(len(capture_ops), 1, f"expected one capture operation: {capture_ops}")
        self.assertEqual(capture_ops[0]["requestId"], "same-cap-id")
        self.assertEqual(capture_ops[0]["state"], "succeeded")

        dispatched = self.dispatched_events(final, request_id="same-cap-id", op_type="capture")
        self.assertEqual(len(dispatched), 1, f"expected one capture dispatch: {dispatched}")
        self.assertEqual(len(self.dispatched_events(final, op_type="capture")), 1)
        self.assertEqual(
            [event["type"] for event in final["events"]].count("checkpoint.ready"),
            1,
            "exactly one checkpoint.ready event",
        )

        expect(self.page.locator("#checkpoint-status")).to_have_text("ready", timeout=10000)
        expect(self.page.locator("#capture-state")).to_have_text("succeeded", timeout=5000)
        expect(self.page.locator("#fork-btn")).to_be_enabled(timeout=5000)
        self._assert_page_safety()


if __name__ == "__main__":
    unittest.main()
