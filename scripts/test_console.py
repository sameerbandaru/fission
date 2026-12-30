"""Browser test for the FISSION web console (F24 + F25).

Runs scripts/console_test_server.mjs against a temporary store, drives the
same-origin console with headless Chromium via Playwright and checks:

* preflight + source form and the unknown-before-capture proof state
* pending capture disables Fork; ready capture traces receipts and VM/disk mappings
* fork creates verified branches; forkEligibility agrees
* refresh resumes everything from the server snapshot
* inconsistent receipts show MISMATCH and keep Fork disabled
* server loss shows Disconnected and disables actions
* mobile layout has no horizontal overflow
* keyboard-only init works
* double-clicking Init creates one run
* every request is same-origin and the session secret never enters a URL
* decisions via in-page confirmation, comparison of all four outcomes, evidence proof
* unknown outcome stops the sequence until reconcile; unknown branch stays undecidable
* mixed fork quarantines a branch with reason and mismatches; sibling stays decidable
* blocked capture requires reconcile and shows the blocked operation error
* teardown review lists the cleanup scope and requires the exact run id
* mobile shows decisions, comparison, evidence, recovery and teardown controls
* missing matched proof fields render as the literal text "unknown"
* a delayed decision keeps controls disabled while it is in flight

Run with: python -m unittest scripts.test_console -v
"""

import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parent.parent
SERVER_SCRIPT = ROOT / "scripts" / "console_test_server.mjs"
CAPTURE_DELAY_MS = 600

# Never route loopback API calls through an environment proxy.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class ConsoleServer:
    """Subprocess wrapper around scripts/console_test_server.mjs."""

    def __init__(self, store_path, capture_delay_ms=CAPTURE_DELAY_MS, decision_delay_ms=0):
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


class ConsoleBrowserTests(unittest.TestCase):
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
        self.tmpdir = tempfile.mkdtemp(prefix="fission-console-")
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

    def _new_page(self, viewport):
        context = self.browser.new_context(viewport=viewport)
        page = context.new_page()
        self._track(page)
        return context, page

    def _open(self, page):
        page.goto(self.server.url, wait_until="domcontentloaded")
        expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)

    def _init_run(self, page, run_id="payments", debit=100):
        page.fill("#run-id", run_id)
        page.fill("#debit", str(debit))
        page.click("#init-btn")
        expect(page.locator("#pf-run")).to_have_text(run_id, timeout=10000)
        expect(page.locator("#run-phase")).to_have_text("source", timeout=10000)

    def _capture_until_ready(self, page):
        expect(page.locator("#capture-btn")).to_be_enabled(timeout=10000)
        page.click("#capture-btn")
        expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=15000)
        expect(page.locator("#capture-state")).to_have_text("succeeded", timeout=5000)

    def _fork_three(self, page):
        expect(page.locator("#fork-btn")).to_be_enabled(timeout=10000)
        page.fill("#copies", "3")
        page.click("#fork-btn")
        page.wait_for_function(
            "() => { const items = [...document.querySelectorAll('#branches li')];"
            " return items.length === 3 && items.every(li => li.dataset.state === 'verified'); }",
            timeout=15000,
        )

    def _snapshot(self, page):
        return page.evaluate("() => window.fissionSnapshot()")

    def _snapshot_branches(self, page):
        snapshot = self._snapshot(page)
        return sorted(snapshot.get("branches", []), key=lambda branch: branch["branchId"])

    def _wait_branches(self, page, count):
        page.wait_for_function(
            "(n) => { const s = window.fissionSnapshot();"
            " return s && Array.isArray(s.branches) && s.branches.length === n; }",
            arg=count,
            timeout=15000,
        )
        return self._snapshot_branches(page)

    def _wait_branch_state(self, page, branch_id, state, final_observer=None):
        page.wait_for_function(
            "([id, st, obs]) => {"
            " const s = window.fissionSnapshot(); if (!s) return false;"
            " const b = (s.branches || []).find(x => x.branchId === id);"
            " if (!b || b.state !== st) return false;"
            " if (obs !== null && b.finalObserver !== obs) return false;"
            " return true; }",
            arg=[branch_id, state, final_observer],
            timeout=15000,
        )

    def _decide(self, page, branch_id, decision, expected):
        select = page.locator(f'[data-testid="decision-select-{branch_id}"]')
        expect(select).to_be_enabled(timeout=10000)
        select.select_option(decision)
        page.locator(f'[data-testid="decide-button-{branch_id}"]').click()
        confirm = page.locator('[data-testid="decision-confirm"]')
        expect(confirm).to_be_visible(timeout=5000)
        text = confirm.inner_text()
        self.assertIn(branch_id, text)
        self.assertIn(decision, text)
        self.assertIn(str(expected), text)
        page.locator('[data-testid="confirm-decide"]').click()

    def _assert_page_safety(self, page=None):
        page = page or self.page
        self.assertNotIn(self.server.secret, self.server.url)
        self.assertNotIn(self.server.secret, page.url)
        for method, url in self.requests:
            self.assertTrue(
                url.startswith(self.server.url),
                f"cross-origin request ({method}): {url}",
            )
            self.assertNotIn(self.server.secret, url, f"secret leaked into URL: {url}")
        self.assertEqual([], self.page_errors, f"uncaught page errors: {self.page_errors}")

    # -- 1. desktop preflight ----------------------------------------------

    def test_contention_controls(self):
        page = self.page
        self._open(page)
        page.fill("#run-id", "waits")
        page.focus("#workload")
        page.keyboard.press("End")
        page.keyboard.press("Tab")
        page.keyboard.press("Tab")
        page.keyboard.press("Enter")
        expect(page.locator("#pf-run")).to_have_text("waits")
        self._capture_until_ready(page)
        expect(page.locator("#lock-proof")).to_contain_text("51 blocks PID 52")
        expect(page.locator("#proof-source")).to_contain_text("simulated")
        expect(page.locator("tr[data-lock-row]")).to_have_count(4)
        expect(page.locator("#copies")).to_have_value("3")
        page.click("#fork-btn")
        self._wait_branches(page, 3)
        endings = [("a-commit-b-commit", 600), ("a-rollback-b-commit", 700), ("cancel-b-a-commit", 900)]
        for branch, (ending, amount) in zip(self._snapshot_branches(page), endings):
            branch_id = branch["branchId"]
            if amount == 600:
                page.get_by_test_id("decide-button-" + branch_id).click()
                page.get_by_test_id("confirm-decide").evaluate("(el) => { el.click(); el.click() }")
            else:
                self._decide(page, branch_id, ending, amount)
            self._wait_branch_state(page, branch_id, "decided", amount)
            expect(page.get_by_test_id("decision-row-" + branch_id)).to_contain_text("acknowledged")
        self.assertEqual(3, sum(m == "POST" and u.endswith("/decisions") for m, u in self.requests))
        for width in [1440, 390]:
            page.set_viewport_size({"width": width, "height": 900})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            if os.environ.get("FISSION_SCREENSHOTS"):
                page.evaluate("window.scrollTo(0, 0)")
                page.screenshot(path=str(Path(os.environ["FISSION_SCREENSHOTS"]) / f"F83-{width}.png"))
        _, report = api_call(self.server, "GET", "/v1/runs/waits/report")
        with page.expect_download() as downloaded:
            page.locator("#export-report").press("Enter")
        exported = json.loads(downloaded.value.path().read_text(encoding="utf-8"))
        self.assertTrue(exported["redacted"])
        self.assertEqual(report["outcomes"], exported["outcomes"])
        self.assertEqual(report["revision"], exported["revision"])
        self.assertNotIn(self.server.secret, json.dumps(exported))
        self.assertEqual([600, 700, 900], [b["expectedObserver"] for b in report["outcomes"]["branches"]])
        self.assertNotIn(self.server.secret, json.dumps(report))
        self.context.set_offline(True)
        expect(page.locator("#capture-btn")).to_be_disabled(timeout=10000)
        self._assert_page_safety()

    def test_framed_transport_controls(self):
        page = self.page
        self._open(page)
        page.fill("#run-id", "framed")
        page.focus("#workload")
        page.keyboard.press("End")
        page.keyboard.press("Tab")
        page.keyboard.press("End")
        page.keyboard.press("Tab")
        page.keyboard.press("Enter")
        expect(page.locator("#pf-run")).to_have_text("framed")
        self._capture_until_ready(page)
        expect(page.locator("#lock-proof")).to_contain_text("Transport · framed")
        expect(page.locator("#lock-proof")).to_contain_text("Held direction · db → app-a")
        expect(page.locator("#lock-proof")).to_contain_text("Release count · 1")
        expect(page.locator("#lock-proof")).to_contain_text("Read result · 900")
        page.click("#fork-btn")
        self._wait_branches(page, 3)
        branch = self._snapshot_branches(page)[0]
        self._decide(page, branch["branchId"], "a-commit-b-commit", 600)
        self._wait_branch_state(page, branch["branchId"], "decided", 600)
        for width in [1440, 390]:
            page.set_viewport_size({"width": width, "height": 900})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        self._assert_page_safety()

    def test_01_desktop_init_preflight_and_unknown_proof(self):
        page = self.page
        self._open(page)
        expect(page.locator("#health-status")).to_have_text("Healthy", timeout=10000)
        expect(page.locator("#api-base")).to_have_text(self.server.url)

        page.fill("#run-id", "payments")
        page.fill("#debit", "100")
        page.click("#init-btn")

        expect(page.locator("#pf-run")).to_have_text("payments", timeout=10000)
        expect(page.locator("#run-phase")).to_have_text("source", timeout=10000)
        expect(page.locator("#pf-image")).to_have_text("fission-guest")
        expect(page.locator("#pf-cluster")).to_have_text("local")
        expect(page.locator("#pf-debit")).to_have_text("100")
        expect(page.locator("#pf-opening")).to_have_text("1000")
        expect(page.locator("#pf-inside")).to_have_text("900")
        expect(page.locator("#pf-proof")).to_have_text("no")
        expect(page.locator("#observer-opening")).to_have_text("1000")

        # Before any capture, every source-proof field is unknown.
        for field_id in (
            "proof-version",
            "proof-appPid",
            "proof-nonce",
            "proof-backendPid",
            "proof-xid",
            "proof-tempUuid",
            "proof-balance",
            "proof-balance-big",
        ):
            expect(page.locator(f"#{field_id}")).to_have_text("unknown", timeout=5000)

        self.assertIn("#run=payments", page.url)
        expect(page.locator("#init-btn")).to_be_enabled(timeout=5000)
        self._assert_page_safety(page)

    # -- 2. capture --------------------------------------------------------

    def test_02_capture_pending_disables_fork_then_traces_receipts_and_mappings(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        expect(page.locator("#capture-btn")).to_be_enabled(timeout=10000)
        page.click("#capture-btn")

        # Immediately after the click the capture is pending: Fork is disabled
        # with a visible reason and the capture state is queued or running.
        expect(page.locator("#fork-btn")).to_be_disabled(timeout=2000)
        reason = page.locator("#fork-reason").inner_text().strip()
        self.assertNotEqual(reason, "", "disabled Fork must show a visible reason")
        self.assertRegex(reason, r"pending|capture|running|no ready checkpoint|queued")
        expect(page.locator("#capture-state")).to_have_text(
            re.compile(r"queued|running"), timeout=3000
        )

        expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=15000)
        expect(page.locator("#capture-state")).to_have_text("succeeded", timeout=5000)
        expect(page.locator("#fork-btn")).to_be_enabled(timeout=5000)
        expect(page.locator("#checkpoint-epoch")).to_have_text("1")
        expect(page.locator("#topology-network")).to_have_text("net_src")

        # Receipts table: role, epoch, generation, sent, received.
        columns = ("epoch", "generation", "sent", "received")
        app_row = [page.locator(f"#receipt-app [data-col={col}]").inner_text() for col in columns]
        db_row = [page.locator(f"#receipt-db [data-col={col}]").inner_text() for col in columns]
        self.assertEqual(app_row, ["1", "1", "5", "5"], "app receipt row")
        self.assertEqual(db_row, ["1", "1", "5", "5"], "db receipt row")
        self.assertIn("app", page.locator("#receipt-app").inner_text())
        self.assertIn("db", page.locator("#receipt-db").inner_text())

        # Reciprocal check line.
        expect(page.locator("#reciprocal-verdict")).to_have_text("MATCH")
        line = page.locator("#reciprocal-line").inner_text()
        self.assertIn("app sent 5 = db received 5", line)
        self.assertIn("db sent 5 = app received 5", line)
        self.assertEqual(page.locator("#reciprocal-box").get_attribute("data-verdict"), "match")

        # Trace point -> source VM and point -> boot disk for both roles.
        app_map = page.locator("#mapping-app").inner_text()
        self.assertIn("point pnt_app", app_map)
        self.assertIn("source VM mch_app", app_map)
        self.assertIn("boot disk dsk_app", app_map)
        self.assertIn("of mch_app", app_map)
        db_map = page.locator("#mapping-db").inner_text()
        self.assertIn("point pnt_db", db_map)
        self.assertIn("source VM mch_db", db_map)
        self.assertIn("boot disk dsk_db", db_map)
        self.assertIn("of mch_db", db_map)

        # Source proof appears after capture; observer opening stays 1000.
        expect(page.locator("#proof-version")).to_have_text("1")
        expect(page.locator("#proof-appPid")).to_have_text("1")
        expect(page.locator("#proof-nonce")).to_have_text("a" * 32)
        expect(page.locator("#proof-backendPid")).to_have_text("2")
        expect(page.locator("#proof-xid")).to_have_text("123")
        expect(page.locator("#proof-tempUuid")).to_have_text("123e4567-e89b-42d3-a456-426614174000")
        expect(page.locator("#proof-balance")).to_have_text("900")
        expect(page.locator("#proof-balance-big")).to_have_text("900")
        expect(page.locator("#pf-proof")).to_have_text("yes")
        expect(page.locator("#observer-opening")).to_have_text("1000")

        self._assert_page_safety(page)

    # -- 3. fork -----------------------------------------------------------

    def test_03_fork_creates_three_verified_branches(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        self._capture_until_ready(page)
        expect(page.locator("#fork-btn")).to_be_enabled(timeout=5000)

        page.fill("#copies", "3")
        page.click("#fork-btn")
        page.wait_for_function(
            "() => { const items = [...document.querySelectorAll('#branches li')];"
            " return items.length === 3 && items.every(li => li.dataset.state === 'verified'); }",
            timeout=15000,
        )
        ids = page.eval_on_selector_all("#branches .branch-id", "els => els.map(e => e.textContent)")
        states = page.eval_on_selector_all("#branches .branch-state", "els => els.map(e => e.textContent)")
        metas = page.eval_on_selector_all("#branches .branch-meta", "els => els.map(e => e.textContent)")
        self.assertEqual(len(ids), 3)
        self.assertEqual(len(set(ids)), 3)
        for branch_id in ids:
            self.assertRegex(branch_id, r"^br-[0-9a-fA-F-]+-[123]$")
        self.assertEqual(sorted(branch_id.rsplit("-", 1)[1] for branch_id in ids), ["1", "2", "3"])
        self.assertEqual(states, ["verified", "verified", "verified"])
        for meta in metas:
            self.assertIn("checkpoint payments:1", meta)
            self.assertIn("network net_child_", meta)

        eligibility = page.evaluate("() => window.forkEligibility(window.fissionSnapshot())")
        self.assertEqual(eligibility, {"eligible": True, "reasons": []})

        snapshot = self._snapshot(page)
        self.assertEqual(snapshot["run"]["phase"], "ready")
        self.assertEqual(len(snapshot["branches"]), 3)
        self.assertTrue(all(branch["state"] == "verified" for branch in snapshot["branches"]))
        self._assert_page_safety(page)

    # -- 4. refresh --------------------------------------------------------

    def test_04_refresh_resumes_state_from_server_snapshot(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        self._capture_until_ready(page)
        self._fork_three(page)
        before = self._snapshot(page)
        before_branches = sorted(branch["branchId"] for branch in before["branches"])

        page.reload(wait_until="domcontentloaded")
        expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)

        # Everything is rendered from the server snapshot without re-entering input.
        expect(page.locator("#pf-run")).to_have_text("payments", timeout=10000)
        expect(page.locator("#run-phase")).to_have_text("ready", timeout=10000)
        expect(page.locator("#pf-debit")).to_have_text("100")
        expect(page.locator("#pf-inside")).to_have_text("900")
        expect(page.locator("#pf-proof")).to_have_text("yes")
        expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=10000)
        expect(page.locator("#checkpoint-epoch")).to_have_text("1")
        expect(page.locator("#capture-state")).to_have_text("succeeded", timeout=10000)
        expect(page.locator("#reciprocal-verdict")).to_have_text("MATCH")
        expect(page.locator("#reciprocal-line")).to_contain_text("app sent 5 = db received 5")
        expect(page.locator("#reciprocal-line")).to_contain_text("db sent 5 = app received 5")
        expect(page.locator("#proof-appPid")).to_have_text("1")
        expect(page.locator("#proof-balance")).to_have_text("900")

        app_map = page.locator("#mapping-app").inner_text()
        db_map = page.locator("#mapping-db").inner_text()
        for token in ("point pnt_app", "source VM mch_app", "boot disk dsk_app"):
            self.assertIn(token, app_map)
        for token in ("point pnt_db", "source VM mch_db", "boot disk dsk_db"):
            self.assertIn(token, db_map)

        page.wait_for_function(
            "() => [...document.querySelectorAll('#branches li')].length === 3",
            timeout=10000,
        )
        ids = page.eval_on_selector_all("#branches .branch-id", "els => els.map(e => e.textContent)")
        states = page.eval_on_selector_all("#branches .branch-state", "els => els.map(e => e.textContent)")
        self.assertEqual(sorted(ids), before_branches)
        self.assertEqual(states, ["verified", "verified", "verified"])

        after = self._snapshot(page)
        self.assertEqual(after["run"]["id"], "payments")
        self.assertEqual(len(after["events"]), len(before["events"]))
        self.assertIn("#run=payments", page.url)
        self._assert_page_safety(page)

    # -- 5. inconsistent capture -------------------------------------------

    def test_05_inconsistent_capture_shows_mismatch_and_disables_fork(self):
        page = self.page
        self._open(page)
        self._init_run(page, "bad-run", 100)
        self._capture_until_ready(page)

        expect(page.locator("#reciprocal-verdict")).to_have_text("MISMATCH", timeout=10000)
        line = page.locator("#reciprocal-line").inner_text()
        # app sent 5 matches db received 5, but db sent 5 does not match app received 6.
        self.assertIn("app sent 5 = db received 5", line)
        self.assertIn("db sent 5 ≠ app received 6", line)
        self.assertEqual(page.locator("#reciprocal-box").get_attribute("data-verdict"), "mismatch")

        # Receipts table still shows the differing counters.
        self.assertEqual(page.locator("#receipt-app [data-col=received]").inner_text(), "6")
        self.assertEqual(page.locator("#receipt-db [data-col=received]").inner_text(), "5")

        expect(page.locator("#fork-btn")).to_be_disabled(timeout=5000)
        reason = page.locator("#fork-reason").inner_text()
        self.assertRegex(reason, r"receipts|counter")
        self.assertIn("not reciprocal", reason)
        self.assertIn("5", reason)
        self.assertIn("6", reason)

        eligibility = page.evaluate("() => window.forkEligibility(window.fissionSnapshot())")
        self.assertFalse(eligibility["eligible"])
        self.assertTrue(
            any("receipts" in item or "counters" in item for item in eligibility["reasons"]),
            f"eligibility reasons should mention receipts/counters: {eligibility['reasons']}",
        )

        # Force-clicking the disabled button must not create branches.
        try:
            page.locator("#fork-btn").click(force=True, timeout=2000)
        except Exception:
            pass
        page.evaluate("() => document.getElementById('fork-btn').click()")
        time.sleep(0.8)

        self.assertEqual(page.locator("#branches li").count(), 0)
        snapshot = self._snapshot(page)
        self.assertEqual(snapshot["branches"], [])
        self.assertFalse(
            any(op["payload"].get("type") == "fork" for op in snapshot["operations"]),
            "no fork operation may be recorded for an inconsistent checkpoint",
        )
        self._assert_page_safety(page)

    # -- 6. disconnect -----------------------------------------------------

    def test_06_disconnect_shows_status_and_disables_actions(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        expect(page.locator("#init-btn")).to_be_enabled(timeout=5000)

        self.server.terminate()

        expect(page.locator("#connection-status")).to_contain_text("Disconnected", timeout=10000)
        self.assertEqual(
            page.locator("#connection-status").inner_text().strip(),
            "Disconnected — reconnecting",
        )
        expect(page.locator("#init-btn")).to_be_disabled(timeout=5000)
        expect(page.locator("#capture-btn")).to_be_disabled(timeout=5000)
        expect(page.locator("#fork-btn")).to_be_disabled(timeout=5000)
        self._assert_page_safety(page)

    # -- 7. mobile ---------------------------------------------------------

    def test_07_mobile_layout_has_no_overflow_and_shows_evidence(self):
        # Seed the run and a ready checkpoint through the API so the mobile page
        # resumes from the server snapshot via #run=payments.
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs",
            {
                "requestId": "mobile-init-1",
                "runId": "payments",
                "imageDigest": "fission-guest",
                "clusterId": "local",
                "source": {"app": "source-app", "db": "source-db"},
                "debit": 100,
            },
        )
        self.assertEqual(status, 201)
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs/payments/captures",
            {"requestId": "mobile-cap-1", "expectedRevision": 0, "name": "before-commit"},
        )
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        ready = False
        while time.time() < deadline:
            _, snap = api_call(self.server, "GET", "/v1/runs/payments")
            if any(cp["status"] == "ready" for cp in snap["checkpoints"]):
                ready = True
                break
            time.sleep(0.05)
        self.assertTrue(ready, "seeded capture did not become ready")

        context, page = self._new_page({"width": 390, "height": 844})
        try:
            page.goto(f"{self.server.url}/#run=payments", wait_until="domcontentloaded")
            expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)
            expect(page.locator("#pf-run")).to_have_text("payments", timeout=10000)
            expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=10000)
            expect(page.locator("#reciprocal-verdict")).to_have_text("MATCH", timeout=10000)

            metrics = page.evaluate(
                "() => ({ scrollWidth: document.documentElement.scrollWidth, innerWidth: window.innerWidth })"
            )
            self.assertLessEqual(
                metrics["scrollWidth"],
                metrics["innerWidth"] + 1,
                f"horizontal overflow on mobile: {metrics}",
            )

            for selector in (
                "#run-id",
                "#debit",
                "#init-btn",
                "#capture-name",
                "#capture-btn",
                "#copies",
                "#fork-btn",
            ):
                expect(page.locator(selector)).to_be_visible(timeout=5000)

            body = page.locator("body").inner_text()
            for token in (
                "app sent 5 = db received 5",
                "db sent 5 = app received 5",
                "MATCH",
                "point pnt_app",
                "source VM mch_app",
                "boot disk dsk_app",
                "point pnt_db",
                "source VM mch_db",
                "boot disk dsk_db",
            ):
                self.assertIn(token, body, f"mobile page missing {token!r}")

            # Narrow layout stacks the two columns into one.
            evidence_box = page.locator("#evidence").bounding_box()
            capture_box = page.locator("#capture").bounding_box()
            self.assertIsNotNone(evidence_box)
            self.assertIsNotNone(capture_box)
            self.assertGreaterEqual(
                capture_box["y"],
                evidence_box["y"] + evidence_box["height"] - 2,
                "capture section should stack below the left column on mobile",
            )
            self._assert_page_safety(page)
        finally:
            context.close()

    # -- 8. keyboard -------------------------------------------------------

    def test_08_keyboard_only_init(self):
        page = self.page
        self._open(page)

        page.locator("#debit").focus()
        page.keyboard.press("Control+A")
        page.keyboard.type("250")
        self.assertEqual(page.locator("#debit").input_value(), "250")

        page.keyboard.press("Tab")
        focused = page.evaluate("() => document.activeElement && document.activeElement.id")
        self.assertEqual(focused, "init-btn", "Tab from the debit input should reach Init")
        focus_style = page.evaluate(
            "() => { const s = getComputedStyle(document.activeElement);"
            " return { style: s.outlineStyle, width: s.outlineWidth, color: s.outlineColor }; }"
        )
        self.assertNotEqual(focus_style["style"], "none", f"focus outline must be visible: {focus_style}")
        self.assertEqual(focus_style["width"], "3px", f"focus outline width: {focus_style}")

        page.keyboard.press("Enter")
        expect(page.locator("#run-phase")).to_have_text("source", timeout=10000)
        expect(page.locator("#pf-run")).to_have_text("payments")
        expect(page.locator("#pf-debit")).to_have_text("250")
        expect(page.locator("#pf-inside")).to_have_text("750")
        self.assertIn("#run=payments", page.url)
        self._assert_page_safety(page)

    # -- 9. duplicate actions ----------------------------------------------

    def test_09_double_click_init_creates_one_run(self):
        page = self.page
        self._open(page)
        page.fill("#run-id", "dup-run")
        page.fill("#debit", "100")
        self.requests.clear()

        # Two synchronous clicks in the same task: the first disables the button
        # before any await, so the second must be ignored.
        page.evaluate(
            "() => { const button = document.getElementById('init-btn'); button.click(); button.click(); }"
        )
        expect(page.locator("#pf-run")).to_have_text("dup-run", timeout=10000)
        expect(page.locator("#run-phase")).to_have_text("source", timeout=10000)
        expect(page.locator("#init-btn")).to_be_enabled(timeout=10000)

        deadline = time.time() + 2
        while time.time() < deadline:
            posts = [url for method, url in self.requests if method == "POST" and url.endswith("/v1/runs")]
            if posts:
                break
            time.sleep(0.05)
        posts = [url for method, url in self.requests if method == "POST" and url.endswith("/v1/runs")]
        self.assertEqual(len(posts), 1, f"expected one POST /v1/runs, saw {len(posts)}: {self.requests}")

        snapshot = self._snapshot(page)
        self.assertEqual(
            [event["type"] for event in snapshot["events"]].count("run.created"),
            1,
            "exactly one run.created event",
        )
        self.assertEqual(snapshot["operations"], [])
        self.assertEqual(page.locator("#init-error").inner_text().strip(), "")

        # Reloading shows the same single run and no error.
        page.reload(wait_until="domcontentloaded")
        expect(page.locator("#pf-run")).to_have_text("dup-run", timeout=10000)
        expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)
        snapshot = self._snapshot(page)
        self.assertEqual(snapshot["run"]["id"], "dup-run")
        self.assertEqual(
            [event["type"] for event in snapshot["events"]].count("run.created"),
            1,
        )
        self.assertEqual(page.locator("#init-error").inner_text().strip(), "")
        self.assertEqual(page.locator("#global-error").inner_text().strip(), "")
        self._assert_page_safety(page)


    # -- 10. decisions and comparison --------------------------------------

    def test_10_decisions_and_comparison_trace_all_outcomes(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        self._capture_until_ready(page)
        self._fork_three(page)
        branches = self._snapshot_branches(page)
        self.assertEqual(len(branches), 3)
        a, b, c = [branch["branchId"] for branch in branches]

        # Cancel on the confirmation step must not dispatch a decision.
        select = page.locator(f'[data-testid="decision-select-{a}"]')
        expect(select).to_be_enabled(timeout=5000)
        select.select_option("commit")
        page.locator(f'[data-testid="decide-button-{a}"]').click()
        confirm = page.locator('[data-testid="decision-confirm"]')
        expect(confirm).to_be_visible(timeout=5000)
        self.assertIn(a, confirm.inner_text())
        page.locator('[data-testid="cancel-decide"]').click()
        expect(confirm).to_be_hidden(timeout=5000)
        time.sleep(0.2)
        branch_a = [br for br in self._snapshot(page)["branches"] if br["branchId"] == a][0]
        self.assertIsNone(branch_a.get("decisionIntent"), "Cancel must not dispatch a decision")
        self.assertEqual(branch_a["state"], "verified")

        self._decide(page, a, "commit", 900)
        self._wait_branch_state(page, a, "decided", 900)
        self._decide(page, b, "rollback", 1000)
        self._wait_branch_state(page, b, "decided", 1000)
        self._decide(page, c, "extra", 700)
        self._wait_branch_state(page, c, "decided", 700)

        # Comparison: source 1000 unchanged plus all three branch outcomes.
        source_row = page.locator('[data-testid="comparison-row-source"]')
        expect(source_row).to_be_visible()
        self.assertEqual(source_row.locator('[data-col="observed"]').inner_text().strip(), "1000")
        self.assertEqual(source_row.locator('[data-col="match"]').inner_text().strip(), "PASS")
        self.assertEqual(source_row.get_attribute("data-match"), "pass")
        for branch_id, expected in ((a, "900"), (b, "1000"), (c, "700")):
            row = page.locator(f'[data-testid="comparison-row-{branch_id}"]')
            expect(row).to_be_visible()
            self.assertEqual(row.locator('[data-col="expected"]').inner_text().strip(), expected)
            self.assertEqual(row.locator('[data-col="observed"]').inner_text().strip(), expected)
            self.assertEqual(row.locator('[data-col="match"]').inner_text().strip(), "PASS")
            self.assertEqual(row.get_attribute("data-match"), "pass")
            outcome = page.locator(f'[data-testid="decision-outcome-{branch_id}"]')
            expect(outcome).to_have_attribute("data-match", "pass")
            self.assertIn("PASS", outcome.inner_text())
            self.assertIn(expected, outcome.inner_text())
            decision_row = page.locator(f'[data-testid="decision-row-{branch_id}"]')
            self.assertIn("acknowledged true", decision_row.inner_text())

        # Evidence proof and branch matchedProof fields are visible, not unknown.
        for field_id, expected in (
            ("proof-version", "1"),
            ("proof-appPid", "1"),
            ("proof-nonce", "a" * 32),
            ("proof-backendPid", "2"),
            ("proof-xid", "123"),
            ("proof-tempUuid", "123e4567-e89b-42d3-a456-426614174000"),
            ("proof-balance", "900"),
        ):
            expect(page.locator(f"#{field_id}")).to_have_text(expected)
        self.assertIn("Live server observations", page.locator("#proof-source").inner_text())
        for branch_id in (a, b, c):
            for field, expected in (
                ("nonce", "a" * 32),
                ("appPid", "1"),
                ("backendPid", "2"),
                ("xid", "123"),
                ("tempUuid", "123e4567-e89b-42d3-a456-426614174000"),
                ("balance", "900"),
            ):
                expect(page.locator(f'[data-testid="matched-proof-{branch_id}-{field}"]')).to_have_text(expected)
            row_text = page.locator(f'[data-testid="decision-row-{branch_id}"]').inner_text()
            self.assertIn("a" * 32, row_text)
            self.assertIn("Final observer", row_text)
        self._assert_page_safety(page)

    # -- 11. unknown outcome stops the sequence ----------------------------

    def test_11_unknown_outcome_stops_sequence_until_reconcile(self):
        page = self.page
        self._open(page)
        self._init_run(page, "unknown-run", 100)
        self._capture_until_ready(page)
        page.fill("#copies", "2")
        page.click("#fork-btn")
        branches = self._wait_branches(page, 2)
        a, b = [branch["branchId"] for branch in branches]

        self._decide(page, a, "commit", 900)
        self._wait_branch_state(page, a, "unknown", None)

        banner = page.locator('[data-testid="unknown-banner"]')
        expect(banner).to_be_visible(timeout=10000)
        banner_text = banner.inner_text()
        self.assertIn("Sequence stopped", banner_text)
        self.assertIn("unknown", banner_text.lower())

        row_a = page.locator(f'[data-testid="decision-row-{a}"]')
        expect(row_a).to_have_attribute("data-state", "unknown")
        self.assertIn("simulated lost reply", row_a.inner_text())
        self.assertIn("UNKNOWN", page.locator(f'[data-testid="decision-outcome-{a}"]').inner_text())
        self.assertIn("simulated lost reply", page.locator(f'[data-testid="branch-failure-{a}"]').inner_text())
        self.assertEqual(page.locator(f'[data-testid="decide-button-{a}"]').count(), 0)

        expect(page.locator(f'[data-testid="decide-button-{b}"]')).to_be_disabled()
        expect(page.locator(f'[data-testid="decision-select-{b}"]')).to_be_disabled()
        expect(page.locator("#capture-btn")).to_be_disabled()
        expect(page.locator("#fork-btn")).to_be_disabled()
        expect(page.locator("#init-btn")).to_be_disabled()
        reconcile = page.locator('[data-testid="reconcile-button"]')
        expect(reconcile).to_be_enabled()

        def decision_posts():
            return [url for method, url in self.requests if method == "POST" and "/decisions" in url]

        posts_before = len(decision_posts())
        reconcile.click()
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.payload && op.payload.type === 'reconcile'"
            " && op.state === 'succeeded'); }",
            timeout=15000,
        )
        expect(page.locator("#recovery-result")).to_have_text("succeeded")

        # Branch 1 stays unknown and is not decidable; branch 2 stays stopped.
        branch_a = [br for br in self._snapshot(page)["branches"] if br["branchId"] == a][0]
        self.assertEqual(branch_a["state"], "unknown")
        self.assertEqual(page.locator(f'[data-testid="decide-button-{a}"]').count(), 0)
        expect(page.locator(f'[data-testid="decide-button-{b}"]')).to_be_disabled()
        expect(banner).to_be_visible()
        self.assertEqual(len(decision_posts()), posts_before, "no further decision may be dispatched")
        self._assert_page_safety(page)

    # -- 12. mixed fork quarantine -----------------------------------------

    def test_12_mixed_fork_quarantines_branch_with_reason(self):
        page = self.page
        self._open(page)
        self._init_run(page, "mixed-run", 100)
        self._capture_until_ready(page)
        page.fill("#copies", "2")
        page.click("#fork-btn")
        branches = self._wait_branches(page, 2)
        a, b = [branch["branchId"] for branch in branches]
        states = {branch["branchId"]: branch["state"] for branch in branches}
        self.assertEqual(states[a], "verified")
        self.assertEqual(states[b], "quarantined")

        row_b = page.locator(f'[data-testid="decision-row-{b}"]')
        expect(row_b).to_have_attribute("data-state", "quarantined")
        row_text = row_b.inner_text()
        self.assertIn("proof mismatch: nonce", row_text)
        self.assertIn("mismatches: nonce", row_text)
        failure = page.locator(f'[data-testid="branch-failure-{b}"]').inner_text()
        self.assertIn("proof mismatch: nonce", failure)
        self.assertIn("nonce", failure)
        self.assertIn("proof mismatch: nonce", page.locator('[data-testid="branch-failures"]').inner_text())
        self.assertEqual(page.locator(f'[data-testid="decide-button-{b}"]').count(), 0)
        expect(page.locator('[data-testid="unknown-banner"]')).to_be_hidden()

        # The verified sibling stays decidable.
        expect(page.locator(f'[data-testid="decide-button-{a}"]')).to_be_enabled()
        self._decide(page, a, "commit", 900)
        self._wait_branch_state(page, a, "decided", 900)
        self._assert_page_safety(page)

    # -- 13. blocked recovery ----------------------------------------------

    def test_13_blocked_capture_requires_reconcile(self):
        page = self.page
        self._open(page)
        self._init_run(page, "blocked-run", 100)
        expect(page.locator("#capture-btn")).to_be_enabled(timeout=10000)
        page.click("#capture-btn")
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); return s && s.run && s.run.phase === 'blocked'; }",
            timeout=15000,
        )
        expect(page.locator("#capture-state")).to_have_text("blocked")
        banner = page.locator('[data-testid="unknown-banner"]')
        expect(banner).to_be_visible()
        banner_text = banner.inner_text()
        self.assertIn("Sequence stopped", banner_text)
        self.assertIn("blocked", banner_text)
        self.assertIn("simulated capture block", banner_text)

        expect(page.locator("#init-btn")).to_be_disabled()
        expect(page.locator("#capture-btn")).to_be_disabled()
        expect(page.locator("#fork-btn")).to_be_disabled()
        reconcile = page.locator('[data-testid="reconcile-button"]')
        expect(reconcile).to_be_enabled()

        reconcile.click()
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.payload && op.payload.type === 'reconcile'"
            " && op.state === 'blocked'); }",
            timeout=15000,
        )
        expect(page.locator("#recovery-result")).to_have_text("blocked")
        expect(page.locator("#recovery-error")).to_contain_text("simulated unresolved resource")
        self.assertIn("simulated unresolved resource", page.locator('[data-testid="recovery-issues"]').inner_text())
        self.assertIn("simulated unresolved resource", page.locator('[data-testid="operation-errors"]').inner_text())

        # Mutating actions stay disabled; reconcile remains available to retry.
        expect(page.locator("#init-btn")).to_be_disabled()
        expect(page.locator("#capture-btn")).to_be_disabled()
        expect(page.locator("#fork-btn")).to_be_disabled()
        expect(reconcile).to_be_enabled()
        expect(banner).to_be_visible()
        self._assert_page_safety(page)

    # -- 14. teardown review -----------------------------------------------

    def test_14_teardown_review_requires_exact_run_id(self):
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        confirm_input = page.locator('[data-testid="destroy-confirm-input"]')
        destroy_button = page.locator('[data-testid="destroy-button"]')
        expect(confirm_input).to_be_visible()
        expect(destroy_button).to_be_disabled()

        confirm_input.fill("payments ")
        expect(destroy_button).to_be_disabled()
        confirm_input.fill("wrong")
        expect(destroy_button).to_be_disabled()
        confirm_input.fill("payments")
        expect(destroy_button).to_be_enabled(timeout=5000)

        # An active queued/running operation disables Destroy even with the exact id.
        page.click("#capture-btn")
        expect(page.locator("#capture-state")).to_have_text(re.compile(r"queued|running"), timeout=3000)
        expect(destroy_button).to_be_disabled()
        expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=15000)
        expect(page.locator("#capture-state")).to_have_text("succeeded", timeout=5000)
        expect(destroy_button).to_be_enabled(timeout=5000)

        page.fill("#copies", "2")
        page.click("#fork-btn")
        branches = self._wait_branches(page, 2)
        scope = page.locator('[data-testid="teardown-scope"]').inner_text()
        for token in ("net_src", "dsk_app", "dsk_db", "source-app", "source-db", "mch_app", "mch_db"):
            self.assertIn(token, scope, f"teardown scope missing {token!r}")
        for branch in branches:
            self.assertIn(branch["branchId"], scope)
        self.assertIn("net_child_1", scope)
        self.assertIn("net_child_2", scope)

        # The typed confirmation survives snapshot refreshes.
        self.assertEqual(confirm_input.input_value(), "payments")
        expect(destroy_button).to_be_enabled(timeout=5000)

        destroy_button.click()
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.payload && op.payload.type === 'destroy'"
            " && op.state === 'succeeded'); }",
            timeout=15000,
        )
        expect(page.locator('[data-testid="destroy-status"]')).to_have_text("succeeded")
        snapshot = self._snapshot(page)
        destroy_ops = [op for op in snapshot["operations"] if op["payload"].get("type") == "destroy"]
        self.assertEqual(len(destroy_ops), 1)
        self.assertEqual(destroy_ops[0]["payload"]["confirm"], "payments")
        self._assert_page_safety(page)

    # -- 15. mobile decisions, comparison and teardown ---------------------

    def test_15_mobile_shows_decisions_comparison_recovery_and_teardown(self):
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs",
            {
                "requestId": "mobile-init-f25",
                "runId": "payments",
                "imageDigest": "fission-guest",
                "clusterId": "local",
                "source": {"app": "source-app", "db": "source-db"},
                "debit": 100,
            },
        )
        self.assertEqual(status, 201)
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs/payments/captures",
            {"requestId": "mobile-cap-f25", "expectedRevision": 0, "name": "before-commit"},
        )
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        while time.time() < deadline:
            _, snap = api_call(self.server, "GET", "/v1/runs/payments")
            if any(cp["status"] == "ready" for cp in snap["checkpoints"]):
                break
            time.sleep(0.05)
        else:
            self.fail("seeded capture did not become ready")

        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs/payments/forks",
            {
                "requestId": "mobile-fork-f25",
                "expectedRevision": 1,
                "checkpointId": "payments:1",
                "count": 2,
            },
        )
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        while time.time() < deadline:
            _, snap = api_call(self.server, "GET", "/v1/runs/payments")
            if len(snap["branches"]) == 2 and all(b["state"] == "verified" for b in snap["branches"]):
                break
            time.sleep(0.05)
        else:
            self.fail("seeded fork did not create two verified branches")
        branch_ids = sorted(branch["branchId"] for branch in snap["branches"])
        status, _ = api_call(
            self.server,
            "POST",
            f"/v1/runs/payments/branches/{branch_ids[0]}/decisions",
            {"requestId": "mobile-decide-f25", "expectedRevision": 2, "decision": "commit"},
        )
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        while time.time() < deadline:
            _, snap = api_call(self.server, "GET", "/v1/runs/payments")
            decided = [b for b in snap["branches"] if b["branchId"] == branch_ids[0]]
            if decided and decided[0]["state"] == "decided" and decided[0]["finalObserver"] == 900:
                break
            time.sleep(0.05)
        else:
            self.fail("seeded decision did not complete")

        context, page = self._new_page({"width": 390, "height": 844})
        try:
            page.goto(f"{self.server.url}/#run=payments", wait_until="domcontentloaded")
            expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)
            expect(page.locator("#pf-run")).to_have_text("payments", timeout=10000)
            page.wait_for_function(
                "() => { const s = window.fissionSnapshot();"
                " return s && Array.isArray(s.branches) && s.branches.length === 2; }",
                timeout=10000,
            )

            metrics = page.evaluate(
                "() => ({ scrollWidth: document.documentElement.scrollWidth, innerWidth: window.innerWidth })"
            )
            self.assertLessEqual(
                metrics["scrollWidth"],
                metrics["innerWidth"] + 1,
                f"horizontal overflow on mobile: {metrics}",
            )

            for selector in (
                '[data-testid="evidence-proof"]',
                f'[data-testid="decision-row-{branch_ids[1]}"]',
                f'[data-testid="decision-select-{branch_ids[1]}"]',
                f'[data-testid="decide-button-{branch_ids[1]}"]',
                '[data-testid="comparison-row-source"]',
                f'[data-testid="comparison-row-{branch_ids[0]}"]',
                f'[data-testid="comparison-row-{branch_ids[1]}"]',
                "#recovery",
                '[data-testid="reconcile-button"]',
                '[data-testid="teardown-scope"]',
                '[data-testid="destroy-confirm-input"]',
                '[data-testid="destroy-button"]',
            ):
                expect(page.locator(selector)).to_be_visible(timeout=5000)

            comparison_a = page.locator(f'[data-testid="comparison-row-{branch_ids[0]}"]')
            self.assertIn("900", comparison_a.inner_text())
            self.assertIn("PASS", comparison_a.inner_text())
            self.assertIn("a" * 32, page.locator('[data-testid="evidence-proof"]').inner_text())
            self.assertIn("net_src", page.locator('[data-testid="teardown-scope"]').inner_text())
            self._assert_page_safety(page)
        finally:
            context.close()

    # -- 16. unknowns render literally -------------------------------------

    def test_16_missing_proof_fields_render_as_unknown(self):
        page = self.page
        self._open(page)
        self._init_run(page, "mixed-run", 100)
        self._capture_until_ready(page)
        page.fill("#copies", "2")
        page.click("#fork-btn")
        branches = self._wait_branches(page, 2)
        verified, quarantined = branches[0], branches[1]
        self.assertEqual(verified["state"], "verified")
        self.assertEqual(quarantined["state"], "quarantined")
        self.assertIsNone(quarantined["matchedProof"])
        qid = quarantined["branchId"]

        for field in ("nonce", "appPid", "backendPid", "xid", "tempUuid", "balance"):
            locator = page.locator(f'[data-testid="matched-proof-{qid}-{field}"]')
            expect(locator).to_have_text("unknown")
            self.assertEqual(locator.inner_text().strip(), "unknown")
        # Verified sibling has real values, not unknowns.
        expect(page.locator(f'[data-testid="matched-proof-{verified["branchId"]}-nonce"]')).to_have_text("a" * 32)
        expect(page.locator(f'[data-testid="matched-proof-{verified["branchId"]}-balance"]')).to_have_text("900")

        row = page.locator(f'[data-testid="comparison-row-{qid}"]')
        expect(row).to_be_visible()
        self.assertEqual(row.locator('[data-col="observed"]').inner_text().strip(), "unknown")
        self.assertEqual(row.locator('[data-col="expected"]').inner_text().strip(), "unknown")
        self.assertEqual(row.locator('[data-col="match"]').inner_text().strip(), "QUARANTINED")
        lineage = row.locator('[data-col="lineage"]').inner_text()
        self.assertIn("unknown", lineage)
        self.assertIn("pnt_app", lineage)
        self.assertIn("net_child_2", lineage)
        self.assertIn("matched proof is unknown", page.locator('[data-testid="evidence-unknowns"]').inner_text())
        self._assert_page_safety(page)

    # -- 17. delayed decision disables controls while in flight ------------

    def test_17_delayed_decision_keeps_controls_disabled_until_done(self):
        self.server.terminate(graceful=True)
        self.server = ConsoleServer(
            Path(self.tmpdir) / "store-delayed.sqlite",
            decision_delay_ms=1500,
        )
        page = self.page
        self._open(page)
        self._init_run(page, "payments", 100)
        self._capture_until_ready(page)
        page.fill("#copies", "1")
        page.click("#fork-btn")
        branches = self._wait_branches(page, 1)
        branch_id = branches[0]["branchId"]

        self._decide(page, branch_id, "commit", 900)
        # The confirmation closes and the branch moves to deciding/unknown stop state.
        expect(page.locator('[data-testid="decision-confirm"]')).to_be_hidden(timeout=3000)
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " const ops = s.operations || [];"
            " const b = (s.branches || [])[0];"
            " return ops.some(op => op.payload && op.payload.type === 'decision'"
            " && (op.state === 'queued' || op.state === 'running')) || (b && b.state === 'deciding'); }",
            timeout=3000,
        )
        expect(page.locator("#capture-btn")).to_be_disabled()
        expect(page.locator("#fork-btn")).to_be_disabled()
        disabled_state = page.evaluate(
            "() => ({"
            " capture: document.getElementById('capture-btn').disabled,"
            " fork: document.getElementById('fork-btn').disabled,"
            " select: document.querySelector('[data-testid^=\"decision-select-\"]')?.disabled ?? null,"
            " decide: document.querySelector('[data-testid^=\"decide-button-\"]')?.disabled ?? null,"
            "})"
        )
        self.assertTrue(disabled_state["capture"], "Capture must be disabled while a decision is in flight")
        self.assertTrue(disabled_state["fork"], "Fork must be disabled while a decision is in flight")
        self.assertTrue(disabled_state["select"], "Decision select must be disabled while a decision is in flight")
        self.assertTrue(disabled_state["decide"], "Decide button must be disabled while a decision is in flight")

        self._wait_branch_state(page, branch_id, "decided", 900)
        expect(page.locator('[data-testid="unknown-banner"]')).to_be_hidden(timeout=5000)
        decision_posts = [
            url for method, url in self.requests if method == "POST" and "/decisions" in url
        ]
        self.assertEqual(len(decision_posts), 1, "confirm must dispatch exactly one decision")
        self._assert_page_safety(page)

    # -- 18. stale operation recovery --------------------------------------

    def test_18_reconcile_enabled_with_stale_running_operation(self):
        store_path = Path(self.tmpdir) / "store.sqlite"

        # Seed a run with a completed capture, then move the operation row back
        # to 'running' directly in the store to simulate a coordinator crash
        # mid-operation. The running test server has no in-memory dispatch for it.
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs",
            {
                "requestId": "stale-init-1",
                "runId": "stale-run",
                "imageDigest": "fission-guest",
                "clusterId": "local",
                "source": {"app": "source-app", "db": "source-db"},
                "debit": 100,
            },
        )
        self.assertEqual(status, 201)
        status, _ = api_call(
            self.server,
            "POST",
            "/v1/runs/stale-run/captures",
            {"requestId": "stale-cap-1", "expectedRevision": 0, "name": "before-commit"},
        )
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        while time.time() < deadline:
            _, snap = api_call(self.server, "GET", "/v1/runs/stale-run")
            op = next((o for o in snap["operations"] if o["requestId"] == "stale-cap-1"), None)
            if op is not None and op["state"] == "succeeded":
                break
            time.sleep(0.05)
        else:
            self.fail("seeded capture did not succeed")

        conn = sqlite3.connect(str(store_path), timeout=5)
        try:
            conn.execute(
                "UPDATE operations SET state = 'running' WHERE request_id = ?",
                ("stale-cap-1",),
            )
            conn.commit()
        finally:
            conn.close()

        page = self.page
        page.goto(f"{self.server.url}/#run=stale-run", wait_until="domcontentloaded")
        expect(page.locator("#connection-status")).to_have_text("Live", timeout=10000)
        expect(page.locator("#pf-run")).to_have_text("stale-run", timeout=10000)
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.requestId === 'stale-cap-1'"
            " && op.state === 'running'); }",
            timeout=10000,
        )

        # Reconcile stays enabled despite the stale running operation; the
        # mutating controls stay disabled.
        reconcile = page.locator('[data-testid="reconcile-button"]')
        expect(reconcile).to_be_enabled(timeout=5000)
        expect(page.locator("#capture-btn")).to_be_disabled()
        expect(page.locator("#fork-btn")).to_be_disabled()
        page.fill('[data-testid="destroy-confirm-input"]', "stale-run")
        expect(page.locator('[data-testid="destroy-button"]')).to_be_disabled()

        reconcile.click()
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.payload && op.payload.type === 'reconcile'"
            " && op.state === 'succeeded'); }",
            timeout=15000,
        )
        expect(page.locator("#recovery-result")).to_have_text("succeeded")
        expect(page.locator("#reconcile-inline-error")).to_be_hidden()
        expect(reconcile).to_be_enabled()
        self._assert_page_safety(page)

        # With a genuinely active operation the server rejects reconcile with
        # 409 busy; the console shows the error inline and stays consistent.
        self.server.terminate(graceful=True)
        # Close the first page so its reconnect timers cannot hit the old port,
        # then start a fresh server and page for the active-operation check.
        try:
            self.page.close()
        except Exception:
            pass
        self.server = ConsoleServer(
            Path(self.tmpdir) / "store-active.sqlite",
            capture_delay_ms=1500,
        )
        self.page = self.context.new_page()
        self._track(self.page)
        self.requests.clear()
        page = self.page
        reconcile = page.locator('[data-testid="reconcile-button"]')
        self._open(page)
        self._init_run(page, "payments", 100)
        expect(page.locator("#capture-btn")).to_be_enabled(timeout=10000)
        page.click("#capture-btn")
        page.wait_for_function(
            "() => { const s = window.fissionSnapshot(); if (!s) return false;"
            " return (s.operations || []).some(op => op.payload && op.payload.type === 'capture'"
            " && (op.state === 'queued' || op.state === 'running')); }",
            timeout=5000,
        )
        expect(reconcile).to_be_enabled(timeout=5000)
        expect(page.locator("#capture-btn")).to_be_disabled()
        reconcile.click()
        expect(page.locator("#reconcile-inline-error")).to_contain_text("run is busy", timeout=5000)
        expect(reconcile).to_be_enabled(timeout=5000)
        expect(page.locator("#checkpoint-status")).to_have_text("ready", timeout=15000)
        expect(page.locator("#capture-state")).to_have_text("succeeded", timeout=5000)
        self._assert_page_safety(page)


if __name__ == "__main__":
    unittest.main()
