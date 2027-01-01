import unittest

from linearizability import check_linearizability


class TestLinearizability(unittest.TestCase):
    def test_concurrent_overlapping_write_and_read_is_linearizable(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 10},
            {"id": "r1", "op": "read", "key": "k", "val": "v1", "inv": 2, "ret": 8},
            {"id": "r2", "op": "read", "key": "k", "val": "v0", "inv": 1, "ret": 9},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertTrue(res["linearizable"])
        self.assertEqual(res["status"], "linearizable")
        self.assertEqual(res["perKey"]["k"]["order"], ["r2", "w1", "r1"])

    def test_stale_read_after_completed_write_is_rejected(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 5},
            {"id": "r_stale", "op": "read", "key": "k", "val": "v0", "inv": 6, "ret": 10},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertFalse(res["linearizable"])
        self.assertEqual(res["status"], "non_linearizable")
        self.assertEqual(res["violations"][0]["key"], "k")

    def test_new_old_inversion_is_rejected(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 20},
            {"id": "r1", "op": "read", "key": "k", "val": "v1", "inv": 2, "ret": 6},
            {"id": "r2", "op": "read", "key": "k", "val": "v0", "inv": 7, "ret": 12},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertFalse(res["linearizable"])
        self.assertEqual(res["status"], "non_linearizable")

    def test_rejected_reads_do_not_break_linearizability(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v2", "inv": 0, "ret": 5, "ok": True},
            {"id": "r_rej", "op": "read", "key": "k", "val": "", "inv": 6, "ret": 10, "ok": False},
            {"id": "r_ok", "op": "read", "key": "k", "val": "v2", "inv": 11, "ret": 15, "ok": True},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertTrue(res["linearizable"])

    def test_indeterminate_write_may_apply_or_not(self):
        # Indeterminate write that DID apply on the server
        applied = [
            {"id": "w_amb", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 5, "ok": False, "indeterminate": True},
            {"id": "r1", "op": "read", "key": "k", "val": "v1", "inv": 6, "ret": 8, "ok": True},
        ]
        self.assertEqual(check_linearizability(applied, {"k": "v0"})["status"], "linearizable")
        # Indeterminate write that did NOT apply on the server
        dropped = [
            {"id": "w_amb", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 5, "ok": False, "indeterminate": True},
            {"id": "r1", "op": "read", "key": "k", "val": "v0", "inv": 6, "ret": 8, "ok": True},
        ]
        self.assertEqual(check_linearizability(dropped, {"k": "v0"})["status"], "linearizable")

    def test_truncation_returns_unknown_not_false_violation(self):
        history = [
            {"id": f"w{i}", "op": "write", "key": "k", "val": f"v{i}", "inv": 0, "ret": 100}
            for i in range(6)
        ]
        history.append({"id": "r_end", "op": "read", "key": "k", "val": "impossible", "inv": 101, "ret": 105})
        res = check_linearizability(history, {"k": "v0"}, max_steps=3)
        self.assertIsNone(res["linearizable"])
        self.assertEqual(res["status"], "unknown")
        self.assertEqual(len(res["violations"]), 0)
        self.assertEqual(len(res["truncatedKeys"]), 1)

    def test_multi_key_independent_check(self):
        history = [
            {"id": "wa", "op": "write", "key": "a", "val": "1", "inv": 0, "ret": 2},
            {"id": "ra", "op": "read", "key": "a", "val": "1", "inv": 3, "ret": 4},
            {"id": "wb", "op": "write", "key": "b", "val": "x", "inv": 0, "ret": 2},
            {"id": "rb", "op": "read", "key": "b", "val": "old", "inv": 3, "ret": 4},
        ]
        res = check_linearizability(history, {"a": "0", "b": "old"})
        self.assertFalse(res["linearizable"])
        self.assertEqual([v["key"] for v in res["violations"]], ["b"])


if __name__ == "__main__":
    unittest.main()
