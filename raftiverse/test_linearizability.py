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
        self.assertEqual(res["perKey"]["k"]["order"], ["r2", "w1", "r1"])

    def test_stale_read_after_completed_write_is_rejected(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 5},
            {"id": "r_stale", "op": "read", "key": "k", "val": "v0", "inv": 6, "ret": 10},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertFalse(res["linearizable"])
        self.assertEqual(res["violations"][0]["key"], "k")

    def test_new_old_inversion_is_rejected(self):
        # r1 sees v1 before r2 starts, yet r2 sees older v0 -> impossible in linearizable history
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v1", "inv": 0, "ret": 20},
            {"id": "r1", "op": "read", "key": "k", "val": "v1", "inv": 2, "ret": 6},
            {"id": "r2", "op": "read", "key": "k", "val": "v0", "inv": 7, "ret": 12},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertFalse(res["linearizable"])

    def test_rejected_ops_do_not_break_linearizability(self):
        history = [
            {"id": "w1", "op": "write", "key": "k", "val": "v2", "inv": 0, "ret": 5, "ok": True},
            {"id": "r_rej", "op": "read", "key": "k", "val": "", "inv": 6, "ret": 10, "ok": False},
            {"id": "r_ok", "op": "read", "key": "k", "val": "v2", "inv": 11, "ret": 15, "ok": True},
        ]
        res = check_linearizability(history, {"k": "v0"})
        self.assertTrue(res["linearizable"])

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
