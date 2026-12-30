"""F86: Real-PostgreSQL held-frame witness tests."""
import unittest

from probe import cluster
from framed_witness import run_framed_witness


class TestFramedWitness(unittest.TestCase):
    def test_held_frame_witness_releases_once_while_waiter_stays_blocked(self):
        with cluster() as (port, params):
            report = run_framed_witness(port, params)
        self.assertTrue(report["ok"], report)
        self.assertTrue(report["frameMatches"])
        self.assertTrue(report["unchangedWhileHeld"])
        self.assertEqual(report["readResult"], 900)
        self.assertEqual(report["release"]["count"], 1)
        self.assertTrue(report["release"]["duplicateRejected"])
        self.assertTrue(report["waiterStillBlocked"])
        self.assertTrue(report["alignedAfter"])
        self.assertEqual(report["observerBefore"], 1000)
        self.assertEqual(report["observerAfter"], 1000)
        self.assertEqual(report["heldFrame"]["seq"], report["senderUndelivered"][0]["seq"])

    def test_already_delivered_frame_is_rejected(self):
        with cluster() as (port, params):
            report = run_framed_witness(port, params, hold=False)
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "frame already delivered before hold")
        self.assertEqual(report["readResult"], 900)
        self.assertIsNone(report["staged"])


if __name__ == "__main__":
    unittest.main()
