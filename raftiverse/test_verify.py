#!/usr/bin/env python3
"""Unit tests for raftiverse/verify.py formal invariants."""
import unittest
from verify import (
    check_at_most_once,
    check_cut_receipts,
    check_durability,
    check_election_safety,
    check_linearizability,
    check_log_matching,
    check_state_machine_safety,
)


class TestRaftiverseVerifier(unittest.TestCase):
    def test_election_safety_catches_split_brain(self):
        snaps = [
            {"step": "s1", "nodes": {"n1": {"role": "leader", "term": 2}, "n2": {"role": "follower", "term": 2}}},
            {"step": "s2", "nodes": {"n1": {"role": "leader", "term": 2}, "n2": {"role": "leader", "term": 2}}},
        ]
        v = check_election_safety(snaps)
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0]["invariant"], "election_safety")

    def test_log_matching_and_state_machine_safety(self):
        a = [
            {"index": 0, "term": 0, "command": {}},
            {"index": 1, "term": 1, "command": {"kind": "set", "key": "x", "value": 1}},
            {"index": 2, "term": 2, "command": {"kind": "set", "key": "x", "value": 2}},
        ]
        b = [
            {"index": 0, "term": 0, "command": {}},
            {"index": 1, "term": 1, "command": {"kind": "set", "key": "x", "value": 1}},
            {"index": 2, "term": 3, "command": {"kind": "set", "key": "x", "value": 3}},
        ]
        self.assertEqual(check_log_matching({"n1": {"log": a}, "n2": {"log": b}}), [])
        v = check_state_machine_safety({
            "n1": {"commitIndex": 2, "log": a},
            "n2": {"commitIndex": 2, "log": b},
        })
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0]["invariant"], "state_machine_safety")

    def test_durability_catches_figure8_overwrite(self):
        acked = [{"opId": "w2", "index": 2, "term": 2, "value": 2}]
        nodes = {
            "n2": {"commitIndex": 3, "log": [
                {"index": 0, "term": 0, "command": {}},
                {"index": 1, "term": 1, "command": {"opId": "w1", "value": 1}},
                {"index": 2, "term": 3, "command": {"opId": "w3", "value": 3}},
                {"index": 3, "term": 5, "command": {"kind": "noop"}},
            ]}
        }
        v = check_durability(acked, nodes)
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0]["invariant"], "committed_durability")

    def test_at_most_once_catches_duplicate_apply(self):
        log = [
            {"index": 0, "term": 0, "command": {}},
            {"index": 1, "term": 1, "command": {"kind": "incr", "key": "b", "value": 10, "clientId": "c1", "seq": 1}},
            {"index": 2, "term": 1, "command": {"kind": "incr", "key": "b", "value": 10, "clientId": "c1", "seq": 1}},
        ]
        v = check_at_most_once({"n1": {"commitIndex": 2, "log": log}})
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0]["invariant"], "at_most_once")

    def test_linearizability_catches_stale_read(self):
        history = [
            {"opId": "w1", "kind": "set", "key": "x", "value": 1, "ok": True, "result": 1, "invokeSeq": 1, "returnSeq": 2},
            {"opId": "w2", "kind": "set", "key": "x", "value": 2, "ok": True, "result": 2, "invokeSeq": 3, "returnSeq": 4},
            {"opId": "r1", "kind": "read", "key": "x", "ok": True, "result": 1, "invokeSeq": 5, "returnSeq": 6},
        ]
        v = check_linearizability(history)
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0]["status"], "violated")
        # Concurrent read CAN legitimately return 1
        concurrent = [
            history[0],
            {"opId": "w2", "kind": "set", "key": "x", "value": 2, "ok": True, "result": 2, "invokeSeq": 3, "returnSeq": 6},
            {"opId": "r1", "kind": "read", "key": "x", "ok": True, "result": 1, "invokeSeq": 4, "returnSeq": 5},
        ]
        self.assertEqual(check_linearizability(concurrent), [])

    def test_cut_receipt_conservation(self):
        cut = {
            "epoch": 1,
            "nodeReceipts": {
                "n1": {"epoch": 1, "phase": "sealed", "generation": 1, "sentFrames": 5, "recvFrames": 3, "sentBytes": 50, "recvBytes": 30},
                "n2": {"epoch": 1, "phase": "sealed", "generation": 1, "sentFrames": 3, "recvFrames": 4, "sentBytes": 30, "recvBytes": 40},
            },
            "switchReceipt": {
                "droppedCount": 0, "duplicatedCount": 0,
                "heldFrames": [{"frameId": 8}],
                "receipts": {
                    "n1": {"epoch": 1, "phase": "sealed", "generation": 1, "sentFrames": 3, "recvFrames": 5, "sentBytes": 30, "recvBytes": 50},
                    "n2": {"epoch": 1, "phase": "sealed", "generation": 1, "sentFrames": 4, "recvFrames": 3, "sentBytes": 40, "recvBytes": 30},
                },
            },
        }
        self.assertEqual(check_cut_receipts(cut), [])
        bad = dict(cut, switchReceipt={**cut["switchReceipt"], "heldFrames": []})
        self.assertEqual(len(check_cut_receipts(bad)), 1)


if __name__ == "__main__":
    unittest.main()
