import socket
import struct
import unittest

from commit_gate import CommitGate


def packet(tag, payload):
    return tag + struct.pack("!I", len(payload) + 4) + payload


REQUEST = packet(b"Q", b"COMMIT\0")
COMPLETE = packet(b"C", b"COMMIT\0")
REPLY = COMPLETE + packet(b"Z", b"I")


class GateTests(unittest.TestCase):
    def gate(self, mode):
        sock, client = socket.socketpair()
        self.addCleanup(sock.close)
        self.addCleanup(client.close)
        client.settimeout(1)
        gate = CommitGate(sock)
        gate.arm(mode)
        return gate, client

    def test_no_request_bytes_escape_at_any_split(self):
        for i in range(1, len(REQUEST)):
            gate, client = self.gate("request-loss")
            self.assertIsNone(gate.frontend(REQUEST[:i]))
            with self.assertRaises(EOFError):
                gate.frontend(REQUEST[i:])
            self.assertFalse(gate.receipt()["forwarded"])
            self.assertEqual(client.recv(100), b"")

    def test_no_success_bytes_escape_at_any_split(self):
        for i in range(len(REPLY)):
            gate, client = self.gate("response-loss")
            self.assertEqual(gate.frontend(REQUEST), REQUEST)
            gate.sendall(REPLY[:i])
            with self.assertRaises(EOFError):
                gate.sendall(REPLY[i:])
            self.assertEqual(gate.receipt()["suppressedBytes"], len(REPLY))
            self.assertEqual(client.recv(100), b"")

    def test_one_byte_delivery(self):
        gate, client = self.gate("normal")
        client.sendall(REQUEST)
        self.assertEqual(gate.recv(1), REQUEST)
        for byte in REPLY:
            gate.sendall(bytes([byte]))
        self.assertTrue(gate.receipt()["delivered"])
        self.assertEqual(client.makefile("rb").read(len(REPLY)), REPLY)

    def test_invalid_replies_never_count_as_commit(self):
        for bad in [packet(b"E", b"error\0"), packet(b"C", b"ROLLBACK\0"),
                    packet(b"Z", b"I"), COMPLETE + packet(b"Z", b"T"),
                    REPLY + b"X", b"C\x00\x00\x00\x03"]:
            gate, client = self.gate("response-loss")
            gate.frontend(REQUEST)
            with self.assertRaises(ValueError):
                gate.sendall(bad)
            with self.assertRaises(RuntimeError):
                gate.receipt()
            self.assertEqual(client.recv(1), b"")

    def test_reject_unexpected_query(self):
        for data in [REQUEST + REQUEST, packet(b"Q", b"ROLLBACK\0"), b"P"]:
            gate, _ = self.gate("normal")
            with self.assertRaises(ValueError):
                gate.frontend(data)
