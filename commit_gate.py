"""One-shot PostgreSQL simple-query COMMIT interception for a quiet app relay."""
import socket
import struct
import threading

from pg_v3_protocol import PgV3StreamParser, PgWireState


class CommitGate:
    """Wrap the app-facing socket. All ordinary traffic passes through unchanged.

    Arm only between synchronous queries. During a fault, no response byte
    crosses the app boundary. A framing error invalidates the experiment.
    """
    def __init__(self, sock):
        self.sock = sock
        self.mode = None
        self.request = bytearray()
        self.response = bytearray()
        self.stage = "idle"
        self.complete = False
        self.done = threading.Event()
        self.parser = PgV3StreamParser("backend", PgWireState(startup_done=True))

    def __getattr__(self, name):
        return getattr(self.sock, name)

    def arm(self, mode):
        if self.stage != "idle" or mode not in ("normal", "request-loss", "response-loss"):
            raise ValueError("invalid commit gate")
        self.mode = mode
        self.stage = "request"

    def _abort(self, reason):
        self.stage = "invalid"
        self.sock.shutdown(socket.SHUT_RDWR)
        self.done.set()
        raise ValueError(reason)

    def _cut(self):
        self.stage = "cut"
        self.sock.shutdown(socket.SHUT_RDWR)
        self.done.set()
        raise EOFError("injected disconnect")

    def frontend(self, chunk):
        if self.stage != "request":
            self._abort("unexpected pipelined query")
        self.request.extend(chunk)
        expected = b"Q" + struct.pack("!I", 11) + b"COMMIT\0"
        if not expected.startswith(self.request):
            self._abort("expected exactly one simple COMMIT")
        if self.request != expected:
            return None
        if self.mode == "request-loss":
            self._cut()
        self.stage = "response"
        return expected

    def recv(self, size):
        if self.stage == "idle":
            return self.sock.recv(size)
        while True:
            data = self.sock.recv(size)
            if not data:
                self._abort("incomplete request")
            packet = self.frontend(data)
            if packet is not None:
                return packet

    def sendall(self, data):
        if self.stage == "idle":
            return self.sock.sendall(data)
        if self.stage != "response" or len(self.response) + len(data) > 65536:
            self._abort("unexpected or oversized reply")
        self.response.extend(data)
        try:
            messages = self.parser.feed(data)
        except ValueError:
            self._abort("malformed backend message")
        for index, msg in enumerate(messages):
            if msg["tag"] == "C" and not self.complete and msg.get("commandTag") == "COMMIT":
                self.complete = True
            elif msg["tag"] == "Z" and self.complete and msg.get("txState") == "I":
                if index + 1 != len(messages) or self.parser._buf:
                    self._abort("trailing data")
                if self.mode == "response-loss":
                    self._cut()
                self.sock.sendall(self.response)
                self.stage = "delivered"
                self.done.set()
            else:
                self._abort("commit failed or unsupported reply")

    def receipt(self):
        if not self.done.wait(5) or self.stage not in ("delivered", "cut"):
            raise RuntimeError("inconclusive commit boundary")
        return {"fault": self.mode, "forwarded": self.complete,
                "commitComplete": self.complete, "delivered": self.stage == "delivered",
                "suppressedBytes": len(self.response) if self.stage == "cut" else 0}
