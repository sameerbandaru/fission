"""F39: Multi-session relay hub keyed by participant/session ID.

Reuses the proven single-session Relay barrier state machine from relay.py,
adding session-scoped ticket verification, independent epochs/generations,
and cross-session isolation checks.
"""
import secrets
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

from relay import Boundary, Relay, verify

HOME = "127.0.0.1"
TICKET_BYTES = 32


def _read_exact(stream, count):
    buf = bytearray()
    while len(buf) < count:
        chunk = stream.read(count - len(buf))
        if not chunk:
            raise EOFError("short handshake frame")
        buf.extend(chunk)
    return bytes(buf)


def encode_session_handshake(session_id, ticket_hex):
    sid = session_id.encode("utf-8")
    if not sid or len(sid) > 64:
        raise ValueError("session_id must be 1..64 UTF-8 bytes")
    ticket = bytes.fromhex(ticket_hex)
    if len(ticket) != TICKET_BYTES:
        raise ValueError(f"ticket must be {TICKET_BYTES} bytes")
    return bytes([len(sid)]) + sid + ticket


def decode_session_handshake(stream):
    length_byte = _read_exact(stream, 1)
    sid_len = length_byte[0]
    if sid_len == 0 or sid_len > 64:
        raise ValueError("invalid session id length")
    session_id = _read_exact(stream, sid_len).decode("utf-8")
    ticket = _read_exact(stream, TICKET_BYTES)
    return session_id, ticket


def verify_multi(epoch, expected_sessions, app_boundaries, db_boundaries):
    """Verify reciprocal byte counts and matching epoch/generation for every session."""
    if not expected_sessions:
        raise ValueError("expected_sessions must be non-empty")
    expected = set(expected_sessions)
    if set(app_boundaries.keys()) != expected or set(db_boundaries.keys()) != expected:
        raise ValueError(
            f"session coverage mismatch: expected={sorted(expected)}, "
            f"app={sorted(app_boundaries.keys())}, db={sorted(db_boundaries.keys())}"
        )
    verified = {}
    for sid in sorted(expected):
        app_b = app_boundaries[sid]
        db_b = db_boundaries[sid]
        verify(epoch, app_b, db_b)
        verified[sid] = {
            "epoch": epoch,
            "generation": app_b.generation,
            "appToDb": app_b.sent,
            "dbToApp": app_b.received,
        }
    return verified


class MultiRelayHub:
    """Database-side hub managing one independent Relay per app session."""

    def __init__(self, pg_port, bind=HOME, *, listen_port=0, timeout=10):
        self.pg_port = int(pg_port)
        self.bind = bind
        self.timeout = timeout
        self._lock = threading.RLock()
        self._relays = {}
        self._pending_tickets = {}  # session_id -> ticket_bytes
        self._pending_futures = {}  # session_id -> Future
        self._pool = ThreadPoolExecutor(max_workers=8)
        self._listener = None
        self._listen_port = listen_port
        self._accept_thread = None
        self._stop = threading.Event()
        self.port = None

    def start_listener(self):
        with self._lock:
            if self._listener is not None:
                return self.port
            srv = socket.create_server((self.bind, self._listen_port))
            srv.settimeout(0.2)
            self._listener = srv
            self.port = srv.getsockname()[1]
            self._stop.clear()
            self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
            self._accept_thread.start()
            return self.port

    def close(self):
        self._stop.set()
        with self._lock:
            srv = self._listener
            self._listener = None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2)
        self._pool.shutdown(wait=False)

    def register_ticket(self, session_id, ticket_hex):
        """Expect one incoming relay connection for session_id authenticated by ticket_hex."""
        ticket = bytes.fromhex(ticket_hex)
        if len(ticket) != TICKET_BYTES:
            raise ValueError(f"ticket must be {TICKET_BYTES} bytes")
        with self._lock:
            relay = self._relays.get(session_id)
            if relay is not None and relay.status()["phase"] not in ("idle", "sealed"):
                raise ValueError(f"session {session_id} already active or failed")
            if session_id in self._pending_tickets:
                raise ValueError(f"session {session_id} already waiting for a ticket")
            self._pending_tickets[session_id] = ticket
        self.start_listener()
        return self.port

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                link, _addr = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self._pool.submit(self._handle_incoming, link)

    def _handle_incoming(self, link):
        try:
            link.settimeout(self.timeout)
            with link.makefile("rb", buffering=0) as stream:
                session_id, ticket = decode_session_handshake(stream)
            with self._lock:
                expected = self._pending_tickets.get(session_id)
                if expected is None or not secrets.compare_digest(ticket, expected):
                    link.sendall(b"-")
                    link.close()
                    return
                del self._pending_tickets[session_id]
                relay = self._relays.get(session_id)
            if relay is None:
                local = socket.create_connection((HOME, self.pg_port), timeout=5)
                relay = Relay(local, "db", timeout=self.timeout)
                with self._lock:
                    self._relays[session_id] = relay
            link.sendall(b"+")
            relay.attach(link)
        except Exception:
            try:
                link.close()
            except OSError:
                pass

    def status(self, session_id=None):
        with self._lock:
            if session_id is not None:
                relay = self._relays.get(session_id)
                return relay.status() if relay else {
                    "role": "db", "phase": "idle", "epoch": 0, "generation": 0,
                }
            return {sid: r.status() for sid, r in sorted(self._relays.items())}

    def snapshot(self, session_id):
        with self._lock:
            relay = self._relays.get(session_id)
            if relay is None:
                return {
                    "role": "db", "phase": "idle", "epoch": 0, "generation": 0,
                    "sent": 0, "received": 0,
                }
            return relay.snapshot()

    def wait_attached(self, session_id, timeout=10):
        import time
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                relay = self._relays.get(session_id)
                if relay is not None and relay.status()["phase"] == "open":
                    return relay.status()
            time.sleep(0.02)
        raise TimeoutError(f"session {session_id} did not attach within {timeout}s")

    def arm(self, session_id, epoch, generation, peer="app"):
        with self._lock:
            relay = self._relays.get(session_id)
        if relay is None:
            raise ValueError(f"unknown session {session_id}")
        relay.arm(int(epoch), int(generation), peer)
        return relay.status()

    def disarm(self, session_id, epoch):
        with self._lock:
            relay = self._relays.get(session_id)
        if relay is None:
            raise ValueError(f"unknown session {session_id}")
        relay.disarm(int(epoch))
        return relay.status()

    def seal(self, session_id, epoch):
        with self._lock:
            relay = self._relays.get(session_id)
        if relay is None:
            raise ValueError(f"unknown session {session_id}")
        return relay.seal(int(epoch))

    def seal_as_dict(self, session_id, epoch):
        return asdict(self.seal(session_id, epoch))

    def sessions(self):
        with self._lock:
            return sorted(self._relays.keys())
