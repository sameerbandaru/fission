"""F87: Bounded framed transport for contention guest sessions.

Wraps FramedChannelEndpoint with a real TCP pump, PostgreSQL message splitting,
staged-frame hold/release, proper resume handshake ordering and worker quiescence.
"""
import hashlib
import secrets
import select
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from framed_relay import (
    KIND_ACK,
    KIND_DATA,
    BackpressureError,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    perform_resume_handshake,
    read_frame,
)

HOME = "127.0.0.1"
POLL = 0.01
TICKET_BYTES = 32


def _is_ready_t(payload):
    return (len(payload) == 6 and payload[0] == ord("Z") and
            int.from_bytes(payload[1:5], "big") == 5 and payload[5] == ord("T"))


def _is_ready_any(payload):
    return (len(payload) == 6 and payload[0] == ord("Z") and
            int.from_bytes(payload[1:5], "big") == 5)


class FramedSide:
    """One endpoint of a framed link attached to a local socket (client or PG)."""

    def __init__(self, role, local, *, session_id=None, gate=False, epoch=1,
                 max_inflight=512, max_frame_bytes=1024 * 1024,
                 max_inflight_bytes=8 * 1024 * 1024, timeout=10):
        if role not in ("app", "db"):
            raise ValueError("role must be 'app' or 'db'")
        self.role = role
        self.local = local
        self.local.settimeout(timeout)
        self.session_id = session_id
        self.gate = gate
        self.timeout = timeout
        self.ep = FramedChannelEndpoint(
            role, max_inflight=max_inflight, epoch=epoch,
            max_frame_bytes=max_frame_bytes, max_inflight_bytes=max_inflight_bytes,
        )
        self.phase = "idle"
        self.epoch = 0
        self.last_epoch = 0
        self.generation = 0
        self.peer = None
        self.link = None
        self.worker = None
        self.error = None
        self._stop = threading.Event()
        self._net_lock = threading.RLock()
        self.bytes_from_local = 0
        self.bytes_to_local = 0
        self._be_buf = bytearray()
        self._fe_buf = bytearray()
        self._watch_delivery = False
        self._delivery_marker = None
        self._hold_armed = False
        self._held_event = threading.Event()
        self.release_count = 0
        self.released_ready_t = 0

    # -- lifecycle -----------------------------------------------------------
    def _stop_worker(self, *, close_link=True):
        self._stop.set()
        with self._net_lock:
            w = self.worker
            link = self.link
            self.worker = None
            if close_link:
                self.link = None
        if w is not None:
            w.join(timeout=self.timeout)
        if close_link and link is not None:
            try:
                link.close()
            except OSError:
                pass
        return w is None or not w.is_alive()

    def attach(self, link, *, resume=None):
        link.settimeout(self.timeout)
        with self._net_lock:
            old_generation = self.generation
            self._stop_worker()
            self.error = None
            self.epoch = 0
            self.peer = None
            self._be_buf = bytearray()
            self._fe_buf = bytearray()
            self._watch_delivery = False
            self._delivery_marker = None
            self._hold_armed = False
            self._held_event.clear()
            do_resume = old_generation > 0 if resume is None else bool(resume)
            self.generation = self.ep.next_generation()
            if do_resume:
                perform_resume_handshake(self.role, link, self.ep, session_id=self.session_id)
            self.link = link
            self.phase = "open"
            self._stop.clear()
            self.worker = threading.Thread(target=self._pump, args=(link,), daemon=True)
            self.worker.start()
            return self.status()

    def close(self):
        self._stop_worker()
        try:
            self.local.close()
        except OSError:
            pass

    # -- barrier -------------------------------------------------------------
    def _local_quiet(self):
        if select.select([self.local], [], [], 0)[0]:
            return False
        if self._be_buf or (self._watch_delivery and self._fe_buf):
            return False
        return True

    def arm(self, epoch, generation, peer):
        epoch = int(epoch)
        generation = int(generation)
        if epoch <= 0 or generation <= 0:
            raise ValueError("epoch and generation must be positive integers")
        expected = "db" if self.role == "app" else "app"
        if peer != expected:
            raise ValueError("wrong peer role")
        with self._net_lock:
            if self.phase != "open":
                raise ValueError("relay is not open")
            if generation != self.generation:
                raise ValueError("stale generation")
            if epoch <= self.last_epoch:
                raise ValueError("epoch already consumed")
            if not self._local_quiet():
                raise ValueError("local endpoint is not quiet")
            self.epoch = epoch
            self.peer = peer
            self.last_epoch = epoch
            self.phase = "armed"
            return self.status()

    def disarm(self, epoch):
        epoch = int(epoch)
        with self._net_lock:
            if self.phase != "armed" or self.epoch != epoch:
                raise ValueError("relay is not armed for this epoch")
            self.phase = "open"
            self.epoch = 0
            self.peer = None
            return self.status()

    def seal(self, epoch):
        epoch = int(epoch)
        with self._net_lock:
            if self.phase != "armed" or self.epoch != epoch:
                raise ValueError("relay is not armed for this epoch")
            if not self._local_quiet():
                self._fail(RuntimeError("local endpoint is not quiet at seal"))
                raise self.error
            stopped = self._stop_worker(close_link=False)
            if not stopped:
                self._fail(TimeoutError("framed worker did not stop"))
                raise self.error
            if self.error is not None:
                raise self.error
            if not self._local_quiet():
                self._fail(RuntimeError("local endpoint is not quiet after drain"))
                raise self.error
            if self.link is not None:
                try:
                    readable = select.select([self.link], [], [], 0)[0]
                except (OSError, ValueError) as exc:
                    self._fail(RuntimeError(f"framed link state check failed at seal: {exc}"))
                    raise self.error
                if readable:
                    self._fail(RuntimeError("framed link has unread data or peer EOF at seal"))
                    raise self.error
            self.phase = "sealed"
            self.peer = None
            return self.seal_receipt(epoch)

    def _fail(self, exc):
        if self.phase not in ("failed", "sealed"):
            self.error = exc
            self.phase = "failed"
            self.epoch = 0
            self.peer = None

    # -- staging / delivery --------------------------------------------------
    def arm_hold(self):
        with self._net_lock:
            if self.ep.staged_frame() is not None:
                raise RuntimeError("a frame is already staged")
            self._held_event.clear()
            self._hold_armed = True

    def wait_held(self, timeout=5.0):
        if not self._held_event.wait(timeout):
            return None
        return self.ep.receipt_state()["staged"]

    def release_held(self):
        with self._net_lock:
            frame = self.ep.staged_release_pending()
            try:
                self.local.sendall(frame.payload)
            except Exception as exc:
                self._fail(RuntimeError(f"staged local write failed: {exc}"))
                raise self.error
            self.bytes_to_local += len(frame.payload)
            if _is_ready_t(frame.payload):
                self.released_ready_t += 1
            self.release_count += 1
            ack = self.ep.commit_release_staged()
            try:
                self.link.sendall(ack.encode())
            except Exception as exc:
                self._fail(RuntimeError(f"staged ACK send failed: {exc}"))
                raise self.error
            self._held_event.clear()
            return {"bytes": len(frame.payload), "seq": ack.seq}

    def watch_delivery(self):
        with self._net_lock:
            if self.phase != "open":
                raise ValueError("relay is not open")
            self._fe_buf = bytearray()
            self._delivery_marker = None
            self._watch_delivery = True

    def delivery(self):
        with self._net_lock:
            return None if self._delivery_marker is None else dict(self._delivery_marker)

    def _observe_frontend(self, data):
        if not self._watch_delivery:
            return
        self._fe_buf.extend(data)
        while len(self._fe_buf) >= 5:
            tag = self._fe_buf[0]
            length = int.from_bytes(self._fe_buf[1:5], "big")
            if length < 4:
                raise ProtocolError("malformed frontend message")
            total = 1 + length
            if len(self._fe_buf) < total:
                return
            del self._fe_buf[:total]
            if tag in (ord("S"), ord("Q")):
                self._delivery_marker = {
                    "sessionId": self.session_id,
                    "generation": self.generation,
                    "appTxOffset": self.bytes_from_local,
                    "sent": self.bytes_from_local,
                    "received": self.bytes_to_local,
                    "messageType": chr(tag),
                    "frameSeq": self.ep.receipt_state()["sentOffset"],
                }
                self._watch_delivery = False
                return

    # -- state ---------------------------------------------------------------
    def receipt_state(self):
        state = self.ep.receipt_state()
        state.update({
            "sessionId": self.session_id,
            "phase": self.phase,
            "epoch": self.epoch,
            "linkGeneration": self.generation,
            "bytesFromLocal": self.bytes_from_local,
            "bytesToLocal": self.bytes_to_local,
            "releaseCount": self.release_count,
            "releasedReadyT": self.released_ready_t,
            "workerAlive": self.worker is not None and self.worker.is_alive(),
        })
        return state

    def seal_receipt(self, epoch):
        state = self.ep.receipt_state()
        return {
            "role": self.role,
            "sessionId": self.session_id,
            "phase": "sealed",
            "epoch": int(epoch),
            "generation": self.generation,
            "linkGeneration": self.generation,
            "sent": self.bytes_from_local,
            "received": self.bytes_to_local,
            "sentOffset": state["sentOffset"],
            "receivedOffset": state["receivedOffset"],
            "ackedOffset": state["ackedOffset"],
            "undelivered": state["undelivered"],
            "staged": state["staged"],
            "duplicatesSuppressed": state["duplicatesSuppressed"],
            "bytesFromLocal": self.bytes_from_local,
            "bytesToLocal": self.bytes_to_local,
            "releaseCount": self.release_count,
            "releasedReadyT": self.released_ready_t,
        }

    def snapshot(self):
        state = self.ep.receipt_state()
        return {
            "role": self.role,
            "phase": self.phase,
            "epoch": self.epoch,
            "generation": self.generation,
            "sent": self.bytes_from_local,
            "received": self.bytes_to_local,
            "framed": state,
        }

    def status(self):
        state = self.ep.receipt_state()
        return {
            "role": self.role,
            "sessionId": self.session_id,
            "phase": self.phase,
            "epoch": self.epoch,
            "generation": self.generation,
            "sent": self.bytes_from_local,
            "received": self.bytes_to_local,
            "sentOffset": state["sentOffset"],
            "receivedOffset": state["receivedOffset"],
            "ackedOffset": state["ackedOffset"],
            "staged": state["staged"],
            "workerAlive": self.worker is not None and self.worker.is_alive(),
            "error": str(self.error) if self.error else None,
        }

    def quiesce(self):
        stopped = self._stop_worker()
        return {
            "stopped": stopped,
            "localQuiet": self._local_quiet(),
            "workerAlive": self.worker is not None and self.worker.is_alive(),
            "receipt": self.receipt_state(),
            "error": str(self.error) if self.error else None,
        }

    # -- pump ----------------------------------------------------------------
    def _split_backend(self, data):
        self._be_buf.extend(data)
        messages = []
        while len(self._be_buf) >= 5:
            length = int.from_bytes(self._be_buf[1:5], "big")
            if length < 4 or length > 64 * 1024 * 1024:
                raise ProtocolError(f"invalid backend message length {length}")
            total = 1 + length
            if len(self._be_buf) < total:
                break
            messages.append(bytes(self._be_buf[:total]))
            del self._be_buf[:total]
        return messages

    def _pump(self, link):
        try:
            while not self._stop.is_set():
                try:
                    ready, _, _ = select.select([self.local, link], [], [], POLL)
                except (OSError, ValueError):
                    return
                if self._stop.is_set():
                    return
                if self.local in ready:
                    data = self.local.recv(65536)
                    if not data:
                        return
                    if self.role == "db":
                        messages = self._split_backend(data)
                        if not messages and len(data) == 0:
                            return
                        for msg in messages:
                            frame = self.ep.enqueue_data(msg)
                            with self._net_lock:
                                link.sendall(frame.encode())
                        self.bytes_from_local += len(data)
                    else:
                        frame = self.ep.enqueue_data(data)
                        with self._net_lock:
                            link.sendall(frame.encode())
                        self.bytes_from_local += len(data)
                        self._observe_frontend(data)
                if link in ready:
                    frame = read_frame(link)
                    if (self.role == "app" and self.gate and self._hold_armed and
                            self.ep.staged_frame() is None and _is_ready_t(frame.payload)):
                        self.ep.stage_frame(frame)
                        self._hold_armed = False
                        self._held_event.set()
                        continue
                    if frame.kind == KIND_DATA:
                        payload, immediate_ack, commit = self.ep.prepare_data_delivery(frame)
                        if payload is not None:
                            with self._net_lock:
                                try:
                                    self.local.sendall(payload)
                                except Exception as exc:
                                    self._fail(RuntimeError(f"local write failed: {exc}"))
                                    raise self.error
                                self.bytes_to_local += len(payload)
                                ack = commit()
                                try:
                                    link.sendall(ack.encode())
                                except Exception as exc:
                                    self._fail(RuntimeError(f"ACK send failed: {exc}"))
                                    raise self.error
                        elif immediate_ack is not None:
                            with self._net_lock:
                                try:
                                    link.sendall(immediate_ack.encode())
                                except Exception as exc:
                                    self._fail(RuntimeError(f"ACK send failed: {exc}"))
                                    raise self.error
                    else:
                        payload, ack = self.ep.receive_frame(frame)
                        if payload is not None:
                            with self._net_lock:
                                try:
                                    self.local.sendall(payload)
                                except Exception as exc:
                                    self._fail(RuntimeError(f"local write failed: {exc}"))
                                    raise self.error
                                self.bytes_to_local += len(payload)
                                if ack is not None:
                                    link.sendall(ack.encode())
                        elif ack is not None:
                            with self._net_lock:
                                link.sendall(ack.encode())
        except Exception as exc:
            if not self._stop.is_set():
                self._fail(exc)


def encode_session_handshake(session_id, ticket_hex):
    sid = session_id.encode("utf-8")
    if not sid or len(sid) > 64:
        raise ValueError("session_id must be 1..64 UTF-8 bytes")
    ticket = bytes.fromhex(ticket_hex)
    if len(ticket) != TICKET_BYTES:
        raise ValueError(f"ticket must be {TICKET_BYTES} bytes")
    return bytes([len(sid)]) + sid + ticket


def decode_session_handshake(stream):
    def read_exact(n):
        buf = bytearray()
        while len(buf) < n:
            chunk = stream.read(n - len(buf))
            if not chunk:
                raise EOFError("short handshake frame")
            buf.extend(chunk)
        return bytes(buf)
    length_byte = read_exact(1)
    sid_len = length_byte[0]
    if sid_len == 0 or sid_len > 64:
        raise ValueError("invalid session id length")
    session_id = read_exact(sid_len).decode("utf-8")
    ticket = read_exact(TICKET_BYTES)
    return session_id, ticket


class FramedHub:
    """Database-side framed hub managing one independent FramedSide per session."""

    def __init__(self, pg_port, bind=HOME, *, listen_port=0, timeout=10,
                 max_inflight=512, max_frame_bytes=1024 * 1024,
                 max_inflight_bytes=8 * 1024 * 1024):
        self.pg_port = int(pg_port)
        self.bind = bind
        self.timeout = timeout
        self.max_inflight = max_inflight
        self.max_frame_bytes = max_frame_bytes
        self.max_inflight_bytes = max_inflight_bytes
        self._lock = threading.RLock()
        self._sides = {}
        self._pending_tickets = {}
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
            sides = list(self._sides.values())
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2)
        for side in sides:
            side.close()
        self._pool.shutdown(wait=False)

    def register_ticket(self, session_id, ticket_hex):
        ticket = bytes.fromhex(ticket_hex)
        if len(ticket) != TICKET_BYTES:
            raise ValueError(f"ticket must be {TICKET_BYTES} bytes")
        with self._lock:
            side = self._sides.get(session_id)
            if side is not None and side.phase not in ("idle", "sealed"):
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
                side = self._sides.get(session_id)
            if side is None:
                local = socket.create_connection((HOME, self.pg_port), timeout=5)
                side = FramedSide(
                    "db", local, session_id=session_id, gate=False, timeout=self.timeout,
                    max_inflight=self.max_inflight, max_frame_bytes=self.max_frame_bytes,
                    max_inflight_bytes=self.max_inflight_bytes,
                )
                with self._lock:
                    self._sides[session_id] = side
            link.sendall(b"+")
            side.attach(link)
        except Exception:
            try:
                link.close()
            except OSError:
                pass

    def wait_attached(self, session_id, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                side = self._sides.get(session_id)
                if side is not None and side.phase == "open":
                    return side.status()
            time.sleep(0.02)
        raise TimeoutError(f"session {session_id} did not attach within {timeout}s")

    def status(self, session_id=None):
        with self._lock:
            if session_id is not None:
                side = self._sides.get(session_id)
                return side.status() if side else {
                    "role": "db", "sessionId": session_id, "phase": "idle",
                    "epoch": 0, "generation": 0, "sent": 0, "received": 0,
                }
            return {sid: side.status() for sid, side in sorted(self._sides.items())}

    def snapshot(self, session_id):
        with self._lock:
            side = self._sides.get(session_id)
            if side is None:
                return {
                    "role": "db", "phase": "idle", "epoch": 0, "generation": 0,
                    "sent": 0, "received": 0,
                }
            return side.snapshot()

    def receipts(self, session_id=None):
        with self._lock:
            if session_id is not None:
                side = self._sides.get(session_id)
                if side is None:
                    raise ValueError(f"unknown session {session_id}")
                return side.receipt_state()
            return {sid: side.receipt_state() for sid, side in sorted(self._sides.items())}

    def arm(self, session_id, epoch, generation, peer="app"):
        with self._lock:
            side = self._sides.get(session_id)
        if side is None:
            raise ValueError(f"unknown session {session_id}")
        return side.arm(int(epoch), int(generation), peer)

    def disarm(self, session_id, epoch):
        with self._lock:
            side = self._sides.get(session_id)
        if side is None:
            raise ValueError(f"unknown session {session_id}")
        return side.disarm(int(epoch))

    def seal_as_dict(self, session_id, epoch):
        with self._lock:
            side = self._sides.get(session_id)
        if side is None:
            raise ValueError(f"unknown session {session_id}")
        return side.seal(int(epoch))

    def quiesce(self, session_id=None):
        with self._lock:
            if session_id is not None:
                side = self._sides.get(session_id)
                if side is None:
                    raise ValueError(f"unknown session {session_id}")
                return side.quiesce()
            return {sid: side.quiesce() for sid, side in sorted(self._sides.items())}
