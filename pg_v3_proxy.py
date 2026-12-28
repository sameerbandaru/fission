"""F61: Transparent PostgreSQL v3 wire-protocol sidecar proxy.

Sits transparently between ANY unmodified PostgreSQL client (plain `psql`, Node
`pg`, Python `psycopg`, Go `pgx`, Rust `sqlx`) and stock PostgreSQL 15:
  - Client connects to app-side local loopback port (e.g. 127.0.0.1:5433)
  - app-side proxy wraps raw PG v3 bytes in CRC32-checksummed, monotonically
    sequenced FramedChannelEndpoint frames over TCP port 7815 to db-side proxy
  - db-side proxy unwraps frames (rejecting stale epochs, suppressing duplicates)
    and forwards raw bytes to stock PostgreSQL 127.0.0.1:5432
  - Both sides incrementally parse PG v3 messages to track real `backendPid`,
    `txState` ('I' idle, 'T' in-tx, 'E' failed-tx), `lastCommandTag`, and
    `queryInFlight` — refusing unsafe checkpoints while a query is mid-flight
    unless explicitly overridden.

Zero changes to the client application or PostgreSQL server are required.
"""
import json
import os
import secrets
import select
import socket
import socketserver
import sys
import threading

from framed_relay import (
    KIND_ACK,
    KIND_DATA,
    KIND_RESUME,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    read_frame,
)
from pg_v3_protocol import PgV3StreamParser, PgWireState

HOME = "127.0.0.1"
CONTROL_PORT = 7850
DATA_PORT = 7815
CLIENT_PORT = 5433
POLL = 0.02


class TransparentPgV3Proxy:
    def __init__(self, role, *, local_listen_port=CLIENT_PORT, pg_port=5432, data_bind="0.0.0.0", data_port=DATA_PORT, epoch=1):
        if role not in ("app", "db"):
            raise ValueError("role must be 'app' or 'db'")
        self.role = role
        self.local_listen_port = int(local_listen_port)
        self.pg_port = int(pg_port)
        self.data_bind = data_bind
        self.data_port = int(data_port)
        self.nonce = secrets.token_hex(16)

        self.wire = PgWireState()
        self._fe_parser = PgV3StreamParser("frontend", self.wire)
        self._be_parser = PgV3StreamParser("backend", self.wire)
        self.ep = FramedChannelEndpoint(role, max_inflight=512, epoch=epoch)

        self._lock = threading.RLock()
        self._net_lock = threading.RLock()
        self.local = None
        self.link = None
        self.worker = None
        self.stop_worker = threading.Event()
        self.error = None
        self._stale_rejected = 0

        self._data_listener = None
        self._client_listener = None
        self._attach_event = threading.Event()
        self._attach_err = None
        self._pending_ticket = None

        if role == "app":
            srv = socket.create_server((HOME, self.local_listen_port))
            srv.settimeout(0.5)
            self._client_listener = srv

    def close(self):
        self.stop_worker.set()
        for sock in (self.worker and self.link, self.local, self._client_listener, self._data_listener):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    def _start_accept_client_then_pump(self, link, resume=False):
        def accept_and_attach():
            try:
                if self.local is None:
                    while not self.stop_worker.is_set():
                        try:
                            client_sock, _ = self._client_listener.accept()
                            client_sock.settimeout(10)
                            self.local = client_sock
                            break
                        except socket.timeout:
                            continue
                self._attach_link(link, resume=resume)
            except Exception as exc:
                self._attach_err = exc
            finally:
                self._attach_event.set()

        self._attach_event.clear()
        self._attach_err = None
        threading.Thread(target=accept_and_attach, daemon=True).start()

    def _attach_link(self, link, resume=False):
        link.settimeout(10)
        with self._lock:
            self.stop_worker.clear()
            self.error = None
            self.link = link
            if resume:
                self._resume_handshake(link)
            self.worker = threading.Thread(target=self._pump, args=(link,), daemon=True)
            self.worker.start()

    def _resume_handshake(self, link):
        cur_epoch = self.ep.epoch
        if self.role == "app":
            link.sendall(Frame(kind=KIND_RESUME, epoch=cur_epoch, seq=0).encode())
            peer_ack = read_frame(link)
            if peer_ack.kind != KIND_ACK:
                raise ProtocolError(f"expected ACK during resume, got {peer_ack.kind}")
            for f in self.ep.frames_to_retransmit(peer_ack.seq):
                link.sendall(Frame(kind=KIND_DATA, epoch=cur_epoch, seq=f.seq, payload=f.payload).encode())
            peer_resume = read_frame(link)
            if peer_resume.kind != KIND_RESUME:
                raise ProtocolError(f"expected peer RESUME, got {peer_resume.kind}")
            st = self.ep.checkpoint()
            link.sendall(Frame(kind=KIND_ACK, epoch=cur_epoch, seq=st.received_offset).encode())
        else:
            peer_resume = read_frame(link)
            if peer_resume.kind != KIND_RESUME:
                raise ProtocolError(f"expected app RESUME, got {peer_resume.kind}")
            st = self.ep.checkpoint()
            link.sendall(Frame(kind=KIND_ACK, epoch=cur_epoch, seq=st.received_offset).encode())
            link.sendall(Frame(kind=KIND_RESUME, epoch=cur_epoch, seq=0).encode())
            peer_ack = read_frame(link)
            if peer_ack.kind != KIND_ACK:
                raise ProtocolError(f"expected app ACK during resume, got {peer_ack.kind}")
            for f in self.ep.frames_to_retransmit(peer_ack.seq):
                link.sendall(Frame(kind=KIND_DATA, epoch=cur_epoch, seq=f.seq, payload=f.payload).encode())

    def _pump(self, link):
        local = self.local
        try:
            while not self.stop_worker.is_set():
                try:
                    ready, _, _ = select.select([local, link], [], [], POLL)
                except (OSError, ValueError):
                    return
                if self.stop_worker.is_set():
                    return
                if local in ready:
                    data = local.recv(16384)
                    if not data:
                        return
                    if self.role == "app":
                        self._fe_parser.feed(data)
                    else:
                        self._be_parser.feed(data)
                    frame = self.ep.enqueue_data(data)
                    with self._net_lock:
                        link.sendall(frame.encode())
                if link in ready:
                    frame = read_frame(link)
                    payload, ack = self.ep.receive_frame(frame)
                    if ack is not None:
                        with self._net_lock:
                            link.sendall(ack.encode())
                    if payload is not None:
                        if self.role == "app":
                            self._be_parser.feed(payload)
                        else:
                            self._fe_parser.feed(payload)
                        local.sendall(payload)
        except EOFError:
            if not self.stop_worker.is_set():
                self.error = EOFError("framed link closed unexpectedly")
        except Exception as exc:
            if not self.stop_worker.is_set():
                self.error = exc

    def _listen_db(self, ticket_hex, resume=False):
        if self._data_listener is None:
            srv = socket.create_server((self.data_bind, self.data_port))
            srv.settimeout(20)
            self._data_listener = srv
            self.data_port = srv.getsockname()[1]
        self._pending_ticket = bytes.fromhex(ticket_hex)
        self._attach_event.clear()
        self._attach_err = None

        def job():
            try:
                link, _ = self._data_listener.accept()
                link.settimeout(10)
                buf = bytearray()
                while len(buf) < 32:
                    chunk = link.recv(32 - len(buf))
                    if not chunk:
                        raise EOFError("short ticket")
                    buf.extend(chunk)
                if not secrets.compare_digest(bytes(buf), self._pending_ticket):
                    link.sendall(b"-")
                    link.close()
                    raise ValueError("wrong ticket")
                link.sendall(b"+")
                if self.local is None:
                    self.local = socket.create_connection((HOME, self.pg_port), timeout=5)
                    self.local.settimeout(10)
                self._attach_link(link, resume=resume)
            except Exception as exc:
                self._attach_err = exc
            finally:
                self._attach_event.set()

        threading.Thread(target=job, daemon=True).start()
        return {"port": self.data_port}

    def status(self):
        st = self.ep.checkpoint()
        return {
            "role": self.role,
            "pid": os.getpid(),
            "nonce": self.nonce,
            "localPort": self.local_listen_port if self.role == "app" else self.pg_port,
            "clientConnected": self.local is not None,
            "linkActive": self.worker is not None and not self.stop_worker.is_set(),
            "wire": self.wire.to_dict(),
            "channel": {
                "epoch": st.epoch,
                "sentOffset": st.sent_offset,
                "receivedOffset": st.received_offset,
                "ackedOffset": st.acked_offset,
                "undeliveredCount": len(st.undelivered_frames),
                "duplicatesSuppressed": st.duplicates_suppressed,
                "retransmittedFrames": st.retransmitted_frames,
                "staleRejected": self._stale_rejected,
            },
            "error": str(self.error) if self.error else None,
        }

    def checkpoint(self, new_epoch, *, force=False):
        if not force and self.wire.query_in_flight:
            raise RuntimeError("cannot checkpoint while a PostgreSQL query is in flight")
        self.stop_worker.set()
        with self._lock:
            w = self.worker
            link = self.link
            self.worker = None
            self.link = None
        if w is not None:
            w.join(timeout=5)
        if link is not None:
            try:
                link.close()
            except OSError:
                pass
        if self.error is not None and not isinstance(self.error, EOFError):
            raise self.error
        st = self.ep.checkpoint(new_epoch=int(new_epoch))
        return {
            "wire": self.wire.to_dict(),
            "channel": {
                "epoch": st.epoch,
                "sentOffset": st.sent_offset,
                "receivedOffset": st.received_offset,
                "ackedOffset": st.acked_offset,
                "undeliveredCount": len(st.undelivered_frames),
            },
        }

    def call(self, op, *args):
        if op == "ping":
            return {"role": self.role, "nonce": self.nonce}
        if op == "status":
            return self.status()
        if op == "checkpoint":
            new_epoch = int(args[0])
            force = bool(args[1]) if len(args) > 1 else False
            return self.checkpoint(new_epoch, force=force)
        if op == "inject_duplicate":
            epoch, seq = int(args[0]), int(args[1])
            delivered, ack = self.ep.receive_frame(Frame(kind=KIND_DATA, epoch=epoch, seq=seq, payload=b"dup"))
            return {
                "delivered": delivered is not None,
                "ackSeq": ack.seq if ack else None,
                "duplicatesSuppressed": self.ep.duplicates_suppressed,
            }
        if op == "inject_stale_epoch":
            try:
                self.ep.receive_frame(Frame(kind=KIND_DATA, epoch=int(args[0]), seq=int(args[1]), payload=b"old"))
                return {"rejected": False}
            except ProtocolError as exc:
                self._stale_rejected += 1
                return {"rejected": True, "error": str(exc)}
        if self.role == "db":
            if op == "listen":
                return self._listen_db(args[0], resume=bool(args[1]) if len(args) > 1 else False)
            if op == "wait_attached":
                if not self._attach_event.wait(timeout=15):
                    raise TimeoutError("db proxy attach timeout")
                if self._attach_err is not None:
                    raise self._attach_err
                return self.status()
            raise ValueError(f"unknown db op: {op}")
        # app role
        if op == "join":
            host, port, ticket_hex = str(args[0]), int(args[1]), str(args[2])
            resume = bool(args[3]) if len(args) > 3 else False
            link = socket.create_connection((host, port), timeout=10)
            link.sendall(bytes.fromhex(ticket_hex))
            if link.recv(1) != b"+":
                link.close()
                raise ValueError("ticket rejected")
            if self.local is None:
                self._start_accept_client_then_pump(link, resume=False)
                return {"waitingForClientPort": self.local_listen_port}
            self._attach_link(link, resume=resume)
            return self.status()
        if op == "wait_client":
            if not self._attach_event.wait(timeout=20):
                raise TimeoutError("waiting for unmodified PG client timed out")
            if self._attach_err is not None:
                raise self._attach_err
            return self.status()
        raise ValueError(f"unknown app op: {op}")


def make_control_server(proxy, bind=HOME, port=CONTROL_PORT):
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                raw = self.rfile.readline()
                if not raw:
                    return
                req = json.loads(raw)
                res = {"value": proxy.call(*req)}
            except Exception as exc:
                res = {"error": str(exc)}
            self.wfile.write(json.dumps(res).encode() + b"\n")

    class Srv(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    return Srv((bind, port), Handler)


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "rpc":
        op = sys.argv[2]
        args = []
        for item in sys.argv[3:]:
            try:
                args.append(json.loads(item))
            except Exception:
                args.append(item)
        with socket.create_connection((HOME, CONTROL_PORT), timeout=30) as sock:
            sock.sendall(json.dumps([op, *args]).encode() + b"\n")
            print(sock.makefile().readline(), end="")
    else:
        role = sys.argv[1]
        proxy = TransparentPgV3Proxy(role)
        with make_control_server(proxy) as server:
            server.serve_forever()
