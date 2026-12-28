"""F58: Real PostgreSQL wire-protocol proxy over FramedChannelEndpoint (CRC32, seq/ACK, replay).

Connects real `psycopg` PostgreSQL traffic across a replaceable inter-VM TCP link
using length-prefixed binary frames (magic, epoch, seq, CRC32) with:
  - Per-direction monotonic sequence numbers & cumulative ACKs
  - Bounded retransmission buffer & RESUME replay
  - Duplicate frame suppression BEFORE bytes ever reach PostgreSQL
  - Stale-epoch rejection
  - Explicit ChannelState snapshot preserved across Virtax microVM capture/restore
"""
import json
import os
import secrets
import select
import socket
import socketserver
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg

from framed_relay import (
    KIND_ACK,
    KIND_CHECKPOINT,
    KIND_DATA,
    KIND_RESUME,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    read_frame,
)

HOME = "127.0.0.1"
CONTROL_PORT = 7840
DATA_PORT = 7814
POLL = 0.02
EVIDENCE = "SELECT pg_backend_pid(), pg_current_xact_id_if_assigned()::text, token::text, balance FROM proof, account WHERE id = 1"


class FramedPgProxy:
    """Bidirectional real-TCP byte proxy backed by two-way FramedChannelEndpoint."""

    def __init__(self, role, local_sock, *, epoch=1, max_inflight=256):
        self.role = role
        self.local = local_sock
        self.local.settimeout(10)
        self.ep = FramedChannelEndpoint(role, max_inflight=max_inflight, epoch=epoch)
        self._lock = threading.RLock()
        self._net_lock = threading.RLock()
        self.link = None
        self.paused = threading.Event()
        self.stop_worker = threading.Event()
        self.worker = None
        self.error = None
        self.bytes_to_local = 0
        self.bytes_from_local = 0
        self.frames_sent = 0
        self.frames_received = 0
        self.stale_rejected = 0

    def attach(self, link, *, resume=False):
        link.settimeout(10)
        with self._lock:
            self.stop_worker.clear()
            self.paused.clear()
            self.error = None
            self.link = link
            if resume:
                self._do_resume_handshake(link)
            self.worker = threading.Thread(target=self._pump, args=(link,), daemon=True)
            self.worker.start()

    def _do_resume_handshake(self, link):
        # Exchange RESUME -> ACK so both endpoints replay strictly unreceived frames
        # and suppress any duplicate frame before delivering bytes to PostgreSQL.
        cur_epoch = self.ep.epoch
        if self.role == "app":
            link.sendall(Frame(kind=KIND_RESUME, epoch=cur_epoch, seq=0).encode())
            peer_ack = read_frame(link)
            if peer_ack.kind != KIND_ACK:
                raise ProtocolError(f"expected ACK during resume, got kind={peer_ack.kind}")
            replay = self.ep.frames_to_retransmit(peer_ack.seq)
            for f in replay:
                link.sendall(Frame(kind=KIND_DATA, epoch=cur_epoch, seq=f.seq, payload=f.payload).encode())
            # Wait for peer's RESUME and answer with our received offset
            peer_resume = read_frame(link)
            if peer_resume.kind != KIND_RESUME:
                raise ProtocolError(f"expected peer RESUME, got kind={peer_resume.kind}")
            st = self.ep.checkpoint()
            link.sendall(Frame(kind=KIND_ACK, epoch=cur_epoch, seq=st.received_offset).encode())
        else:
            peer_resume = read_frame(link)
            if peer_resume.kind != KIND_RESUME:
                raise ProtocolError(f"expected app RESUME, got kind={peer_resume.kind}")
            st = self.ep.checkpoint()
            link.sendall(Frame(kind=KIND_ACK, epoch=cur_epoch, seq=st.received_offset).encode())
            link.sendall(Frame(kind=KIND_RESUME, epoch=cur_epoch, seq=0).encode())
            peer_ack = read_frame(link)
            if peer_ack.kind != KIND_ACK:
                raise ProtocolError(f"expected app ACK during resume, got kind={peer_ack.kind}")
            replay = self.ep.frames_to_retransmit(peer_ack.seq)
            for f in replay:
                link.sendall(Frame(kind=KIND_DATA, epoch=cur_epoch, seq=f.seq, payload=f.payload).encode())

    def pause_and_checkpoint(self, new_epoch):
        """Stop pumping, join worker, close disposable link, and advance epoch cleanly."""
        self.paused.set()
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
        if select.select([self.local], [], [], 0)[0]:
            raise RuntimeError("local PostgreSQL endpoint not quiet at checkpoint")
        st = self.ep.checkpoint(new_epoch=int(new_epoch))
        return st

    def inject_duplicate(self, epoch, seq, payload_hex=""):
        f = Frame(kind=KIND_DATA, epoch=int(epoch), seq=int(seq), payload=bytes.fromhex(payload_hex))
        delivered, ack = self.ep.receive_frame(f)
        return {
            "delivered": delivered is not None,
            "ackSeq": ack.seq if ack else None,
            "duplicatesSuppressed": self.ep.duplicates_suppressed,
        }

    def inject_stale_epoch(self, epoch, seq):
        f = Frame(kind=KIND_DATA, epoch=int(epoch), seq=int(seq), payload=b"stale")
        try:
            self.ep.receive_frame(f)
            return {"rejected": False}
        except ProtocolError as exc:
            self.stale_rejected += 1
            return {"rejected": True, "error": str(exc)}

    def status(self):
        st = self.ep.checkpoint()
        return {
            "role": self.role,
            "epoch": st.epoch,
            "bytesFromLocal": self.bytes_from_local,
            "bytesToLocal": self.bytes_to_local,
            "framesSent": self.frames_sent,
            "framesReceived": self.frames_received,
            "sentOffset": st.sent_offset,
            "receivedOffset": st.received_offset,
            "ackedOffset": st.acked_offset,
            "undeliveredCount": len(st.undelivered_frames),
            "duplicatesSuppressed": st.duplicates_suppressed,
            "retransmittedFrames": st.retransmitted_frames,
            "staleRejected": self.stale_rejected,
            "active": self.worker is not None and not self.stop_worker.is_set(),
            "error": str(self.error) if self.error else None,
        }

    def _pump(self, link):
        try:
            while not self.stop_worker.is_set():
                try:
                    ready, _, _ = select.select([self.local, link], [], [], POLL)
                except (OSError, ValueError):
                    return
                if self.stop_worker.is_set():
                    return
                if self.local in ready:
                    data = self.local.recv(16384)
                    if not data:
                        return
                    frame = self.ep.enqueue_data(data)
                    with self._net_lock:
                        link.sendall(frame.encode())
                    self.bytes_from_local += len(data)
                    self.frames_sent += 1
                if link in ready:
                    frame = read_frame(link)
                    payload, ack = self.ep.receive_frame(frame)
                    if ack is not None:
                        with self._net_lock:
                            link.sendall(ack.encode())
                    if payload is not None:
                        self.local.sendall(payload)
                        self.bytes_to_local += len(payload)
                        self.frames_received += 1
        except EOFError:
            if not self.stop_worker.is_set():
                self.error = EOFError("framed link closed unexpectedly")
        except Exception as exc:
            if not self.stop_worker.is_set():
                self.error = exc


class FramedPgGuest:
    def __init__(self, role, pg_port=5432, init_schema=True):
        self.role = role
        self.pg_port = int(pg_port)
        self.nonce = secrets.token_hex(16)
        self.proxy = None
        self.client = None
        self._listener = None
        self._pending_ticket = None
        self._attach_event = threading.Event()
        self._attach_err = None
        if role == "db":
            self.observer = psycopg.connect(
                host=HOME, port=self.pg_port, user="postgres", dbname="postgres", autocommit=True
            )
            if init_schema:
                self.observer.execute("DROP TABLE IF EXISTS account")
                self.observer.execute("CREATE TABLE account(id int primary key, balance int not null)")
                self.observer.execute("INSERT INTO account VALUES (1, 1000)")

    def _start_listen(self, ticket_hex, resume=False):
        if self._listener is None:
            srv = socket.create_server(("0.0.0.0", DATA_PORT))
            srv.settimeout(20)
            self._listener = srv
        self._pending_ticket = bytes.fromhex(ticket_hex)
        self._attach_event.clear()
        self._attach_err = None

        def accept_job():
            try:
                link, _ = self._listener.accept()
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
                if self.proxy is None:
                    local = socket.create_connection((HOME, self.pg_port), timeout=5)
                    self.proxy = FramedPgProxy("db", local)
                self.proxy.attach(link, resume=resume)
            except Exception as exc:
                self._attach_err = exc
            finally:
                self._attach_event.set()

        threading.Thread(target=accept_job, daemon=True).start()
        return {"listening": DATA_PORT}

    def call(self, op, *args):
        if op == "ping":
            return {"role": self.role, "nonce": self.nonce}
        if op == "status":
            return {
                "role": self.role,
                "appPid": os.getpid(),
                "nonce": self.nonce,
                "proxy": self.proxy.status() if self.proxy else None,
            }
        if op == "checkpoint":
            return self.proxy.pause_and_checkpoint(int(args[0])).to_dict()
        if op == "inject_duplicate":
            return self.proxy.inject_duplicate(int(args[0]), int(args[1]), args[2] if len(args) > 2 else "")
        if op == "inject_stale_epoch":
            return self.proxy.inject_stale_epoch(int(args[0]), int(args[1]))

        if self.role == "db":
            if op == "listen":
                return self._start_listen(args[0], resume=bool(args[1]) if len(args) > 1 else False)
            if op == "wait_attached":
                if not self._attach_event.wait(timeout=15):
                    raise TimeoutError("framed db attach timeout")
                if self._attach_err is not None:
                    raise self._attach_err
                return self.proxy.status()
            if op == "balance":
                return self.observer.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]
            raise ValueError(f"unknown db op: {op}")

        # app role
        if op == "join":
            host, ticket_hex = str(args[0]), str(args[1])
            resume = bool(args[2]) if len(args) > 2 else False
            link = socket.create_connection((host, DATA_PORT), timeout=10)
            link.sendall(bytes.fromhex(ticket_hex))
            if link.recv(1) != b"+":
                link.close()
                raise ValueError("ticket rejected")
            if self.proxy is None:
                with socket.create_server((HOME, 0)) as listener, ThreadPoolExecutor(1) as pool:
                    listener.settimeout(10)
                    fut = pool.submit(
                        psycopg.connect,
                        host=HOME,
                        port=listener.getsockname()[1],
                        user="postgres",
                        dbname="postgres",
                        autocommit=True,
                        connect_timeout=8,
                        sslmode="disable",
                    )
                    local_sock = listener.accept()[0]
                    self.proxy = FramedPgProxy("app", local_sock)
                    self.proxy.attach(link, resume=False)
                    self.client = fut.result()
                self.client.execute("CREATE TEMP TABLE proof AS SELECT gen_random_uuid() AS token")
                self.client.execute("BEGIN")
                self.client.execute("UPDATE account SET balance = balance - 100 WHERE id = 1")
            else:
                self.proxy.attach(link, resume=resume)
            return self.proxy.status()
        if op == "inspect":
            pid, xid, token, bal = self.client.execute(EVIDENCE).fetchone()
            return {
                "version": 1,
                "appPid": os.getpid(),
                "nonce": self.nonce,
                "backendPid": int(pid),
                "xid": xid,
                "tempUuid": token,
                "balance": int(bal),
            }
        if op == "commit":
            self.client.execute("COMMIT")
            return True
        if op == "rollback":
            self.client.execute("ROLLBACK")
            return True
        raise ValueError(f"unknown app op: {op}")


def make_server(guest):
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                raw = self.rfile.readline()
                if not raw:
                    return
                req = json.loads(raw)
                res = {"value": guest.call(*req)}
            except Exception as exc:
                res = {"error": str(exc)}
            self.wfile.write(json.dumps(res).encode() + b"\n")

    class Srv(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    return Srv((HOME, CONTROL_PORT), Handler)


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
        guest = FramedPgGuest(sys.argv[1])
        with make_server(guest) as server:
            server.serve_forever()
