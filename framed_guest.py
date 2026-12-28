"""F53: Live Virtax guest wrapper for the framed in-flight relay protocol.

Roles:
  - 'app' (sender): holds FramedChannelEndpoint('app'), connects over TCP port 7812
    to 'db' (receiver). Supports enqueueing, sending, dropping ACK simulation, checkpointing
    ChannelState, and replaying unacknowledged frames after Virtax restore.
  - 'db' (receiver): holds FramedChannelEndpoint('db'), listens on 0.0.0.0:7812.
    Tracks ordered delivered messages, duplicate suppression count, and stale-epoch rejections.
"""
import json
import os
import secrets
import socket
import socketserver
import sys
import threading

from framed_relay import (
    KIND_ACK,
    KIND_CHECKPOINT,
    KIND_DATA,
    KIND_RESUME,
    ChannelState,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    read_frame,
)

HOME = "127.0.0.1"
CONTROL_PORT = 7830
DATA_PORT = 7812


class FramedGuest:
    def __init__(self, role):
        if role not in ("app", "db"):
            raise ValueError("role must be 'app' or 'db'")
        self.role = role
        self.nonce = secrets.token_hex(16)
        self.endpoint = FramedChannelEndpoint(role, max_inflight=32, epoch=1)
        self._lock = threading.RLock()
        self._listener = None
        self._pending_conn = None
        self._conn_event = threading.Event()
        self._last_peer_ack = None
        self._stale_rejected = 0

    def _start_accept_one(self):
        with self._lock:
            if self._listener is None:
                srv = socket.create_server(("0.0.0.0", DATA_PORT))
                srv.settimeout(20)
                self._listener = srv
            self._pending_conn = None
            self._conn_event.clear()

        def acceptor():
            try:
                conn, _ = self._listener.accept()
                conn.settimeout(10)
                with self._lock:
                    self._pending_conn = conn
            finally:
                self._conn_event.set()

        t = threading.Thread(target=acceptor, daemon=True)
        t.start()
        return {"listening": DATA_PORT}

    def _take_conn(self, timeout=15):
        if not self._conn_event.wait(timeout=timeout):
            raise TimeoutError("receiver accept timeout")
        with self._lock:
            conn = self._pending_conn
            self._pending_conn = None
        if conn is None:
            raise RuntimeError("no incoming connection accepted")
        return conn

    def _serve_frames_once(self, expected_count, drop_ack_seqs=None):
        """Receive expected_count framed messages on one TCP connection and ACK them."""
        drop_ack_seqs = set(drop_ack_seqs or [])
        conn = self._take_conn()
        received = []
        try:
            for _ in range(expected_count):
                frame = read_frame(conn)
                if frame.kind == KIND_RESUME:
                    _, ack = self.endpoint.receive_frame(frame)
                    conn.sendall(ack.encode())
                    received.append({"kind": "resume", "ackSeq": ack.seq})
                    continue
                payload, ack = self.endpoint.receive_frame(frame)
                if ack is not None and frame.seq not in drop_ack_seqs:
                    conn.sendall(ack.encode())
                received.append({
                    "kind": "data",
                    "seq": frame.seq,
                    "delivered": payload.decode("utf-8") if payload is not None else None,
                    "ackDropped": frame.seq in drop_ack_seqs,
                })
            return received
        finally:
            conn.close()

    def call(self, op, *args):
        if op == "ping":
            return {"role": self.role, "nonce": self.nonce}
        if op == "status":
            st = self.endpoint.checkpoint()
            return {
                "role": self.role,
                "appPid": os.getpid(),
                "nonce": self.nonce,
                "channelState": st.to_dict(),
                "delivered": [m.decode("utf-8") for m in self.endpoint.delivered_messages()],
                "staleRejected": self._stale_rejected,
            }
        if op == "checkpoint":
            new_epoch = int(args[0]) if args else None
            return self.endpoint.checkpoint(new_epoch=new_epoch).to_dict()

        if self.role == "db":
            if op == "listen_once":
                return self._start_accept_one()
            if op == "serve_frames":
                count = int(args[0])
                drop_seqs = args[1] if len(args) > 1 else []
                return self._serve_frames_once(count, drop_seqs)
            if op == "inject_duplicate":
                epoch, seq, text = int(args[0]), int(args[1]), str(args[2])
                dup = Frame(kind=KIND_DATA, epoch=epoch, seq=seq, payload=text.encode("utf-8"))
                payload, ack = self.endpoint.receive_frame(dup)
                return {
                    "delivered": payload.decode("utf-8") if payload is not None else None,
                    "ackSeq": ack.seq if ack else None,
                    "duplicatesSuppressed": self.endpoint.duplicates_suppressed,
                }
            if op == "inject_stale_epoch":
                epoch, seq, text = int(args[0]), int(args[1]), str(args[2])
                stale = Frame(kind=KIND_DATA, epoch=epoch, seq=seq, payload=text.encode("utf-8"))
                try:
                    self.endpoint.receive_frame(stale)
                    return {"rejected": False}
                except ProtocolError as exc:
                    self._stale_rejected += 1
                    return {"rejected": True, "error": str(exc)}
            raise ValueError(f"unknown db op: {op}")

        # app (sender) role
        if op == "enqueue":
            text = str(args[0])
            f = self.endpoint.enqueue_data(text.encode("utf-8"))
            return f.to_dict()
        if op == "send_range":
            host, start_seq, end_seq, expect_acks = str(args[0]), int(args[1]), int(args[2]), int(args[3])
            st = self.endpoint.checkpoint()
            frames = [f for f in st.undelivered_frames if start_seq <= f.seq <= end_seq]
            acks = []
            with socket.create_connection((host, DATA_PORT), timeout=10) as sock:
                sock.settimeout(10)
                for f in frames:
                    sock.sendall(f.encode())
                for _ in range(expect_acks):
                    ack = read_frame(sock)
                    self.endpoint.receive_frame(ack)
                    acks.append(ack.seq)
            return {"sentSeqs": [f.seq for f in frames], "ackedSeqs": acks}
        if op == "resume_and_replay":
            host = str(args[0])
            extra_texts = list(args[1]) if len(args) > 1 else []
            cur_epoch = self.endpoint.epoch
            with socket.create_connection((host, DATA_PORT), timeout=10) as sock:
                sock.settimeout(10)
                sock.sendall(Frame(kind=KIND_RESUME, epoch=cur_epoch, seq=0).encode())
                resume_ack = read_frame(sock)
                replay = self.endpoint.frames_to_retransmit(resume_ack.seq)
                sent = []
                acked = []
                for f in replay:
                    ref = Frame(kind=KIND_DATA, epoch=cur_epoch, seq=f.seq, payload=f.payload)
                    sock.sendall(ref.encode())
                    ack = read_frame(sock)
                    self.endpoint.receive_frame(ack)
                    sent.append(f.seq)
                    acked.append(ack.seq)
                for text in extra_texts:
                    f = self.endpoint.enqueue_data(str(text).encode("utf-8"))
                    sock.sendall(f.encode())
                    ack = read_frame(sock)
                    self.endpoint.receive_frame(ack)
                    sent.append(f.seq)
                    acked.append(ack.seq)
            return {
                "peerReceivedAtResume": resume_ack.seq,
                "retransmittedSeqs": [f.seq for f in replay],
                "sentSeqs": sent,
                "ackedSeqs": acked,
            }
        raise ValueError(f"unknown app op: {op}")


def make_server(guest):
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                raw = self.rfile.readline()
                if not raw:
                    return
                req = json.loads(raw)
                result = {"value": guest.call(*req)}
            except Exception as exc:
                result = {"error": str(exc)}
            self.wfile.write(json.dumps(result).encode() + b"\n")

    class ReusableThreadingServer(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    return ReusableThreadingServer((HOME, CONTROL_PORT), Handler)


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
        guest = FramedGuest(sys.argv[1])
        with make_server(guest) as server:
            server.serve_forever()
