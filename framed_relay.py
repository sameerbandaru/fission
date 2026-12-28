"""F50-F52 (Research): Framed relay protocol with in-flight channel checkpointing.

Provides ordered, duplicate-free relay delivery across a replaceable TCP link
under a precisely defined channel contract:
  - Length-prefixed binary frames with magic header, frame type, epoch,
    monotonic sequence number, payload length and CRC32 integrity checksum.
  - Per-direction cumulative delivery acknowledgements (ACK frames).
  - Bounded retransmission ring buffer + explicit backpressure when full.
  - Duplicate suppression at the relay receiver boundary (seq <= last_delivered).
  - Checkpoint marker frames and explicit ChannelState capture:
      sent_offset, received_offset, acked_offset, undelivered_frames.
  - Resume/retransmit replay of unacknowledged frames after link replacement.
"""
import collections
import dataclasses
import struct
import threading
import zlib

MAGIC = b"FS"
HEADER = struct.Struct("!2sBBII I")  # magic(2), kind(1), flags(1), epoch(4), seq(4), length(4)
FOOTER = struct.Struct("!I")         # crc32(4)

KIND_DATA = 1
KIND_ACK = 2
KIND_CHECKPOINT = 3
KIND_RESUME = 4


class ProtocolError(ValueError):
    """Raised on corrupt checksum, invalid magic, stale epoch or protocol violation."""


class BackpressureError(RuntimeError):
    """Raised when the bounded retransmission buffer cannot accept another frame."""


@dataclasses.dataclass(frozen=True)
class Frame:
    kind: int
    epoch: int
    seq: int
    payload: bytes = b""
    flags: int = 0

    def encode(self) -> bytes:
        header = HEADER.pack(MAGIC, self.kind, self.flags, self.epoch, self.seq, len(self.payload))
        body = header + self.payload
        crc = zlib.crc32(body) & 0xFFFFFFFF
        return body + FOOTER.pack(crc)

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "epoch": self.epoch,
            "seq": self.seq,
            "flags": self.flags,
            "payloadHex": self.payload.hex(),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Frame":
        return cls(
            kind=int(data["kind"]),
            epoch=int(data["epoch"]),
            seq=int(data["seq"]),
            flags=int(data.get("flags", 0)),
            payload=bytes.fromhex(data["payloadHex"]),
        )


def _recv_exact(sock, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("stream closed mid-frame")
        buf.extend(chunk)
    return bytes(buf)


def read_frame(sock) -> Frame:
    header = _recv_exact(sock, HEADER.size)
    magic, kind, flags, epoch, seq, length = HEADER.unpack(header)
    if magic != MAGIC:
        raise ProtocolError(f"bad frame magic: {magic!r}")
    if kind not in (KIND_DATA, KIND_ACK, KIND_CHECKPOINT, KIND_RESUME):
        raise ProtocolError(f"unknown frame kind: {kind}")
    payload = _recv_exact(sock, length) if length else b""
    (expected_crc,) = FOOTER.unpack(_recv_exact(sock, FOOTER.size))
    actual_crc = zlib.crc32(header + payload) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise ProtocolError(f"frame checksum mismatch: {actual_crc:#x} != {expected_crc:#x}")
    return Frame(kind=kind, epoch=epoch, seq=seq, payload=payload, flags=flags)


@dataclasses.dataclass
class ChannelState:
    role: str
    epoch: int
    generation: int
    sent_offset: int
    received_offset: int
    acked_offset: int
    undelivered_frames: list
    duplicates_suppressed: int
    retransmitted_frames: int

    def to_dict(self) -> dict:
        return {
            "role": self.role,
            "epoch": self.epoch,
            "generation": self.generation,
            "sentOffset": self.sent_offset,
            "receivedOffset": self.received_offset,
            "ackedOffset": self.acked_offset,
            "undeliveredFrames": [f.to_dict() for f in self.undelivered_frames],
            "duplicatesSuppressed": self.duplicates_suppressed,
            "retransmittedFrames": self.retransmitted_frames,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ChannelState":
        return cls(
            role=data["role"],
            epoch=int(data["epoch"]),
            generation=int(data["generation"]),
            sent_offset=int(data["sentOffset"]),
            received_offset=int(data["receivedOffset"]),
            acked_offset=int(data["ackedOffset"]),
            undelivered_frames=[Frame.from_dict(f) for f in data["undeliveredFrames"]],
            duplicates_suppressed=int(data.get("duplicatesSuppressed", 0)),
            retransmitted_frames=int(data.get("retransmittedFrames", 0)),
        )


class FramedChannelEndpoint:
    """One endpoint of a reliable, duplicate-free, checkpointable framed channel.

    Guarantees ordered, duplicate-free delivery at the relay boundary under:
      - In-flight frames at checkpoint cut
      - Lost/dropped frames replayed from bounded retransmission buffer
      - Duplicate frame injection suppressed by monotonic sequence tracking
      - Corrupt frames rejected via CRC32
      - Backpressure enforced when unacked frames reach max_inflight
    """

    def __init__(self, role: str, *, max_inflight: int = 16, epoch: int = 1):
        if role not in ("app", "db"):
            raise ValueError("role must be 'app' or 'db'")
        if max_inflight < 1:
            raise ValueError("max_inflight must be >= 1")
        self.role = role
        self.max_inflight = max_inflight
        self.epoch = epoch
        self.generation = 0
        self._lock = threading.RLock()
        self._next_send_seq = 1
        self._last_received_seq = 0
        self._last_acked_seq = 0
        self._inflight = collections.OrderedDict()  # seq -> Frame
        self._delivered = []  # ordered list of (seq, payload)
        self.duplicates_suppressed = 0
        self.retransmitted_frames = 0

    def next_generation(self) -> int:
        with self._lock:
            self.generation += 1
            return self.generation

    def enqueue_data(self, payload: bytes) -> Frame:
        """Assign monotonic sequence number and buffer frame for retransmission."""
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("payload must be bytes")
        with self._lock:
            if len(self._inflight) >= self.max_inflight:
                raise BackpressureError(
                    f"retransmission buffer full ({len(self._inflight)}/{self.max_inflight})"
                )
            seq = self._next_send_seq
            self._next_send_seq += 1
            frame = Frame(kind=KIND_DATA, epoch=self.epoch, seq=seq, payload=bytes(payload))
            self._inflight[seq] = frame
            return frame

    def receive_frame(self, frame: Frame):
        """Process an incoming frame. Returns (delivered_payload_or_None, ack_frame_or_None)."""
        with self._lock:
            if frame.epoch < self.epoch:
                raise ProtocolError(f"stale frame epoch {frame.epoch} < {self.epoch}")
            if frame.kind == KIND_ACK:
                # Cumulative acknowledgement: drop all buffered frames with seq <= frame.seq.
                if frame.seq > self._last_acked_seq:
                    self._last_acked_seq = frame.seq
                for seq in [s for s in self._inflight if s <= self._last_acked_seq]:
                    del self._inflight[seq]
                return None, None
            if frame.kind == KIND_DATA:
                if frame.seq <= self._last_received_seq:
                    self.duplicates_suppressed += 1
                    # Re-ACK so sender can trim its retransmission buffer.
                    return None, Frame(kind=KIND_ACK, epoch=self.epoch, seq=self._last_received_seq)
                if frame.seq != self._last_received_seq + 1:
                    raise ProtocolError(
                        f"out-of-order frame: expected seq {self._last_received_seq + 1}, got {frame.seq}"
                    )
                self._last_received_seq = frame.seq
                self._delivered.append((frame.seq, frame.payload))
                return frame.payload, Frame(kind=KIND_ACK, epoch=self.epoch, seq=self._last_received_seq)
            if frame.kind == KIND_CHECKPOINT:
                if frame.epoch > self.epoch:
                    self.epoch = frame.epoch
                return None, Frame(kind=KIND_ACK, epoch=self.epoch, seq=self._last_received_seq)
            if frame.kind == KIND_RESUME:
                return None, Frame(kind=KIND_ACK, epoch=self.epoch, seq=self._last_received_seq)
            raise ProtocolError(f"unsupported frame kind: {frame.kind}")

    def checkpoint(self, new_epoch: int = None) -> ChannelState:
        """Capture explicit channel state at a checkpoint marker."""
        with self._lock:
            if new_epoch is not None:
                if new_epoch < self.epoch:
                    raise ProtocolError(f"checkpoint epoch {new_epoch} cannot go backwards from {self.epoch}")
                self.epoch = new_epoch
            return ChannelState(
                role=self.role,
                epoch=self.epoch,
                generation=self.generation,
                sent_offset=self._next_send_seq - 1,
                received_offset=self._last_received_seq,
                acked_offset=self._last_acked_seq,
                undelivered_frames=list(self._inflight.values()),
                duplicates_suppressed=self.duplicates_suppressed,
                retransmitted_frames=self.retransmitted_frames,
            )

    def frames_to_retransmit(self, peer_received_offset: int) -> list:
        """Return unacknowledged frames strictly after peer_received_offset in order."""
        with self._lock:
            # First prune anything the peer explicitly proved it already received.
            if peer_received_offset > self._last_acked_seq:
                self._last_acked_seq = peer_received_offset
                for seq in [s for s in self._inflight if s <= self._last_acked_seq]:
                    del self._inflight[seq]
            replay = [f for s, f in self._inflight.items() if s > peer_received_offset]
            self.retransmitted_frames += len(replay)
            return replay

    def delivered_messages(self) -> list:
        with self._lock:
            return [payload for _, payload in self._delivered]

    def restore_from_state(self, state: ChannelState):
        """Restore sender/receiver offsets and undelivered buffer from a ChannelState snapshot."""
        with self._lock:
            self.epoch = state.epoch
            self.generation = state.generation
            self._next_send_seq = state.sent_offset + 1
            self._last_received_seq = state.received_offset
            self._last_acked_seq = state.acked_offset
            self._inflight = collections.OrderedDict((f.seq, f) for f in state.undelivered_frames)
            self.duplicates_suppressed = state.duplicates_suppressed
            self.retransmitted_frames = state.retransmitted_frames
