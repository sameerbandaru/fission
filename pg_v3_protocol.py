"""F61: Incremental PostgreSQL v3 wire-protocol parser.

Parses real frontend/backend PostgreSQL v3 messages without modifying client or
server binaries, tracking:
  - StartupPhase (SSLRequest / StartupMessage untagged length-prefixed frames)
  - BackendKeyData ('K'): exact PostgreSQL backend PID and cancel key length
  - ReadyForQuery ('Z'): authoritative transaction status byte:
      'I' = idle (outside transaction block)
      'T' = in transaction block
      'E' = in failed transaction block
  - CommandComplete ('C'): latest SQL command tag (e.g. 'BEGIN', 'UPDATE 1')
  - Query ('Q') / Sync ('S'): tracks whether a response is currently outstanding
"""
import dataclasses
import struct

SSL_REQUEST_CODE = 80877103
PROTOCOL_V3_CODE = 196608  # (3 << 16) | 0

TX_IDLE = "I"
TX_IN_TX = "T"
TX_FAILED = "E"


@dataclasses.dataclass
class PgWireState:
    startup_done: bool = False
    tx_state: str = "unknown"  # 'I', 'T', 'E', or 'unknown'
    backend_pid: int | None = None
    last_command_tag: str | None = None
    query_in_flight: bool = False
    messages_seen: int = 0
    bytes_seen: int = 0

    def to_dict(self) -> dict:
        return {
            "startupDone": self.startup_done,
            "txState": self.tx_state,
            "backendPid": self.backend_pid,
            "lastCommandTag": self.last_command_tag,
            "queryInFlight": self.query_in_flight,
            "messagesSeen": self.messages_seen,
            "bytesSeen": self.bytes_seen,
        }


class PgV3StreamParser:
    """Incremental parser fed raw TCP chunks from one direction of a PG v3 stream."""

    def __init__(self, direction: str, state: PgWireState):
        if direction not in ("frontend", "backend"):
            raise ValueError("direction must be 'frontend' or 'backend'")
        self.direction = direction
        self.state = state
        self._buf = bytearray()
        self._expect_ssl_reply = False

    def feed(self, chunk: bytes) -> list:
        """Consume bytes and return list of parsed message summaries."""
        if not chunk:
            return []
        self._buf.extend(chunk)
        self.state.bytes_seen += len(chunk)
        parsed = []

        while self._buf:
            if self.direction == "frontend" and not self.state.startup_done:
                if len(self._buf) < 8:
                    break
                length, code = struct.unpack("!II", self._buf[:8])
                if length < 8 or length > 65536:
                    raise ValueError(f"invalid PG startup message length: {length}")
                if len(self._buf) < length:
                    break
                del self._buf[:length]
                self.state.messages_seen += 1
                if code == SSL_REQUEST_CODE:
                    self._expect_ssl_reply = True
                    parsed.append({"tag": "SSLRequest", "length": length})
                elif code == PROTOCOL_V3_CODE:
                    self.state.startup_done = True
                    parsed.append({"tag": "StartupMessage", "length": length})
                else:
                    self.state.startup_done = True
                    parsed.append({"tag": f"StartupCode:{code}", "length": length})
                continue

            if self.direction == "backend" and not self.state.startup_done and len(self._buf) == 1 and self._buf[0] in (ord("N"), ord("S")):
                ch = chr(self._buf[0])
                del self._buf[:1]
                self.state.messages_seen += 1
                parsed.append({"tag": "SSLReply", "reply": ch})
                continue

            if len(self._buf) < 5:
                break
            tag = chr(self._buf[0])
            (length,) = struct.unpack("!I", self._buf[1:5])
            if length < 4 or length > 64 * 1024 * 1024:
                raise ValueError(f"invalid PG v3 message length {length} for tag {tag!r}")
            total = 1 + length
            if len(self._buf) < total:
                break
            payload = bytes(self._buf[5:total])
            del self._buf[:total]
            self.state.messages_seen += 1
            msg = {"tag": tag, "length": length}

            if self.direction == "frontend":
                if tag in ("Q", "S"):
                    self.state.query_in_flight = True
            else:
                if tag == "K" and len(payload) >= 8:
                    pid = struct.unpack("!I", payload[:4])[0]
                    self.state.backend_pid = int(pid)
                    msg["backendPid"] = int(pid)
                elif tag == "Z" and len(payload) == 1:
                    status = chr(payload[0])
                    if status in (TX_IDLE, TX_IN_TX, TX_FAILED):
                        self.state.tx_state = status
                        self.state.query_in_flight = False
                        self.state.startup_done = True
                        msg["txState"] = status
                elif tag == "C":
                    cmd_tag = payload.rstrip(b"\x00").decode("utf-8", errors="replace")
                    self.state.last_command_tag = cmd_tag
                    msg["commandTag"] = cmd_tag

            parsed.append(msg)
        return parsed
