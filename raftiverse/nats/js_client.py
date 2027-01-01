#!/usr/bin/env python3
"""Minimal zero-dependency NATS JetStream TCP protocol client (create/publish/info/get)."""
import base64
import json
import socket
import sys
import uuid


class NatsConn:
    def __init__(self, host, port=4222, timeout=5.0):
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.buf = b""
        self.info_line = self._readline()
        self.s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"protocol":1}\r\nPING\r\n')
        while True:
            line = self._readline()
            if line.startswith(b"PONG"):
                break
            if line.startswith(b"PING"):
                self.s.sendall(b"PONG\r\n")

    def _readline(self):
        while b"\r\n" not in self.buf:
            chunk = self.s.recv(4096)
            if not chunk:
                raise RuntimeError("NATS connection closed")
            self.buf += chunk
        idx = self.buf.index(b"\r\n")
        line = self.buf[:idx]
        self.buf = self.buf[idx + 2:]
        return line

    def _readbytes(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(4096)
            if not chunk:
                raise RuntimeError("NATS EOF")
            self.buf += chunk
        data = self.buf[:n]
        self.buf = self.buf[n:]
        return data

    def request(self, subject, payload=b"", timeout=5.0):
        self.s.settimeout(timeout)
        inbox = f"_INBOX.{uuid.uuid4().hex[:12]}"
        self.s.sendall(f"SUB {inbox} 1\r\n".encode())
        self.s.sendall(f"PUB {subject} {inbox} {len(payload)}\r\n".encode() + payload + b"\r\n")
        self.s.sendall(b"UNSUB 1 1\r\n")
        while True:
            line = self._readline()
            if line.startswith(b"PING"):
                self.s.sendall(b"PONG\r\n")
                continue
            if line.startswith(b"MSG "):
                parts = line.split()
                n = int(parts[-1])
                data = self._readbytes(n)
                self._readline()  # trailing CRLF
                return data
            if line.startswith(b"-ERR"):
                raise RuntimeError(line.decode(errors="replace"))

    def close(self):
        try:
            self.s.close()
        except Exception:
            pass


def main():
    host = sys.argv[1]
    cmd = sys.argv[2]
    conn = NatsConn(host, 4222, timeout=6.0)
    try:
        if cmd == "create":
            stream, subject, replicas = sys.argv[3], sys.argv[4], int(sys.argv[5])
            body = json.dumps({
                "name": stream,
                "subjects": [subject],
                "retention": "limits",
                "storage": "file",
                "num_replicas": replicas,
            }).encode()
            print(conn.request(f"$JS.API.STREAM.CREATE.{stream}", body).decode())
        elif cmd == "pub":
            subject, msg = sys.argv[3], sys.argv[4].encode()
            print(conn.request(subject, msg).decode())
        elif cmd == "info":
            stream = sys.argv[3]
            print(conn.request(f"$JS.API.STREAM.INFO.{stream}", b"").decode())
        elif cmd == "get":
            stream, seq = sys.argv[3], int(sys.argv[4])
            raw = json.loads(conn.request(f"$JS.API.STREAM.MSG.GET.{stream}", json.dumps({"seq": seq}).encode()).decode())
            if "error" in raw:
                print(json.dumps(raw))
                sys.exit(1)
            data_b64 = raw.get("message", {}).get("data", "")
            raw["decoded"] = base64.b64decode(data_b64).decode(errors="replace") if data_b64 else ""
            print(json.dumps(raw))
        elif cmd == "ping":
            print("OK")
        else:
            raise SystemExit(f"unknown cmd {cmd}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
