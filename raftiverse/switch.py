#!/usr/bin/env python3
"""Programmable framed TCP switch for multi-VM Raft fault-space exploration.

Wire format matches raftiverse/node/main.go:
  magic(2)=b"RS" | length(4 BE) | payload(JSON) | crc32(4 BE over magic+length+payload)

Control HTTP API on --http (default 0.0.0.0:8000):
  GET  /health
  GET  /status                  -> link receipts, held queue, partitions, drop rules, trace len
  GET  /trace                   -> full ordered event/frame trace
  POST /hold                    -> {match: {type?, from?, to?, term?, hasEntries?}, count?: 1}
  POST /release                 -> {frameId?: int, all?: bool}
  POST /drop                    -> {from?, to?, type?, term?, hasEntries?, count?: -1}
  POST /duplicate               -> {frameId: int, delay?: false}
  POST /partition               -> {from: id, to: id, symmetric?: false}
  POST /heal                    -> {} (clears all partitions & drop rules)
  POST /arm                     -> {epoch: int}
  POST /seal                    -> {epoch: int}
  POST /resume                  -> {}
  POST /reset-faults            -> {} (clears hold/drop/partition rules, keeps frame log)
"""
import argparse
import collections
import hashlib
import json
import socket
import struct
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAGIC = b"RS"
HDR = struct.Struct("!2sI")
FTR = struct.Struct("!I")


def encode_frame(obj):
    payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    body = HDR.pack(MAGIC, len(payload)) + payload
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + FTR.pack(crc), len(payload)


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("stream closed")
        buf.extend(chunk)
    return bytes(buf)


def read_frame(sock):
    header = recv_exact(sock, HDR.size)
    magic, length = HDR.unpack(header)
    if magic != MAGIC:
        raise ValueError(f"bad magic {magic!r}")
    if length > 16 * 1024 * 1024:
        raise ValueError(f"frame too large: {length}")
    payload = recv_exact(sock, length) if length else b""
    (expected_crc,) = FTR.unpack(recv_exact(sock, FTR.size))
    actual_crc = zlib.crc32(header + payload) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise ValueError("crc32 mismatch")
    return json.loads(payload.decode("utf-8")), len(payload)


def matches_rule(rpc, rule):
    if not rule:
        return True
    for key in ("type", "from", "to", "term"):
        if key in rule and rule[key] is not None and rpc.get(key) != rule[key]:
            return False
    if "hasEntries" in rule and rule["hasEntries"] is not None:
        has_e = bool(rpc.get("entries"))
        if has_e != bool(rule["hasEntries"]):
            return False
    return True


def rpc_digest(rpc):
    raw = json.dumps(rpc, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


class RaftSwitch:
    def __init__(self):
        self.lock = threading.RLock()
        self.phase = "open"  # open | armed | sealed
        self.epoch = 0
        self.last_epoch = 0
        self.links = {}      # nodeId -> {sock, generation, sentFrames, recvFrames, sentBytes, recvBytes, closed}
        self.frame_seq = 0
        self.seen_frames = {}  # frameId -> {rpc, rawLen, digest, ts}
        self.held = collections.OrderedDict()  # frameId -> {rpc, rawLen, digest, ts, rule}
        self.hold_rules = []   # [{id, match, remaining}]
        self.drop_rules = []   # [{id, match, remaining}]
        self.partitions = set()  # set of (from, to)
        self.rule_seq = 0
        self.trace = []        # ordered events (no secrets)
        self.dropped_count = 0
        self.duplicated_count = 0
        self.total_recv_frames = 0
        self.total_sent_frames = 0
        self.held_total = 0
        self.released_total = 0
        self.sealed_receipts = {}

    def _log(self, event, **fields):
        entry = {"seq": len(self.trace) + 1, "ts": round(time.time(), 4), "event": event}
        entry.update(fields)
        self.trace.append(entry)

    def handle_node(self, sock, addr):
        node_id = None
        try:
            sock.settimeout(5.0)
            hello, _ = read_frame(sock)
            if hello.get("kind") != "hello" or not hello.get("nodeId"):
                raise ValueError(f"bad hello: {hello}")
            node_id = str(hello["nodeId"])
            gen = int(hello.get("generation", 1))
            with self.lock:
                old = self.links.get(node_id)
                if old and old.get("sock"):
                    try:
                        old["sock"].close()
                    except OSError:
                        pass
                warm = old is not None and gen > old["generation"]
                link = {
                    "nodeId": node_id,
                    "sock": sock,
                    "generation": gen,
                    "sentFrames": old["sentFrames"] if warm else 0,
                    "recvFrames": old["recvFrames"] if warm else 0,
                    "sentBytes": old["sentBytes"] if warm else 0,
                    "recvBytes": old["recvBytes"] if warm else 0,
                    "connected": True,
                }
                self.links[node_id] = link
                self._log("link.open", nodeId=node_id, generation=gen)
            ack, _ = encode_frame({"ok": True, "nodeId": node_id, "generation": gen})
            sock.sendall(ack)
            sock.settimeout(0.25)

            while True:
                with self.lock:
                    cur = self.links.get(node_id)
                    if cur is not link or self.phase == "sealed":
                        return
                try:
                    env, raw_len = read_frame(sock)
                except socket.timeout:
                    continue
                except (EOFError, OSError, ValueError):
                    break
                if env.get("kind") != "rpc":
                    continue
                rpc = env.get("rpc") or {}
                with self.lock:
                    link["recvFrames"] += 1
                    link["recvBytes"] += raw_len
                    self.total_recv_frames += 1
                    if self.phase != "open":
                        self._log("barrier.violation", nodeId=node_id, rpcType=rpc.get("type"), phase=self.phase)
                        continue
                    self._route_locked(rpc, raw_len)
        except Exception as exc:
            with self.lock:
                self._log("link.error", nodeId=node_id, error=str(exc))
        finally:
            with self.lock:
                cur = self.links.get(node_id)
                if cur and cur.get("sock") is sock:
                    cur["connected"] = False
            try:
                sock.close()
            except OSError:
                pass

    def _deliver_locked(self, rpc, *, event="rpc.deliver", frame_id=None, replayed=False):
        dest = rpc.get("to")
        link = self.links.get(dest)
        if not link or not link.get("connected"):
            self.dropped_count += 1
            self._log("rpc.drop", reason="disconnected", frameId=frame_id,
                      rpcFrom=rpc.get("from"), rpcTo=dest, rpcType=rpc.get("type"), term=rpc.get("term"))
            return False
        raw, raw_len = encode_frame({"kind": "rpc", "rpc": rpc})
        try:
            link["sock"].sendall(raw)
        except OSError as exc:
            link["connected"] = False
            self.dropped_count += 1
            self._log("rpc.drop", reason=f"send-error:{exc}", frameId=frame_id,
                      rpcFrom=rpc.get("from"), rpcTo=dest, rpcType=rpc.get("type"), term=rpc.get("term"))
            return False
        link["sentFrames"] += 1
        link["sentBytes"] += raw_len
        self.total_sent_frames += 1
        self._log(event, frameId=frame_id, replayed=replayed,
                  rpcFrom=rpc.get("from"), rpcTo=dest, rpcType=rpc.get("type"),
                  term=rpc.get("term"), entries=len(rpc.get("entries") or []),
                  digest=rpc_digest(rpc))
        return True

    def _route_locked(self, rpc, raw_len):
        self.frame_seq += 1
        fid = self.frame_seq
        digest = rpc_digest(rpc)
        record = {
            "frameId": fid,
            "rpc": rpc,
            "rawLen": raw_len,
            "digest": digest,
            "ts": round(time.time(), 4),
        }
        self.seen_frames[fid] = record
        src = rpc.get("from")
        dst = rpc.get("to")

        # 1. Partition check
        if (src, dst) in self.partitions:
            self.dropped_count += 1
            self._log("rpc.drop", reason="partition", frameId=fid,
                      rpcFrom=src, rpcTo=dst, rpcType=rpc.get("type"),
                      term=rpc.get("term"), entries=len(rpc.get("entries") or []),
                      digest=digest)
            return

        # 2. Drop rules
        for rule in list(self.drop_rules):
            if rule["remaining"] == 0:
                continue
            if matches_rule(rpc, rule["match"]):
                if rule["remaining"] > 0:
                    rule["remaining"] -= 1
                if rule["remaining"] == 0:
                    self.drop_rules.remove(rule)
                self.dropped_count += 1
                self._log("rpc.drop", reason="rule", ruleId=rule["id"], frameId=fid,
                          rpcFrom=src, rpcTo=dst, rpcType=rpc.get("type"),
                          term=rpc.get("term"), entries=len(rpc.get("entries") or []),
                          digest=digest)
                return

        # 3. Hold rules (in-flight frame kept inside switch memory for branching!)
        for rule in list(self.hold_rules):
            if rule["remaining"] == 0:
                continue
            if matches_rule(rpc, rule["match"]):
                if rule["remaining"] > 0:
                    rule["remaining"] -= 1
                if rule["remaining"] == 0:
                    self.hold_rules.remove(rule)
                self.held[fid] = record
                self.held_total += 1
                self._log("rpc.hold", ruleId=rule["id"], frameId=fid,
                          rpcFrom=src, rpcTo=dst, rpcType=rpc.get("type"),
                          term=rpc.get("term"), entries=len(rpc.get("entries") or []),
                          length=raw_len, digest=digest)
                return

        # 4. Normal delivery
        self._deliver_locked(rpc, frame_id=fid)

    # -- Control operations --------------------------------------------------
    def add_hold(self, match, count=1):
        with self.lock:
            self.rule_seq += 1
            rule = {"id": self.rule_seq, "match": match or {}, "remaining": int(count)}
            self.hold_rules.append(rule)
            self._log("fault.hold_rule", ruleId=rule["id"], match=rule["match"], count=rule["remaining"])
            return rule

    def release(self, frame_id=None, release_all=False, drop_instead=False):
        with self.lock:
            targets = []
            if release_all:
                targets = list(self.held.keys())
            elif frame_id is not None:
                fid = int(frame_id)
                if fid not in self.held:
                    raise KeyError(f"frame {fid} not held")
                targets = [fid]
            elif self.held:
                targets = [next(iter(self.held))]
            out = []
            for fid in targets:
                rec = self.held.pop(fid)
                if drop_instead:
                    self.dropped_count += 1
                    self._log("rpc.drop", reason="dropped-held", frameId=fid,
                              rpcFrom=rec["rpc"].get("from"), rpcTo=rec["rpc"].get("to"),
                              rpcType=rec["rpc"].get("type"), term=rec["rpc"].get("term"),
                              digest=rec["digest"])
                    out.append({"frameId": fid, "action": "dropped"})
                else:
                    ok = self._deliver_locked(rec["rpc"], event="rpc.release", frame_id=fid)
                    self.released_total += 1
                    out.append({"frameId": fid, "action": "released", "delivered": ok, "digest": rec["digest"]})
            return out

    def add_drop(self, match, count=-1):
        with self.lock:
            self.rule_seq += 1
            rule = {"id": self.rule_seq, "match": match or {}, "remaining": int(count)}
            self.drop_rules.append(rule)
            self._log("fault.drop_rule", ruleId=rule["id"], match=rule["match"], count=rule["remaining"])
            return rule

    def duplicate(self, frame_id):
        with self.lock:
            fid = int(frame_id)
            rec = self.seen_frames.get(fid)
            if not rec:
                raise KeyError(f"unknown frameId {fid}")
            self.duplicated_count += 1
            ok = self._deliver_locked(rec["rpc"], event="rpc.duplicate", frame_id=fid, replayed=True)
            return {"frameId": fid, "delivered": ok, "digest": rec["digest"]}

    def partition(self, src, dst, symmetric=False):
        with self.lock:
            self.partitions.add((src, dst))
            if symmetric:
                self.partitions.add((dst, src))
            self._log("fault.partition", src=src, dst=dst, symmetric=bool(symmetric))
            return {"partitions": [list(p) for p in sorted(self.partitions)]}

    def heal(self):
        with self.lock:
            self.partitions.clear()
            self.drop_rules.clear()
            self._log("fault.heal")
            return {"ok": True}

    def reset_faults(self):
        with self.lock:
            self.partitions.clear()
            self.drop_rules.clear()
            self.hold_rules.clear()
            self._log("fault.reset")
            return {"ok": True}

    def arm(self, epoch):
        epoch = int(epoch)
        with self.lock:
            if epoch <= 0 or epoch <= self.last_epoch:
                raise ValueError(f"invalid epoch {epoch} (last={self.last_epoch})")
            if self.phase != "open":
                raise ValueError(f"cannot arm from phase {self.phase}")
            self.phase = "armed"
            self.epoch = epoch
            self.last_epoch = epoch
            self._log("barrier.arm", epoch=epoch)
            return self.status()

    def seal(self, epoch):
        epoch = int(epoch)
        with self.lock:
            if self.phase != "armed" or self.epoch != epoch:
                raise ValueError(f"not armed for epoch {epoch}")
            self.phase = "sealed"
            receipts = {}
            for nid, link in sorted(self.links.items()):
                receipts[nid] = {
                    "nodeId": nid,
                    "phase": "sealed",
                    "epoch": epoch,
                    "generation": link["generation"],
                    "sentFrames": link["sentFrames"],
                    "recvFrames": link["recvFrames"],
                    "sentBytes": link["sentBytes"],
                    "recvBytes": link["recvBytes"],
                }
            self.sealed_receipts = receipts
            self._log("barrier.seal", epoch=epoch, heldCount=len(self.held),
                      heldFrames=[{"frameId": k, "type": v["rpc"].get("type"),
                                   "from": v["rpc"].get("from"), "to": v["rpc"].get("to"),
                                   "term": v["rpc"].get("term"), "digest": v["digest"],
                                   "length": v["rawLen"]} for k, v in self.held.items()])
            return {
                "ok": True,
                "epoch": epoch,
                "phase": "sealed",
                "receipts": receipts,
                "heldCount": len(self.held),
                "heldFrames": [
                    {
                        "frameId": k, "type": v["rpc"].get("type"),
                        "from": v["rpc"].get("from"), "to": v["rpc"].get("to"),
                        "term": v["rpc"].get("term"), "length": v["rawLen"], "digest": v["digest"],
                    } for k, v in self.held.items()
                ],
                "droppedCount": self.dropped_count,
                "duplicatedCount": self.duplicated_count,
                "totalRecvFrames": self.total_recv_frames,
                "totalSentFrames": self.total_sent_frames,
            }

    def resume(self):
        with self.lock:
            self.phase = "open"
            self.epoch = 0
            self._log("barrier.resume")
            return self.status()

    def status(self):
        with self.lock:
            return {
                "phase": self.phase,
                "epoch": self.epoch,
                "links": {
                    nid: {
                        "nodeId": nid,
                        "connected": link["connected"],
                        "generation": link["generation"],
                        "sentFrames": link["sentFrames"],
                        "recvFrames": link["recvFrames"],
                        "sentBytes": link["sentBytes"],
                        "recvBytes": link["recvBytes"],
                    } for nid, link in sorted(self.links.items())
                },
                "heldFrames": [
                    {
                        "frameId": k,
                        "type": v["rpc"].get("type"),
                        "from": v["rpc"].get("from"),
                        "to": v["rpc"].get("to"),
                        "term": v["rpc"].get("term"),
                        "entries": len(v["rpc"].get("entries") or []),
                        "length": v["rawLen"],
                        "digest": v["digest"],
                    } for k, v in self.held.items()
                ],
                "partitions": [list(p) for p in sorted(self.partitions)],
                "holdRules": list(self.hold_rules),
                "dropRules": list(self.drop_rules),
                "frameSeq": self.frame_seq,
                "droppedCount": self.dropped_count,
                "duplicatedCount": self.duplicated_count,
                "heldTotal": self.held_total,
                "releasedTotal": self.released_total,
                "traceLen": len(self.trace),
            }


def make_handler(sw):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _json(self, code, data):
            body = json.dumps(data).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if n == 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8"))

        def do_GET(self):
            if self.path == "/health":
                self._json(200, {"ok": True, "phase": sw.phase})
            elif self.path == "/status":
                self._json(200, {"ok": True, "switch": sw.status()})
            elif self.path == "/trace":
                with sw.lock:
                    self._json(200, {"ok": True, "trace": list(sw.trace)})
            else:
                self._json(404, {"ok": False, "error": "not found"})

        def do_POST(self):
            try:
                body = self._body()
                if self.path == "/hold":
                    self._json(200, {"ok": True, "rule": sw.add_hold(body.get("match"), body.get("count", 1))})
                elif self.path == "/release":
                    res = sw.release(
                        frame_id=body.get("frameId"),
                        release_all=bool(body.get("all")),
                        drop_instead=bool(body.get("drop")),
                    )
                    self._json(200, {"ok": True, "actions": res})
                elif self.path == "/drop":
                    self._json(200, {"ok": True, "rule": sw.add_drop(body.get("match"), body.get("count", -1))})
                elif self.path == "/duplicate":
                    self._json(200, {"ok": True, "result": sw.duplicate(body["frameId"])})
                elif self.path == "/partition":
                    res = sw.partition(body["from"], body["to"], body.get("symmetric", False))
                    self._json(200, {"ok": True, **res})
                elif self.path == "/heal":
                    self._json(200, sw.heal())
                elif self.path == "/reset-faults":
                    self._json(200, sw.reset_faults())
                elif self.path == "/arm":
                    self._json(200, {"ok": True, "switch": sw.arm(body["epoch"])})
                elif self.path == "/seal":
                    self._json(200, sw.seal(body["epoch"]))
                elif self.path == "/resume":
                    self._json(200, {"ok": True, "switch": sw.resume()})
                else:
                    self._json(404, {"ok": False, "error": "not found"})
            except Exception as exc:
                self._json(409, {"ok": False, "error": str(exc)})
    return Handler


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--tcp", default="0.0.0.0:8001")
    p.add_argument("--http", default="0.0.0.0:8000")
    args = p.parse_args()

    thost, tport = args.tcp.rsplit(":", 1)
    hhost, hport = args.http.rsplit(":", 1)
    sw = RaftSwitch()

    tcp_srv = socket.create_server((thost, int(tport)), reuse_port=False)
    tcp_srv.settimeout(0.5)

    def accept_loop():
        while True:
            try:
                sock, addr = tcp_srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=sw.handle_node, args=(sock, addr), daemon=True).start()

    threading.Thread(target=accept_loop, daemon=True).start()
    http_srv = ThreadingHTTPServer((hhost, int(hport)), make_handler(sw))
    print(f"raftiverse switch tcp={args.tcp} http={args.http}", flush=True)
    http_srv.serve_forever()


if __name__ == "__main__":
    main()
