"""One cooperative, synchronous session. No asynchronous server traffic."""
import select
import socket
import threading
from dataclasses import dataclass

POLL = 0.02


@dataclass(frozen=True)
class Boundary:
    role: str
    epoch: int
    generation: int
    sent: int
    received: int


def _positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def verify(epoch, app, db):
    if app is None or db is None:
        raise ValueError("missing participant")
    if not _positive_int(epoch):
        raise ValueError("epoch must be a positive integer")
    if getattr(app, "role", None) != "app" or getattr(db, "role", None) != "db":
        raise ValueError("wrong participant role")
    for name, boundary in (("app", app), ("db", db)):
        for field in ("epoch", "generation", "sent", "received"):
            if not _positive_int(getattr(boundary, field, None)):
                raise ValueError(f"{name} {field} must be a positive integer")
    if app.epoch != epoch or db.epoch != epoch:
        raise ValueError("missing or stale participant")
    if app.generation != db.generation:
        raise ValueError("mismatched generation")
    if app.sent != db.received or app.received != db.sent:
        raise ValueError("unmatched stream offsets")


class Relay:
    """Keep the local socket across successive disposable links."""

    def __init__(self, local, role, *, timeout=5):
        if role not in ("app", "db"):
            raise ValueError("unknown relay role")
        self.local = local
        self.role = role
        self.timeout = timeout
        self.local.settimeout(timeout)
        self._lock = threading.RLock()
        self.phase = "idle"
        self.generation = 0
        self.epoch = 0
        self.last_epoch = 0
        self.peer = None
        self.sent = self.received = 0
        self.worker = None
        self.link = None
        self.error = None
        self._link_eof = False
        self._fin_sent = False
        self._sealing = False

    def status(self):
        with self._lock:
            return {
                "role": self.role,
                "phase": self.phase,
                "epoch": self.epoch,
                "generation": self.generation,
            }

    def attach(self, link):
        link.settimeout(self.timeout)
        with self._lock:
            if self.phase not in ("idle", "sealed") or self.worker is not None:
                raise RuntimeError("relay cannot attach in phase " + self.phase)
            self.generation += 1
            self.sent = self.received = 0
            self.epoch = 0
            self.peer = None
            self.error = None
            self._link_eof = False
            self._fin_sent = False
            self._sealing = False
            self.link = link
            self.phase = "open"
            self.worker = threading.Thread(target=self._pump, args=(link,), daemon=True)
            self.worker.start()

    def arm(self, epoch, generation, peer):
        if not _positive_int(epoch):
            raise ValueError("epoch must be a positive integer")
        if not _positive_int(generation):
            raise ValueError("generation must be a positive integer")
        expected = "db" if self.role == "app" else "app"
        if peer != expected:
            raise ValueError("wrong peer role")
        with self._lock:
            if self.phase != "open":
                raise ValueError("relay is not open")
            if generation != self.generation:
                raise ValueError("stale generation")
            if epoch <= self.last_epoch:
                raise ValueError("epoch already consumed")
            if select.select([self.local], [], [], 0)[0]:
                raise ValueError("local endpoint is not quiet")
            self.epoch = epoch
            self.peer = peer
            self.last_epoch = epoch
            self._link_eof = False
            self._fin_sent = False
            self._sealing = False
            self.phase = "armed"

    def disarm(self, epoch):
        with self._lock:
            if not _positive_int(epoch) or self.phase != "armed" or self.epoch != epoch:
                raise ValueError("relay is not armed for this epoch")
            self.phase = "open"
            self.epoch = 0
            self.peer = None
            self._sealing = False

    def seal(self, epoch):
        with self._lock:
            if self.phase == "failed" and self.error is not None:
                raise self.error
            if not _positive_int(epoch) or self.phase != "armed" or self.epoch != epoch:
                raise ValueError("relay is not armed for this epoch")
            if self.worker is None:
                raise ValueError("relay is not attached")
            if select.select([self.local], [], [], 0)[0]:
                error = RuntimeError("local endpoint is not quiet at seal")
                self._fail_locked(error)
                raise error
            link = self.link
            send_fin = not self._fin_sent
            self._fin_sent = True
        if send_fin:
            try:
                link.shutdown(socket.SHUT_WR)
            except OSError as exc:
                with self._lock:
                    if self.error is not None:
                        raise self.error
                    self._fail_locked(exc)
                    raise exc
        with self._lock:
            if self.phase != "armed" or self.error is not None:
                raise self.error if self.error is not None else RuntimeError("relay failed during seal")
            self._sealing = True
            worker = self.worker
        worker.join(self.timeout)
        with self._lock:
            if worker.is_alive():
                error = TimeoutError("relay drain timeout")
                self._fail_locked(error)
                raise error
            if self.error is not None:
                raise self.error
            if self.phase != "armed" or not self._link_eof:
                error = RuntimeError("relay did not complete barrier")
                self._fail_locked(error)
                raise error
            if select.select([self.local], [], [], 0)[0]:
                error = RuntimeError("local endpoint is not quiet after drain")
                self._fail_locked(error)
                raise error
            self.phase = "sealed"
            self.worker = None
            return Boundary(self.role, self.epoch, self.generation, self.sent, self.received)

    def _fail_locked(self, exc):
        if self.phase in ("failed", "sealed"):
            return
        self.phase = "failed"
        self.error = exc
        self.epoch = 0
        self.peer = None
        self._sealing = False

    def _pump(self, link):
        try:
            while True:
                with self._lock:
                    if self.phase in ("failed", "sealed"):
                        return
                    if self.phase == "open":
                        ready, _, _ = select.select([self.local, link], [], [], POLL)
                        if self.local in ready:
                            data = self.local.recv(65536)
                            if not data:
                                raise EOFError("local endpoint closed")
                            link.sendall(data)
                            self.sent += len(data)
                        if link in ready:
                            data = link.recv(65536)
                            if not data:
                                raise EOFError("link closed before barrier")
                            self.local.sendall(data)
                            self.received += len(data)
                    elif self.phase == "armed":
                        watch = [self.local]
                        if not self._link_eof:
                            watch.append(link)
                        ready, _, _ = select.select(watch, [], [], POLL)
                        if self.local in ready:
                            data = self.local.recv(65536)
                            if not data:
                                raise EOFError("local endpoint closed during barrier")
                            raise RuntimeError("traffic from local during barrier")
                        if link in ready:
                            data = link.recv(65536)
                            if not data:
                                self._link_eof = True
                                if not self._fin_sent:
                                    self._fin_sent = True
                                    try:
                                        link.shutdown(socket.SHUT_WR)
                                    except OSError as exc:
                                        raise RuntimeError("failed to answer peer FIN") from exc
                            else:
                                raise RuntimeError("traffic from link during barrier")
                        if self._sealing and self._link_eof:
                            return
                    else:
                        return
        except Exception as exc:
            with self._lock:
                self._fail_locked(exc)
        finally:
            try:
                link.close()
            except OSError:
                pass
