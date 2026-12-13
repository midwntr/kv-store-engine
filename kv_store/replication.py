"""Static leader/follower replication.

The leader assigns a monotonically increasing sequence number to every
mutation and keeps the full record history. A follower connects, says which
sequence it last applied, receives the missing records, then follows the live
stream. Reconnecting with the last applied sequence is the catch-up path.

This is asynchronous replication with no consensus, quorum or automatic
failover. A leader can acknowledge a write before any follower applies it.
"""

from __future__ import annotations

import queue
import socket
import threading
from typing import Any

from .protocol import ProtocolError, encode_frame, read_frame


class ReplicationHub:
    """Fan-out of ordered mutation records to connected replicas."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._history: list[dict[str, Any]] = []
        self._queues: list[queue.Queue[dict[str, Any]]] = []
        self._seq = 0

    @property
    def seq(self) -> int:
        with self._lock:
            return self._seq

    def publish(self, record: dict[str, Any]) -> None:
        with self._lock:
            self._history.append(record)
            self._seq = max(self._seq, int(record.get("seq", 0)))
            for target in self._queues:
                target.put(record)

    def register(self, since: int) -> queue.Queue[dict[str, Any]]:
        target: queue.Queue[dict[str, Any]] = queue.Queue()
        with self._lock:
            for record in self._history:
                if int(record.get("seq", 0)) > since:
                    target.put(record)
            self._queues.append(target)
        return target

    def unregister(self, target: queue.Queue[dict[str, Any]]) -> None:
        with self._lock:
            if target in self._queues:
                self._queues.remove(target)

    def history_since(self, since: int) -> list[dict[str, Any]]:
        with self._lock:
            return [record for record in self._history if int(record.get("seq", 0)) > since]


class Follower(threading.Thread):
    """Background replication client that reconnects and catches up."""

    def __init__(
        self,
        engine: Any,
        host: str,
        port: int,
        reconnect_delay: float = 0.05,
    ) -> None:
        super().__init__(daemon=True, name="kv-follower")
        self.engine = engine
        self.host = host
        self.port = port
        self.reconnect_delay = reconnect_delay
        self.last_seq = engine.seq
        self.connected = threading.Event()
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                with socket.create_connection((self.host, self.port), timeout=1.0) as sock:
                    sock.settimeout(1.0)
                    self.connected.set()
                    sock.sendall(encode_frame({"command": "REPLICA", "since": self.last_seq}))
                    reader = sock.makefile("rb")
                    while not self._stop_event.is_set():
                        try:
                            message = read_frame(reader)
                        except (ProtocolError, OSError):
                            break
                        if message is None:
                            break
                        record = message.get("record")
                        if isinstance(record, dict):
                            seq = int(record.get("seq", 0))
                            if seq <= self.last_seq:
                                continue
                            if seq != self.last_seq + 1:
                                # A gap means the local view is inconsistent;
                                # reconnect from what we have and let the leader
                                # replay its full history from that point.
                                break
                            self.engine.apply_replicated(record)
                            self.last_seq = seq
            except OSError:
                pass
            finally:
                self.connected.clear()
            self._stop_event.wait(self.reconnect_delay)
