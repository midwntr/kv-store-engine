"""Mutation engine: WAL, in-memory store and replication sequence numbers."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

from .replication import ReplicationHub
from .store import KVStore
from .wal import WriteAheadLog

WRITE_OPS = frozenset({"SET", "DEL", "EXPIRE"})


class Engine:
    """Serializes mutations so WAL order, sequence numbers and replicas agree."""

    def __init__(
        self,
        store: KVStore | None = None,
        wal: WriteAheadLog | None = None,
        hub: ReplicationHub | None = None,
    ) -> None:
        self.store = store or KVStore()
        self.wal = wal
        self.hub = hub or ReplicationHub()
        self._lock = threading.RLock()
        self._seq = 0
        if self.wal is not None:
            self._recover()

    @property
    def seq(self) -> int:
        with self._lock:
            return self._seq

    def _recover(self) -> None:
        records, _ = WriteAheadLog.read_records(self.wal.path)
        for record in records:
            self._apply(record)
            self._seq = max(self._seq, int(record.get("seq", 0)))
            self.hub.publish(record)

    def _append(self, record: dict[str, Any]) -> dict[str, Any]:
        self._seq += 1
        record = dict(record)
        record["seq"] = self._seq
        if self.wal is not None:
            self.wal.append(record)
        self.hub.publish(record)
        return record

    def _apply(self, record: dict[str, Any]) -> None:
        op = record.get("op")
        key = record.get("key")
        if not isinstance(key, str):
            return
        if op == "SET":
            value = record.get("value", "")
            expires_at = record.get("expires_at")
            self.store.set(key, str(value), None if expires_at is None else float(expires_at))
        elif op == "DEL":
            self.store.delete(key)
        elif op == "EXPIRE":
            expires_at = record.get("expires_at")
            if expires_at is not None:
                self.store.set_expiry(key, float(expires_at))

    def apply_replicated(self, record: dict[str, Any]) -> None:
        """Apply a leader record, persisting it in this node's own WAL."""

        with self._lock:
            if self.wal is not None:
                self.wal.append(record)
            self._apply(record)
            self._seq = max(self._seq, int(record.get("seq", 0)))

    def set(self, key: str, value: str, ttl: float | None = None) -> None:
        with self._lock:
            expires_at = None if ttl is None else time.time() + ttl
            self._append({"op": "SET", "key": key, "value": value, "expires_at": expires_at})
            for evicted in self.store.set(key, value, expires_at):
                self._append({"op": "DEL", "key": evicted})

    def delete(self, key: str) -> bool:
        with self._lock:
            if not self.store.contains(key):
                return False
            self._append({"op": "DEL", "key": key})
            self.store.delete(key)
            return True

    def expire(self, key: str, seconds: float) -> bool:
        with self._lock:
            if not self.store.contains(key):
                return False
            if seconds <= 0:
                self._append({"op": "DEL", "key": key})
                self.store.delete(key)
                return True
            expires_at = time.time() + seconds
            self._append({"op": "EXPIRE", "key": key, "expires_at": expires_at})
            self.store.set_expiry(key, expires_at)
            return True

    def get(self, key: str) -> str | None:
        return self.store.get(key)

    def ttl(self, key: str) -> int:
        return self.store.ttl(key)

    def close(self) -> None:
        if self.wal is not None:
            self.wal.close()

    @classmethod
    def open(
        cls,
        wal_path: str | Path,
        max_entries: int = 10_000,
        fsync: str = "always",
        fsync_interval: float = 1.0,
    ) -> "Engine":
        store = KVStore(max_entries=max_entries)
        wal = WriteAheadLog(wal_path, fsync=fsync, fsync_interval=fsync_interval)
        return cls(store=store, wal=wal)
