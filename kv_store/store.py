"""Thread-safe key-value storage with expiration and LRU eviction."""

from __future__ import annotations

import math
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable


@dataclass
class Entry:
    value: str
    expires_at: float | None = None


class KVStore:
    """An in-memory map bounded by entry count and optionally byte size.

    Least-recently-used entries are evicted when a limit is exceeded. Reads
    and writes refresh recency. Expiration is lazy: an expired entry is
    treated as missing and removed on access or during eviction.
    """

    def __init__(
        self,
        max_entries: int = 10_000,
        max_bytes: int | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        if max_bytes is not None and max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._clock = clock
        self._lock = threading.RLock()
        self._data: OrderedDict[str, Entry] = OrderedDict()
        self._bytes = 0

    @staticmethod
    def _cost(key: str, entry: Entry) -> int:
        return len(key.encode("utf-8")) + len(entry.value.encode("utf-8"))

    def _is_expired(self, entry: Entry, now: float) -> bool:
        return entry.expires_at is not None and entry.expires_at <= now

    def _drop(self, key: str) -> None:
        entry = self._data.pop(key)
        self._bytes -= self._cost(key, entry)

    def get(self, key: str) -> str | None:
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            if self._is_expired(entry, self._clock()):
                self._drop(key)
                return None
            self._data.move_to_end(key)
            return entry.value

    def contains(self, key: str) -> bool:
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return False
            if self._is_expired(entry, self._clock()):
                self._drop(key)
                return False
            return True

    def set(self, key: str, value: str, expires_at: float | None = None) -> list[str]:
        """Store a value and return the keys evicted to stay within limits."""

        with self._lock:
            if key in self._data:
                self._drop(key)
            entry = Entry(value=value, expires_at=expires_at)
            self._data[key] = entry
            self._bytes += self._cost(key, entry)
            return self._evict()

    def set_expiry(self, key: str, expires_at: float) -> bool:
        with self._lock:
            entry = self._data.get(key)
            if entry is None or self._is_expired(entry, self._clock()):
                if entry is not None:
                    self._drop(key)
                return False
            entry.expires_at = expires_at
            return True

    def delete(self, key: str) -> bool:
        with self._lock:
            if key not in self._data:
                return False
            self._drop(key)
            return True

    def ttl(self, key: str) -> int:
        """Seconds remaining, ``-1`` without expiry, ``-2`` if missing."""

        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return -2
            now = self._clock()
            if self._is_expired(entry, now):
                self._drop(key)
                return -2
            if entry.expires_at is None:
                return -1
            return max(0, int(math.ceil(entry.expires_at - now)))

    def _evict(self) -> list[str]:
        evicted: list[str] = []
        while self._over_limit():
            now = self._clock()
            expired = [key for key, entry in self._data.items() if self._is_expired(entry, now)]
            if expired:
                for key in expired:
                    self._drop(key)
                    evicted.append(key)
                continue
            if not self._data:
                break
            key, entry = self._data.popitem(last=False)
            self._bytes -= self._cost(key, entry)
            evicted.append(key)
        return evicted

    def _over_limit(self) -> bool:
        if len(self._data) > self.max_entries:
            return True
        return self.max_bytes is not None and self._bytes > self.max_bytes

    def __len__(self) -> int:
        with self._lock:
            return len(self._data)

    def snapshot(self) -> dict[str, str]:
        with self._lock:
            now = self._clock()
            return {
                key: entry.value
                for key, entry in self._data.items()
                if not self._is_expired(entry, now)
            }
