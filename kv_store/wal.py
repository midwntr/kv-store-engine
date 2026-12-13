"""Checksummed append-only write-ahead log.

Each record is framed as::

    +----------------+----------------+----------------+
    | 4-byte length  | JSON payload   | 4-byte CRC32   |
    | big endian     |                | of the payload |
    +----------------+----------------+----------------+

Recovery stops at the first torn or corrupt record and truncates the file to
the last valid offset, so a crash mid-write cannot poison later restarts.
"""

from __future__ import annotations

import json
import os
import struct
import threading
import time
import zlib
from pathlib import Path
from typing import Any

LENGTH = struct.Struct("!I")
CHECKSUM = struct.Struct("!I")
MAX_RECORD_BYTES = 64 * 1024 * 1024

FSYNC_MODES = ("always", "interval", "never")


class WALError(Exception):
    """Raised for an unusable write-ahead log."""


def _encode(record: dict[str, Any]) -> bytes:
    body = json.dumps(record, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if len(body) > MAX_RECORD_BYTES:
        raise WALError("record exceeds maximum size")
    return LENGTH.pack(len(body)) + body + CHECKSUM.pack(zlib.crc32(body) & 0xFFFFFFFF)


class WriteAheadLog:
    """Append-only log with configurable fsync policy."""

    def __init__(
        self,
        path: str | Path,
        fsync: str = "always",
        fsync_interval: float = 1.0,
    ) -> None:
        if fsync not in FSYNC_MODES:
            raise ValueError(f"fsync must be one of {FSYNC_MODES}")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fsync_mode = fsync
        self.fsync_interval = fsync_interval
        self._lock = threading.Lock()
        self._file = open(self.path, "ab", buffering=0)
        self._last_sync = time.monotonic()

    def append(self, record: dict[str, Any]) -> None:
        frame = _encode(record)
        with self._lock:
            self._file.write(frame)
            self._maybe_sync()

    def _maybe_sync(self) -> None:
        if self.fsync_mode == "always":
            os.fsync(self._file.fileno())
            self._last_sync = time.monotonic()
        elif self.fsync_mode == "interval":
            now = time.monotonic()
            if now - self._last_sync >= self.fsync_interval:
                os.fsync(self._file.fileno())
                self._last_sync = now

    def sync(self) -> None:
        with self._lock:
            os.fsync(self._file.fileno())
            self._last_sync = time.monotonic()

    def close(self) -> None:
        with self._lock:
            if not self._file.closed:
                os.fsync(self._file.fileno())
                self._file.close()

    @staticmethod
    def read_records(path: str | Path) -> tuple[list[dict[str, Any]], int]:
        """Return ``(records, valid_bytes)`` and repair any invalid tail."""

        file_path = Path(path)
        if not file_path.exists():
            return [], 0
        records: list[dict[str, Any]] = []
        valid_end = 0
        with open(file_path, "rb") as handle:
            while True:
                header = handle.read(LENGTH.size)
                if len(header) < LENGTH.size:
                    break
                (length,) = LENGTH.unpack(header)
                if length == 0 or length > MAX_RECORD_BYTES:
                    break
                body = handle.read(length)
                checksum = handle.read(CHECKSUM.size)
                if len(body) < length or len(checksum) < CHECKSUM.size:
                    break
                (expected,) = CHECKSUM.unpack(checksum)
                if zlib.crc32(body) & 0xFFFFFFFF != expected:
                    break
                try:
                    record = json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break
                if not isinstance(record, dict):
                    break
                records.append(record)
                valid_end = handle.tell()
        if valid_end < file_path.stat().st_size:
            with open(file_path, "r+b") as handle:
                handle.truncate(valid_end)
                handle.flush()
                os.fsync(handle.fileno())
        return records, valid_end
