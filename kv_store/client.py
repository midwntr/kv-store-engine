"""Synchronous client for the length-prefixed TCP protocol."""

from __future__ import annotations

import socket
from typing import Any

from .protocol import ProtocolError, encode_frame, read_frame


class KVError(Exception):
    """Raised when the server answers with ``ok: false``."""


class KVClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 7379, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile("rb")
        self._next_id = 0

    def __enter__(self) -> "KVClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()

    def call(self, command: str, **fields: Any) -> Any:
        self._next_id += 1
        payload = {"command": command.upper(), "id": self._next_id, **fields}
        self.sock.sendall(encode_frame(payload))
        try:
            response = read_frame(self.reader)
        except ProtocolError as exc:
            raise KVError(str(exc)) from exc
        if response is None:
            raise KVError("connection closed by server")
        if not response.get("ok"):
            raise KVError(str(response.get("error", "unknown error")))
        return response.get("result")

    def ping(self) -> str:
        return self.call("PING")

    def get(self, key: str) -> str | None:
        return self.call("GET", key=key)

    def set(self, key: str, value: str, ttl: float | None = None) -> str:
        fields: dict[str, Any] = {"key": key, "value": value}
        if ttl is not None:
            fields["ttl"] = ttl
        return self.call("SET", **fields)

    def delete(self, key: str) -> int:
        return self.call("DEL", key=key)

    def expire(self, key: str, seconds: float) -> int:
        return self.call("EXPIRE", key=key, seconds=seconds)

    def ttl(self, key: str) -> int:
        return self.call("TTL", key=key)
