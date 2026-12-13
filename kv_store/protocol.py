"""Length-prefixed JSON framing shared by the server, client and replicas.

Wire format for one frame::

    +----------------+---------------------------+----------------+
    | 4-byte length  |  UTF-8 JSON payload        |  (no checksum) |
    |  big endian    |  exactly `length` bytes    |                |
    +----------------+---------------------------+----------------+

The length prefix is a big-endian unsigned 32-bit integer. Frames are capped
at ``MAX_FRAME_BYTES`` so a bad peer cannot force unbounded allocation.
"""

from __future__ import annotations

import json
import struct
from typing import Any, BinaryIO

HEADER = struct.Struct("!I")
MAX_FRAME_BYTES = 1 << 20


class ProtocolError(Exception):
    """Raised when a peer sends a frame that cannot be decoded safely."""


def encode_frame(payload: dict[str, Any]) -> bytes:
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if not body:
        raise ProtocolError("empty frame")
    if len(body) > MAX_FRAME_BYTES:
        raise ProtocolError("frame exceeds maximum size")
    return HEADER.pack(len(body)) + body


def send_frame(sock: Any, payload: dict[str, Any]) -> None:
    sock.sendall(encode_frame(payload))


def read_frame(reader: BinaryIO) -> dict[str, Any] | None:
    """Read one frame.

    Returns ``None`` on a clean end of stream. Raises :class:`ProtocolError`
    for a truncated frame, an oversized length, invalid JSON or a payload that
    is not a JSON object.
    """

    header = _read_exact(reader, HEADER.size)
    if header is None:
        return None
    (length,) = HEADER.unpack(header)
    if length == 0 or length > MAX_FRAME_BYTES:
        raise ProtocolError(f"invalid frame length: {length}")
    body = _read_exact(reader, length)
    if body is None:
        raise ProtocolError("truncated frame")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("frame payload is not valid UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise ProtocolError("frame payload must be a JSON object")
    return payload


def _read_exact(reader: BinaryIO, size: int) -> bytes | None:
    data = b""
    while len(data) < size:
        chunk = reader.read(size - len(data))
        if not chunk:
            if not data:
                return None
            raise ProtocolError("truncated frame")
        data += chunk
    return data
