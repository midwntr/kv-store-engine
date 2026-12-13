from __future__ import annotations

import io
import struct
import unittest

from kv_store.protocol import MAX_FRAME_BYTES, ProtocolError, encode_frame, read_frame


class ProtocolTests(unittest.TestCase):
    def test_roundtrip(self) -> None:
        payload = {"command": "SET", "key": "user:1", "value": "alice"}
        stream = io.BytesIO(encode_frame(payload))
        self.assertEqual(read_frame(stream), payload)

    def test_multiple_frames(self) -> None:
        stream = io.BytesIO(encode_frame({"n": 1}) + encode_frame({"n": 2}))
        self.assertEqual(read_frame(stream), {"n": 1})
        self.assertEqual(read_frame(stream), {"n": 2})
        self.assertIsNone(read_frame(stream))

    def test_clean_eof(self) -> None:
        self.assertIsNone(read_frame(io.BytesIO(b"")))

    def test_truncated_header(self) -> None:
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(b"\x00\x00"))

    def test_truncated_body(self) -> None:
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(struct.pack("!I", 10) + b"abc"))

    def test_zero_length(self) -> None:
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(struct.pack("!I", 0)))

    def test_oversized_length(self) -> None:
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(struct.pack("!I", MAX_FRAME_BYTES + 1)))

    def test_invalid_json(self) -> None:
        body = b"not json"
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(struct.pack("!I", len(body)) + body))

    def test_non_object_payload(self) -> None:
        body = b"[1, 2]"
        with self.assertRaises(ProtocolError):
            read_frame(io.BytesIO(struct.pack("!I", len(body)) + body))

    def test_encode_rejects_oversized_payload(self) -> None:
        with self.assertRaises(ProtocolError):
            encode_frame({"value": "x" * (MAX_FRAME_BYTES + 1)})


if __name__ == "__main__":
    unittest.main()
