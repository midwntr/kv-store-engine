from __future__ import annotations

import socket
import struct
import tempfile
import threading
import unittest
from pathlib import Path

from kv_store.client import KVClient, KVError
from kv_store.engine import Engine
from kv_store.protocol import MAX_FRAME_BYTES, read_frame
from kv_store.server import KVServer


class ServerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = Engine.open(Path(self.tmp.name) / "server.wal", fsync="never")
        self.server = KVServer(self.engine)
        self.port = self.server.start()

    def tearDown(self) -> None:
        self.server.stop()
        self.engine.close()
        self.tmp.cleanup()

    def test_basic_commands(self) -> None:
        with KVClient(port=self.port) as client:
            self.assertEqual(client.ping(), "PONG")
            self.assertEqual(client.set("a", "1"), "OK")
            self.assertEqual(client.get("a"), "1")
            self.assertEqual(client.expire("a", 30), 1)
            self.assertGreater(client.ttl("a"), 0)
            self.assertEqual(client.delete("a"), 1)
            self.assertEqual(client.delete("a"), 0)
            self.assertIsNone(client.get("a"))

    def test_set_with_ttl(self) -> None:
        with KVClient(port=self.port) as client:
            client.set("a", "1", ttl=30)
            self.assertGreater(client.ttl("a"), 0)

    def test_unknown_command(self) -> None:
        with KVClient(port=self.port) as client:
            with self.assertRaises(KVError):
                client.call("NOPE")

    def test_missing_value_rejected(self) -> None:
        with KVClient(port=self.port) as client:
            with self.assertRaises(KVError):
                client.call("SET", key="a")

    def test_concurrent_clients(self) -> None:
        errors: list[str] = []

        def worker(index: int) -> None:
            try:
                with KVClient(port=self.port) as client:
                    for step in range(25):
                        key = f"k:{index}:{step}"
                        client.set(key, str(step))
                        if client.get(key) != str(step):
                            errors.append(f"mismatch for {key}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{type(exc).__name__}: {exc}")

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])

    def test_malformed_json_gets_error_and_close(self) -> None:
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as sock:
            reader = sock.makefile("rb")
            body = b"not-json"
            sock.sendall(struct.pack("!I", len(body)) + body)
            response = read_frame(reader)
            self.assertFalse(response["ok"])
            self.assertIsNone(read_frame(reader))

    def test_oversized_frame_rejected(self) -> None:
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as sock:
            sock.sendall(struct.pack("!I", MAX_FRAME_BYTES + 1))
            response = read_frame(sock.makefile("rb"))
            self.assertFalse(response["ok"])

    def test_follower_rejects_writes(self) -> None:
        follower_engine = Engine.open(Path(self.tmp.name) / "follower.wal", fsync="never")
        follower_server = KVServer(follower_engine, port=0, role="follower")
        port = follower_server.start()
        try:
            with KVClient(port=port) as client:
                with self.assertRaises(KVError):
                    client.set("a", "1")
                self.assertIsNone(client.get("a"))
                self.assertEqual(client.ping(), "PONG")
        finally:
            follower_server.stop()
            follower_engine.close()


if __name__ == "__main__":
    unittest.main()
