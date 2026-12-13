from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from kv_store.engine import Engine
from kv_store.replication import Follower
from kv_store.server import KVServer


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.01) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


class ReplicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.leader = Engine.open(root / "leader.wal", fsync="never")
        self.follower_engine = Engine.open(root / "follower.wal", fsync="never")
        self.server = KVServer(self.leader)
        self.port = self.server.start()
        self.follower = Follower(self.follower_engine, "127.0.0.1", self.port)
        self.follower.start()

    def tearDown(self) -> None:
        self.follower.stop()
        self.follower.join(timeout=3)
        self.server.stop()
        self.leader.close()
        self.follower_engine.close()
        self.tmp.cleanup()

    def test_follower_catches_up(self) -> None:
        self.leader.set("a", "1")
        self.leader.set("b", "2")
        wait_until(lambda: self.follower.last_seq == self.leader.seq)
        self.assertEqual(self.follower_engine.get("a"), "1")
        self.assertEqual(self.follower_engine.get("b"), "2")

    def test_follower_catches_up_after_disconnect(self) -> None:
        self.leader.set("a", "1")
        wait_until(lambda: self.follower.last_seq == self.leader.seq)

        self.follower.stop()
        self.follower.join(timeout=3)
        self.leader.set("b", "2")
        self.leader.set("c", "3")
        self.leader.delete("a")

        resumed = Follower(self.follower_engine, "127.0.0.1", self.port)
        resumed.start()
        try:
            wait_until(lambda: resumed.last_seq == self.leader.seq)
        finally:
            resumed.stop()
            resumed.join(timeout=3)

        self.assertIsNone(self.follower_engine.get("a"))
        self.assertEqual(self.follower_engine.get("b"), "2")
        self.assertEqual(self.follower_engine.get("c"), "3")

    def test_follower_state_survives_restart(self) -> None:
        self.leader.set("a", "1")
        wait_until(lambda: self.follower.last_seq == self.leader.seq)
        self.follower.stop()
        self.follower.join(timeout=3)
        path = self.follower_engine.wal.path
        self.follower_engine.close()
        recovered = Engine.open(path, fsync="never")
        try:
            self.assertEqual(recovered.get("a"), "1")
        finally:
            recovered.close()


if __name__ == "__main__":
    unittest.main()
