from __future__ import annotations

import unittest

from kv_store.store import KVStore


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.store = KVStore(max_entries=10, clock=self.clock)

    def test_set_get_delete(self) -> None:
        self.store.set("a", "1")
        self.assertEqual(self.store.get("a"), "1")
        self.assertTrue(self.store.delete("a"))
        self.assertIsNone(self.store.get("a"))
        self.assertFalse(self.store.delete("a"))

    def test_expiration(self) -> None:
        self.store.set("a", "1", expires_at=self.clock.now + 5)
        self.assertEqual(self.store.ttl("a"), 5)
        self.clock.now += 6
        self.assertIsNone(self.store.get("a"))
        self.assertEqual(self.store.ttl("a"), -2)
        self.assertEqual(len(self.store), 0)

    def test_ttl_without_expiry(self) -> None:
        self.store.set("a", "1")
        self.assertEqual(self.store.ttl("a"), -1)
        self.assertEqual(self.store.ttl("missing"), -2)

    def test_lru_eviction(self) -> None:
        store = KVStore(max_entries=2, clock=self.clock)
        store.set("a", "1")
        store.set("b", "2")
        store.get("a")
        evicted = store.set("c", "3")
        self.assertEqual(evicted, ["b"])
        self.assertIsNone(store.get("b"))
        self.assertEqual(store.get("a"), "1")
        self.assertEqual(store.get("c"), "3")
        self.assertEqual(len(store), 2)

    def test_byte_limit_eviction(self) -> None:
        store = KVStore(max_entries=100, max_bytes=10, clock=self.clock)
        store.set("a", "1234")
        store.set("b", "5678")
        evicted = store.set("c", "9")
        self.assertEqual(evicted, ["a"])
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.get("b"), "5678")

    def test_set_expiry(self) -> None:
        self.store.set("a", "1")
        self.assertTrue(self.store.set_expiry("a", self.clock.now + 10))
        self.assertEqual(self.store.ttl("a"), 10)
        self.assertFalse(self.store.set_expiry("missing", self.clock.now + 10))

    def test_snapshot_hides_expired(self) -> None:
        self.store.set("a", "1")
        self.store.set("b", "2", expires_at=self.clock.now + 1)
        self.clock.now += 2
        self.assertEqual(self.store.snapshot(), {"a": "1"})

    def test_expired_entries_are_purged_under_pressure(self) -> None:
        store = KVStore(max_entries=1, clock=self.clock)
        store.set("old", "1", expires_at=self.clock.now + 1)
        self.clock.now += 2
        evicted = store.set("new", "2")
        self.assertEqual(evicted, ["old"])
        self.assertEqual(store.get("new"), "2")


if __name__ == "__main__":
    unittest.main()
