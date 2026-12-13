from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from kv_store.engine import Engine
from kv_store.wal import WriteAheadLog


class WALTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "test.wal"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _records(self) -> list[dict]:
        records = [
            {"seq": 1, "op": "SET", "key": "a", "value": "1", "expires_at": None},
            {"seq": 2, "op": "SET", "key": "b", "value": "2", "expires_at": None},
        ]
        return records

    def test_append_and_read(self) -> None:
        wal = WriteAheadLog(self.path, fsync="never")
        for record in self._records():
            wal.append(record)
        wal.close()
        records, valid = WriteAheadLog.read_records(self.path)
        self.assertEqual(records, self._records())
        self.assertEqual(valid, self.path.stat().st_size)

    def test_reopen_appends(self) -> None:
        first = WriteAheadLog(self.path, fsync="never")
        first.append({"seq": 1, "op": "DEL", "key": "a"})
        first.close()
        second = WriteAheadLog(self.path, fsync="never")
        second.append({"seq": 2, "op": "DEL", "key": "b"})
        second.close()
        records, _ = WriteAheadLog.read_records(self.path)
        self.assertEqual([record["seq"] for record in records], [1, 2])

    def test_fsync_modes(self) -> None:
        for mode in ("never", "always", "interval"):
            path = Path(self.tmp.name) / f"{mode}.wal"
            wal = WriteAheadLog(path, fsync=mode, fsync_interval=0.0)
            wal.append({"seq": 1, "op": "DEL", "key": mode})
            wal.close()
            records, _ = WriteAheadLog.read_records(path)
            self.assertEqual(records[0]["key"], mode)

    def test_corrupt_checksum_truncates_tail(self) -> None:
        wal = WriteAheadLog(self.path, fsync="never")
        for record in self._records():
            wal.append(record)
        wal.close()
        data = bytearray(self.path.read_bytes())
        data[-1] ^= 0xFF
        self.path.write_bytes(data)
        records, valid = WriteAheadLog.read_records(self.path)
        self.assertEqual(records, self._records()[:1])
        self.assertEqual(self.path.stat().st_size, valid)

    def test_truncated_tail_recovers_prefix(self) -> None:
        wal = WriteAheadLog(self.path, fsync="never")
        for record in self._records():
            wal.append(record)
        wal.close()
        data = self.path.read_bytes()
        self.path.write_bytes(data[:-3])
        records, valid = WriteAheadLog.read_records(self.path)
        self.assertEqual(records, self._records()[:1])
        self.assertEqual(self.path.stat().st_size, valid)

    def test_engine_restart_recovery(self) -> None:
        engine = Engine.open(self.path, fsync="never")
        engine.set("a", "1")
        engine.set("b", "2", ttl=60)
        engine.set("c", "3", ttl=0.01)
        last_seq = engine.seq
        engine.close()
        time.sleep(0.02)

        recovered = Engine.open(self.path, fsync="never")
        try:
            self.assertEqual(recovered.get("a"), "1")
            self.assertEqual(recovered.get("b"), "2")
            self.assertIsNone(recovered.get("c"))
            self.assertEqual(recovered.seq, last_seq)
        finally:
            recovered.close()


if __name__ == "__main__":
    unittest.main()
