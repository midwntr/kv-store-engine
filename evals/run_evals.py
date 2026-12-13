"""Acceptance checks and benchmark for kv-store-engine.

Exits non-zero when any correctness gate fails. Benchmark numbers are printed
as measured, never asserted against fixed thresholds.
"""

from __future__ import annotations

import socket
import struct
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from kv_store.benchmark import format_results, run_matrix  # noqa: E402
from kv_store.client import KVClient  # noqa: E402
from kv_store.engine import Engine  # noqa: E402
from kv_store.protocol import read_frame  # noqa: E402
from kv_store.replication import Follower  # noqa: E402
from kv_store.server import KVServer  # noqa: E402
from kv_store.store import KVStore  # noqa: E402


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.01) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def basic_commands(tmp: Path) -> dict:
    engine = Engine.open(tmp / "basic.wal", fsync="never")
    server = KVServer(engine)
    port = server.start()
    try:
        with KVClient(port=port) as client:
            ping = client.ping()
            client.set("user:1", "alice")
            value = client.get("user:1")
            client.expire("user:1", 30)
            ttl = client.ttl("user:1")
            deleted = client.delete("user:1")
            missing = client.get("user:1")
        return {
            "ping": ping,
            "value": value,
            "ttl_positive": ttl > 0,
            "deleted": deleted,
            "missing": missing,
        }
    finally:
        server.stop()
        engine.close()


def expiration(tmp: Path) -> dict:
    engine = Engine.open(tmp / "expire.wal", fsync="never")
    server = KVServer(engine)
    port = server.start()
    try:
        with KVClient(port=port) as client:
            client.set("short", "lived", ttl=0.05)
            present = client.get("short")
            time.sleep(0.1)
            after = client.get("short")
            ttl = client.ttl("short")
        return {"present": present, "after": after, "ttl": ttl}
    finally:
        server.stop()
        engine.close()


def eviction() -> dict:
    store = KVStore(max_entries=2)
    store.set("a", "1")
    store.set("b", "2")
    store.get("a")
    evicted = store.set("c", "3")
    return {
        "evicted": evicted,
        "b_missing": store.get("b") is None,
        "a_present": store.get("a") == "1",
        "size": len(store),
    }


def restart_recovery(tmp: Path) -> dict:
    path = tmp / "restart.wal"
    engine = Engine.open(path, fsync="never")
    engine.set("a", "1")
    engine.set("b", "2")
    seq = engine.seq
    engine.close()
    recovered = Engine.open(path, fsync="never")
    try:
        return {
            "a": recovered.get("a"),
            "b": recovered.get("b"),
            "seq_matches": recovered.seq == seq,
        }
    finally:
        recovered.close()


def malformed_request(tmp: Path) -> dict:
    engine = Engine.open(tmp / "malformed.wal", fsync="never")
    server = KVServer(engine)
    port = server.start()
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2) as sock:
            reader = sock.makefile("rb")
            body = b"not-json"
            sock.sendall(struct.pack("!I", len(body)) + body)
            response = read_frame(reader)
        return {"rejected": response is not None and response.get("ok") is False}
    finally:
        server.stop()
        engine.close()


def follower_catch_up(tmp: Path) -> dict:
    leader = Engine.open(tmp / "leader.wal", fsync="never")
    follower_engine = Engine.open(tmp / "follower.wal", fsync="never")
    server = KVServer(leader)
    port = server.start()
    follower = Follower(follower_engine, "127.0.0.1", port)
    follower.start()
    try:
        leader.set("a", "1")
        caught_up = wait_until(lambda: follower.last_seq == leader.seq)
        follower.stop()
        follower.join(timeout=3)
        leader.set("b", "2")
        leader.set("c", "3")
        resumed = Follower(follower_engine, "127.0.0.1", port)
        resumed.start()
        try:
            resumed_ok = wait_until(lambda: resumed.last_seq == leader.seq)
        finally:
            resumed.stop()
            resumed.join(timeout=3)
        return {
            "caught_up": caught_up,
            "resumed": resumed_ok,
            "a": follower_engine.get("a"),
            "b": follower_engine.get("b"),
            "c": follower_engine.get("c"),
        }
    finally:
        follower.stop()
        follower.join(timeout=3)
        server.stop()
        leader.close()
        follower_engine.close()


def concurrent_clients(tmp: Path) -> dict:
    engine = Engine.open(tmp / "concurrent.wal", fsync="never")
    server = KVServer(engine)
    port = server.start()
    errors: list[str] = []

    def worker(index: int) -> None:
        try:
            with KVClient(port=port) as client:
                for step in range(25):
                    key = f"k:{index}:{step}"
                    client.set(key, str(step))
                    if client.get(key) != str(step):
                        errors.append(f"mismatch {key}")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    try:
        return {"errors": len(errors), "keys": len(engine.store)}
    finally:
        server.stop()
        engine.close()


def main() -> int:
    results = {}
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        results["basic commands"] = basic_commands(tmp)
        results["expiration"] = expiration(tmp)
        results["eviction"] = eviction()
        results["restart recovery"] = restart_recovery(tmp)
        results["malformed request"] = malformed_request(tmp)
        results["follower catch-up"] = follower_catch_up(tmp)
        results["concurrent clients"] = concurrent_clients(tmp)

    for name, value in results.items():
        print(f"{name}: {value}")

    benchmarks = run_matrix(
        client_counts=(1, 4, 16),
        ops_per_client=200,
        durability_modes=("never", "always"),
    )
    print("\nbenchmark (in-process TCP, 200 ops per client):")
    print(format_results(benchmarks))

    checks = {
        "ping responds": results["basic commands"]["ping"] == "PONG",
        "set/get works": results["basic commands"]["value"] == "alice",
        "expire sets ttl": results["basic commands"]["ttl_positive"],
        "delete works": results["basic commands"]["deleted"] == 1
        and results["basic commands"]["missing"] is None,
        "ttl expires key": results["expiration"]["present"] == "lived"
        and results["expiration"]["after"] is None
        and results["expiration"]["ttl"] == -2,
        "lru eviction": results["eviction"]["evicted"] == ["b"]
        and results["eviction"]["b_missing"]
        and results["eviction"]["a_present"]
        and results["eviction"]["size"] == 2,
        "restart recovery": results["restart recovery"]["a"] == "1"
        and results["restart recovery"]["b"] == "2"
        and results["restart recovery"]["seq_matches"],
        "malformed rejected": results["malformed request"]["rejected"],
        "follower catch-up": results["follower catch-up"]["caught_up"]
        and results["follower catch-up"]["resumed"]
        and results["follower catch-up"]["a"] == "1"
        and results["follower catch-up"]["b"] == "2"
        and results["follower catch-up"]["c"] == "3",
        "concurrent clients": results["concurrent clients"]["errors"] == 0
        and results["concurrent clients"]["keys"] == 200,
        "benchmark completed": all(
            row["completed"] == row["ops"] and row["errors"] == 0 for row in benchmarks
        ),
    }

    print()
    for name, ok in checks.items():
        print(f"{'PASS' if ok else 'FAIL'} {name}")
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
