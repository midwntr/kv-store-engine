"""In-process TCP benchmark: throughput and p50/p95 latency."""

from __future__ import annotations

import statistics
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from .client import KVClient
from .engine import Engine
from .server import KVServer
from .store import KVStore
from .wal import WriteAheadLog


def _percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1)))))
    return ordered[index]


def run_once(
    clients: int,
    ops_per_client: int,
    durability: str = "never",
    max_entries: int = 100_000,
    key_space: int = 256,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as directory:
        wal = WriteAheadLog(Path(directory) / "bench.wal", fsync=durability)
        engine = Engine(store=KVStore(max_entries=max_entries), wal=wal)
        server = KVServer(engine)
        port = server.start()

        start = threading.Event()
        latencies: list[list[float]] = [[] for _ in range(clients)]
        errors: list[str] = []

        def worker(index: int) -> None:
            try:
                with KVClient("127.0.0.1", port) as client:
                    start.wait()
                    for step in range(ops_per_client):
                        key = f"k{(index * ops_per_client + step) % key_space}"
                        began = time.perf_counter()
                        if step % 2 == 0:
                            client.set(key, "value-" + key)
                        else:
                            client.get(key)
                        latencies[index].append((time.perf_counter() - began) * 1000)
            except Exception as exc:  # noqa: BLE001 - report any client failure
                errors.append(f"{type(exc).__name__}: {exc}")

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(clients)]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        began = time.perf_counter()
        start.set()
        for thread in threads:
            thread.join()
        elapsed = time.perf_counter() - began

        server.stop()
        engine.close()

        flat = [value for batch in latencies for value in batch]
        total = clients * ops_per_client
        return {
            "clients": clients,
            "durability": durability,
            "ops": total,
            "completed": len(flat),
            "errors": len(errors),
            "elapsed_s": round(elapsed, 4),
            "throughput_ops_s": round(len(flat) / elapsed, 1) if elapsed else 0.0,
            "p50_ms": round(statistics.median(flat), 3) if flat else 0.0,
            "p95_ms": round(_percentile(flat, 0.95), 3),
        }


def run_matrix(
    client_counts: tuple[int, ...] = (1, 4, 16),
    ops_per_client: int = 500,
    durability_modes: tuple[str, ...] = ("never", "always"),
) -> list[dict[str, Any]]:
    results = []
    for durability in durability_modes:
        for clients in client_counts:
            results.append(run_once(clients, ops_per_client, durability=durability))
    return results


def format_results(results: list[dict[str, Any]]) -> str:
    header = f"{'clients':>7} {'durability':>10} {'ops':>7} {'throughput/s':>13} {'p50 ms':>9} {'p95 ms':>9} {'errors':>6}"
    lines = [header, "-" * len(header)]
    for row in results:
        lines.append(
            f"{row['clients']:>7} {row['durability']:>10} {row['ops']:>7} "
            f"{row['throughput_ops_s']:>13} {row['p50_ms']:>9} {row['p95_ms']:>9} {row['errors']:>6}"
        )
    return "\n".join(lines)
