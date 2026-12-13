"""Command line entry points: serve, client and benchmark."""

from __future__ import annotations

import argparse
import sys

from .benchmark import format_results, run_matrix
from .client import KVClient, KVError
from .engine import Engine
from .replication import Follower
from .server import KVServer


def _serve(args: argparse.Namespace) -> None:
    engine = Engine.open(
        args.wal,
        max_entries=args.max_entries,
        fsync=args.fsync,
        fsync_interval=args.fsync_interval,
    )
    follower = None
    if args.role == "follower":
        if not args.replica_of:
            raise SystemExit("--replica-of host:port is required for a follower")
        host, _, port = args.replica_of.rpartition(":")
        follower = Follower(engine, host or "127.0.0.1", int(port))
        follower.start()
    server = KVServer(engine, args.host, args.port, role=args.role)
    server.start()
    print(f"kv-store {args.role} listening on {server.host}:{server.port} (wal={args.wal})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        if follower is not None:
            follower.stop()
        engine.close()


def _client(args: argparse.Namespace) -> int:
    try:
        with KVClient(args.host, args.port) as client:
            if args.action == "ping":
                print(client.ping())
            elif args.action == "get":
                print(client.get(args.key))
            elif args.action == "set":
                print(client.set(args.key, args.value, ttl=args.ttl))
            elif args.action == "del":
                print(client.delete(args.key))
            elif args.action == "expire":
                print(client.expire(args.key, args.seconds))
            elif args.action == "ttl":
                print(client.ttl(args.key))
    except (OSError, KVError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


def _benchmark(args: argparse.Namespace) -> None:
    client_counts = tuple(int(value) for value in args.clients.split(",") if value)
    durability_modes = tuple(value for value in args.durability.split(",") if value)
    results = run_matrix(client_counts, args.ops, durability_modes)
    print(format_results(results))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="kv_store", description="Distributed key-value store")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve = subparsers.add_parser("serve", help="run a TCP server")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=7379)
    serve.add_argument("--wal", default="kv_store.wal")
    serve.add_argument("--max-entries", type=int, default=10_000)
    serve.add_argument("--fsync", choices=("always", "interval", "never"), default="always")
    serve.add_argument("--fsync-interval", type=float, default=1.0)
    serve.add_argument("--role", choices=("leader", "follower"), default="leader")
    serve.add_argument("--replica-of", help="leader host:port (follower role)")

    client = subparsers.add_parser("client", help="send one command")
    client.add_argument("--host", default="127.0.0.1")
    client.add_argument("--port", type=int, default=7379)
    actions = client.add_subparsers(dest="action", required=True)
    actions.add_parser("ping")
    get = actions.add_parser("get")
    get.add_argument("key")
    set_parser = actions.add_parser("set")
    set_parser.add_argument("key")
    set_parser.add_argument("value")
    set_parser.add_argument("--ttl", type=float)
    delete = actions.add_parser("del")
    delete.add_argument("key")
    expire = actions.add_parser("expire")
    expire.add_argument("key")
    expire.add_argument("seconds", type=float)
    ttl = actions.add_parser("ttl")
    ttl.add_argument("key")

    bench = subparsers.add_parser("benchmark", help="run the in-process benchmark")
    bench.add_argument("--clients", default="1,4,16")
    bench.add_argument("--ops", type=int, default=500, help="operations per client")
    bench.add_argument("--durability", default="never,always")

    args = parser.parse_args(argv)
    if args.command == "serve":
        _serve(args)
        return 0
    if args.command == "client":
        return _client(args)
    _benchmark(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
