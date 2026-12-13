# KV Store Engine

A distributed key-value store written against the Python standard library: a TCP server with a documented length-prefixed protocol, bounded in-memory storage with LRU eviction, expiration, a checksummed write-ahead log with configurable fsync and restart recovery, and static leader/follower replication with sequence numbers and reconnect catch-up.

## Problem

Show how a small networked data store works end to end without hiding the hard parts behind a framework or an external service:

- framing and validation of untrusted input on a socket
- concurrency-safe state shared by many client connections
- bounded memory under write pressure
- crash safety and replay from an append-only log
- sequence-numbered replication, including what happens when a follower disconnects

## Why

Each of those concerns has a concrete failure mode that can be tested: a malformed frame allocates gigabytes, two clients race on the same key, an unbounded map grows until the process dies, a torn log record poisons the next restart, a follower reconnects with stale state. This project keeps every mechanism visible and small enough to read.

## Architecture

```text
TCP clients
    |
    v
length-prefixed JSON frames (4-byte big-endian length + payload)
    |
    v
KVServer (one thread per connection, read-only mode for followers)
    |
    v
Engine  -- one lock per mutation -->  KVStore (dict + LRU order + expiry)
    |
    +--> WriteAheadLog (length + JSON + CRC32, fsync policy)
    |
    +--> ReplicationHub (monotonic sequence numbers + full history)
                    |
                    v
            replica stream over TCP
                    |
                    v
            Follower thread --> Engine.apply_replicated
                    |
                    v
            follower WAL + follower store

restart: WAL replay -> store contents and last sequence number
```

Every mutation is appended to the WAL and published to replicas while the engine lock is held, so WAL order, sequence numbers and the state machine stay consistent. Reads never block on the WAL.

The store is bounded by `max_entries` and optionally `max_bytes`; the least-recently-used key is evicted when a limit is crossed. Expiration is lazy: an expired key behaves as missing and is removed on access or during eviction. Evictions are written to the WAL as `DEL` records so followers converge.

## Protocol

One frame is a 4-byte big-endian unsigned length followed by exactly that many bytes of UTF-8 JSON. Frames are capped at 1 MiB. Connections may pipeline any number of frames.

Example, `SET user:1 alice`:

```text
00 00 00 30
{"command":"SET","key":"user:1","value":"alice"}
```

The payload is 48 bytes, hence `0x30` in the header. The response is a JSON object:

```text
00 00 00 20
{"id":1,"ok":true,"result":"OK"}
```

Requests may include an `id`, which is echoed in the response. Errors use `{"ok": false, "error": "..."}` on the same connection; protocol-level errors close the connection after the error frame.

| Command | Fields | Result |
| --- | --- | --- |
| `PING` | - | `"PONG"` |
| `GET` | `key` | value string or `null` |
| `SET` | `key`, `value`, optional `ttl` seconds | `"OK"` |
| `DEL` | `key` | `1` if removed, else `0` |
| `EXPIRE` | `key`, `seconds` | `1` if the key exists, else `0` |
| `TTL` | `key` | seconds left, `-1` without expiry, `-2` if missing |
| `REPLICA` | `since` sequence | stream of mutation records (internal) |

`TTL` and `EXPIRE` follow this project's own documented semantics; this is not a claim of compatibility with any other store beyond the commands implemented here.

## Quickstart

No third-party packages are required.

```bash
python3 -m unittest discover -s tests -v
python3 evals/run_evals.py
```

Run a server and talk to it:

```bash
python3 -m kv_store.cli serve --wal kv_store.wal --port 7379

python3 -m kv_store.cli client set greeting hello
python3 -m kv_store.cli client get greeting
python3 -m kv_store.cli client expire greeting 60
python3 -m kv_store.cli client ttl greeting
python3 -m kv_store.cli client del greeting
python3 -m kv_store.cli client ping
```

Durability is controlled with `--fsync always|interval|never` and `--fsync-interval` seconds. `always` fsyncs every record, `interval` fsyncs at most once per interval, `never` leaves it to the OS.

### Replication

Start a leader and a follower:

```bash
python3 -m kv_store.cli serve --port 7379 --wal leader.wal
python3 -m kv_store.cli serve --port 7380 --wal follower.wal \
    --role follower --replica-of 127.0.0.1:7379
```

Writes go to the leader. The follower applies the stream in sequence order, serves reads (`GET`, `TTL`, `PING`) and rejects writes with `read-only replica`. On disconnect it reconnects with the last applied sequence number and the leader replays the missing history before resuming the live stream.

### Benchmark

```bash
python3 -m kv_store.cli benchmark --clients 1,4,16 --ops 200 --durability never,always
```

## Results

Measured by `python3 evals/run_evals.py` on this machine; one run, in-process TCP server, 200 operations per client, half writes and half reads. Numbers vary between runs and machines.

```text
clients durability     ops  throughput/s    p50 ms    p95 ms errors
-------------------------------------------------------------------
      1      never     200        6414.4      0.15     0.184      0
      4      never     800        3586.0     1.006     1.968      0
     16      never    3200        3067.6     4.944    10.146      0
      1     always     200        6212.1     0.152     0.197      0
      4     always     800        3312.2     1.083     2.243      0
     16     always    3200        3046.4     3.327    10.449      0
```

All eval gates pass: basic commands, expiration, LRU eviction, restart recovery, malformed request rejection, follower catch-up after disconnect, concurrent clients, and benchmark completion. The unit suite has 35 tests.

## Limitations

- **Asynchronous replication, no consensus.** The leader acknowledges a write before followers apply it. A leader failure can lose recently acknowledged writes, and there is no quorum, election or automatic failover. A follower is not promoted automatically.
- **Static topology.** One leader and any number of followers, configured by address. The replication history is kept in memory and is never compacted, so a leader restart begins a new history.
- **Follower capacity.** Followers should have at least the leader's `max_entries`; evictions are replicated as `DEL`, but read-driven LRU order is local to each node.
- **Unbounded replica queues.** A follower that stops reading can grow the leader's per-replica queue; there is no backpressure or lag limit.
- **Single-process writers.** The store is thread-safe within one process, not multi-process safe. Run one server per WAL file.
- **Lazy expiration.** Expired keys may occupy memory until accessed or until eviction needs room.
- **No authentication or TLS.** The protocol assumes a trusted network.
- **No log compaction or snapshotting.** The WAL grows for the life of the deployment; restart replays it from the beginning.
- **Benchmark scope.** The benchmark is in-process over loopback with a small key space, so it measures protocol, locking and WAL overhead rather than network or disk behavior.

## License

MIT. See [LICENSE](LICENSE).
