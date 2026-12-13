"""TCP server implementing the length-prefixed command protocol."""

from __future__ import annotations

import queue
import socket
import threading
from typing import Any

from .engine import Engine
from .protocol import ProtocolError, encode_frame, read_frame

READ_COMMANDS = frozenset({"GET", "TTL", "PING"})
WRITE_COMMANDS = frozenset({"SET", "DEL", "EXPIRE"})


class KVServer:
    def __init__(
        self,
        engine: Engine,
        host: str = "127.0.0.1",
        port: int = 0,
        role: str = "leader",
    ) -> None:
        if role not in ("leader", "follower"):
            raise ValueError("role must be 'leader' or 'follower'")
        self.engine = engine
        self.host = host
        self.port = port
        self.role = role
        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> tuple[str, int]:
        return self.host, self.port

    def start(self) -> int:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(128)
        sock.settimeout(0.2)
        self._sock = sock
        self.host, self.port = sock.getsockname()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True, name="kv-server")
        self._thread.start()
        return self.port

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        conn.settimeout(None)
        reader = conn.makefile("rb")
        try:
            while not self._stop_event.is_set():
                message = read_frame(reader)
                if message is None:
                    break
                if str(message.get("command", "")).upper() == "REPLICA":
                    self._serve_replica(conn, message)
                    break
                conn.sendall(encode_frame(self._dispatch(message)))
        except (ProtocolError, OSError):
            try:
                conn.sendall(encode_frame({"ok": False, "error": "protocol error"}))
            except OSError:
                pass
        finally:
            try:
                reader.close()
            except OSError:
                pass
            conn.close()

    def _dispatch(self, message: dict[str, Any]) -> dict[str, Any]:
        command = str(message.get("command", "")).upper()
        request_id = message.get("id")
        response: dict[str, Any] = {"ok": True}
        if request_id is not None:
            response["id"] = request_id

        if command == "PING":
            response["result"] = "PONG"
            return response
        if command not in READ_COMMANDS | WRITE_COMMANDS:
            return {"ok": False, "id": request_id, "error": f"unknown command: {command}"}
        if self.role == "follower" and command in WRITE_COMMANDS:
            return {"ok": False, "id": request_id, "error": "read-only replica"}

        key = message.get("key")
        if not isinstance(key, str) or not key:
            return {"ok": False, "id": request_id, "error": "key must be a non-empty string"}

        if command == "GET":
            response["result"] = self.engine.get(key)
        elif command == "TTL":
            response["result"] = self.engine.ttl(key)
        elif command == "SET":
            value = message.get("value")
            if not isinstance(value, str):
                return {"ok": False, "id": request_id, "error": "value must be a string"}
            ttl = message.get("ttl")
            if ttl is not None and (not isinstance(ttl, (int, float)) or ttl < 0):
                return {"ok": False, "id": request_id, "error": "ttl must be a non-negative number"}
            self.engine.set(key, value, None if ttl is None else float(ttl))
            response["result"] = "OK"
        elif command == "DEL":
            response["result"] = 1 if self.engine.delete(key) else 0
        elif command == "EXPIRE":
            seconds = message.get("seconds")
            if not isinstance(seconds, (int, float)):
                return {"ok": False, "id": request_id, "error": "seconds must be a number"}
            response["result"] = 1 if self.engine.expire(key, float(seconds)) else 0
        return response

    def _serve_replica(self, conn: socket.socket, message: dict[str, Any]) -> None:
        since = message.get("since", 0)
        if not isinstance(since, int) or since < 0:
            since = 0
        target = self.engine.hub.register(since)
        try:
            conn.sendall(encode_frame({"ok": True, "result": {"streaming": True, "since": since}}))
            while not self._stop_event.is_set():
                try:
                    record = target.get(timeout=1.0)
                except queue.Empty:
                    conn.sendall(encode_frame({"heartbeat": True, "seq": self.engine.seq}))
                    continue
                conn.sendall(encode_frame({"record": record}))
        except OSError:
            pass
        finally:
            self.engine.hub.unregister(target)

    def stop(self) -> None:
        self._stop_event.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def serve_forever(self) -> None:
        if self._sock is None:
            self.start()
        assert self._thread is not None
        try:
            self._thread.join()
        except KeyboardInterrupt:
            self.stop()
