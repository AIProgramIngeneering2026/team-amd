"""Scripted HTTP/1.1 upstream for HAPI integration tests."""
import socket
import threading
import time
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import MappingProxyType
from typing import Mapping, Optional, Sequence, Tuple
from urllib.parse import parse_qs, urlsplit


_GATE_TIMEOUT = 15.0
_SOCKET_TIMEOUT = 5.0
_SHUTDOWN_TIMEOUT = 5.0


@dataclass(frozen=True)
class HapiFakeReply:
    status: int
    headers: Mapping[str, str]
    body: bytes = b""
    chunks: Optional[Tuple[bytes, ...]] = None
    before_headers: Optional[threading.Event] = None
    between_chunks: Optional[threading.Event] = None
    chunk_gates: Optional[Tuple[Optional[threading.Event], ...]] = None

    def __post_init__(self):
        object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))
        if self.chunks is not None and (self.body or any(not chunk for chunk in self.chunks)):
            raise ValueError("Supply either a body or a tuple of nonempty chunks")
        if self.chunk_gates is not None and (
            self.chunks is None
            or self.between_chunks is not None
            or len(self.chunk_gates) != max(0, len(self.chunks) - 1)
        ):
            raise ValueError("Supply one chunk gate per gap, or a shared between_chunks gate")


@dataclass(frozen=True)
class HapiFakeRequest:
    method: str
    path: str
    query: Mapping[str, Tuple[str, ...]]
    headers: Mapping[str, str]


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def __getattr__(self, name):
        # BaseHTTPRequestHandler dispatches valid HTTP requests as do_<METHOD>.
        if name.startswith("do_"):
            return self._respond
        raise AttributeError(name)

    def _respond(self):
        target = urlsplit(self.path)
        request = HapiFakeRequest(
            self.command,
            target.path,
            MappingProxyType({
                key: tuple(values)
                for key, values in parse_qs(target.query, keep_blank_values=True).items()
            }),
            MappingProxyType({key.lower(): value for key, value in self.headers.items()}),
        )
        fake = self.server.fake
        reply = fake._take_reply(request)
        self.close_connection = True
        if not fake._ready(reply.before_headers):
            return

        header_names = {key.lower() for key in reply.headers}
        chunked = reply.chunks is not None and "content-length" not in header_names
        try:
            self.send_response(reply.status)
            for key, value in reply.headers.items():
                self.send_header(key, value)
            if "connection" not in header_names:
                self.send_header("Connection", "close")
            if chunked and "transfer-encoding" not in header_names:
                self.send_header("Transfer-Encoding", "chunked")
            elif not {"content-length", "transfer-encoding"} & header_names:
                self.send_header("Content-Length", str(len(reply.body)))
            self.end_headers()
            self.close_connection = True
            if self.command == "HEAD":
                return
            if reply.chunks is None:
                self.wfile.write(reply.body)
                return
            for index, chunk in enumerate(reply.chunks):
                if index:
                    gate = (reply.between_chunks if reply.chunk_gates is None
                            else reply.chunk_gates[index - 1])
                    if not fake._ready(gate):
                        return
                if chunked:
                    self.wfile.write(f"{len(chunk):x}\r\n".encode("ascii") + chunk + b"\r\n")
                else:
                    self.wfile.write(chunk)
                self.wfile.flush()
            if chunked:
                self.wfile.write(b"0\r\n\r\n")
        except (ConnectionError, TimeoutError, socket.timeout):
            # The client can disconnect on purpose in deadline and teardown tests.
            pass


class _Server(ThreadingHTTPServer):
    timeout = 0.05
    allow_reuse_address = False

    def __init__(self, fake):
        self.fake = fake
        self.workers = {}
        super().__init__(("127.0.0.1", 0), _Handler)
        self.socket.settimeout(self.timeout)

    def process_request(self, request, client_address):
        request.settimeout(_SOCKET_TIMEOUT)
        self.workers = {
            thread: connection for thread, connection in self.workers.items() if thread.is_alive()
        }
        worker = threading.Thread(
            target=self.process_request_thread, args=(request, client_address),
            name="hapi-fake-request", daemon=False,
        )
        self.workers[worker] = request
        worker.start()

    def close_clients(self, deadline):
        # Called after the accept loop has stopped and cannot register a new worker.
        for request in self.workers.values():
            try:
                request.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass  # The handler may already have closed this socket.
        for worker in self.workers:
            worker.join(max(0.0, deadline - time.monotonic()))
        if any(worker.is_alive() for worker in self.workers):
            raise RuntimeError("HAPI fake request handlers did not stop")
        self.workers.clear()


class HapiFake:
    """Consume one reply per GET /hapi/data, in the order requests are logged."""

    def __init__(self, replies: Sequence[HapiFakeReply]) -> None:
        self._replies = deque(replies)
        self._gates = [
            gate for reply in self._replies
            for gate in (reply.before_headers, reply.between_chunks, *(reply.chunk_gates or ()))
            if gate is not None
        ]
        self._history = []
        self._changed = threading.Condition()
        self._stopping = threading.Event()
        self._server = None

    def __enter__(self) -> "HapiFake":
        if self._server is not None:
            raise RuntimeError("Create a new HAPI fake for each context")
        server = _Server(self)
        self._server = server
        self._thread = threading.Thread(
            target=self._serve, args=(server,), name="hapi-fake-server", daemon=False,
        )
        try:
            self._thread.start()
        except BaseException:
            server.server_close()
            raise
        return self

    def _serve(self, server):
        while not self._stopping.is_set():
            server.handle_request()

    def __exit__(self, exc_type, exc, tb) -> None:
        deadline = time.monotonic() + _SHUTDOWN_TIMEOUT
        with self._changed:
            self._stopping.set()
            self._changed.notify_all()
        for gate in self._gates:
            gate.set()
        self._thread.join(max(0.0, deadline - time.monotonic()))
        self._server.server_close()
        if self._thread.is_alive():
            raise RuntimeError("HAPI fake accept loop did not stop")
        self._server.close_clients(deadline)

    @property
    def base_url(self) -> str:
        if self._server is None or self._stopping.is_set():
            raise RuntimeError("Start HapiFake in a with block before using its URL")
        return f"http://127.0.0.1:{self._server.server_port}/hapi"

    @property
    def requests(self) -> Tuple[HapiFakeRequest, ...]:
        with self._changed:
            return tuple(self._history)

    def wait_for_requests(self, count: int, *, timeout: float = 5.0) -> bool:
        with self._changed:
            self._changed.wait_for(
                lambda: len(self._history) >= count or self._stopping.is_set(), timeout
            )
            return len(self._history) >= count

    def _take_reply(self, request):
        with self._changed:
            self._history.append(request)
            if request.method == "GET" and request.path == "/hapi/data" and self._replies:
                reply = self._replies.popleft()
            else:
                reply = HapiFakeReply(500, {"Content-Type": "text/plain"}, b"Unexpected HAPI request")
            self._changed.notify_all()
            return reply

    def _ready(self, gate):
        return (gate is None or gate.wait(_GATE_TIMEOUT)) and not self._stopping.is_set()
