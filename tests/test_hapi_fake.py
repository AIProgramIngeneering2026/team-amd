import http.client
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.parse import urlsplit

from tests.hapi_fake import HapiFake, HapiFakeReply


@contextmanager
def connect(fake):
    url = urlsplit(fake.base_url)
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=5)
    try:
        yield connection
    finally:
        connection.close()


def exchange(fake, target):
    with connect(fake) as connection:
        connection.request("GET", target)
        with connection.getresponse() as response:
            return response.status, response.getheader("Retry-After"), response.read()


class TestHapiFake(unittest.TestCase):
    def test_fifo_records_request_before_blocking_headers_and_keeps_serving(self):
        gate = threading.Event()
        replies = (
            HapiFakeReply(503, {"Retry-After": "2"}, b"busy", before_headers=gate),
            HapiFakeReply(200, {}, b"success"),
        )
        with HapiFake(replies) as fake, ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(exchange, fake, "/hapi/data?x=1&x=2&empty=")
            try:
                self.assertTrue(fake.wait_for_requests(1))
                first_snapshot = fake.requests
                self.assertEqual(dict(first_snapshot[0].query), {"x": ("1", "2"), "empty": ("",)})
                self.assertEqual(exchange(fake, "/wrong"), (500, None, b"Unexpected HAPI request"))
                self.assertEqual(exchange(fake, "/hapi/data"), (200, None, b"success"))
                self.assertFalse(pending.done(), "No headers should be sent until the gate opens")
            finally:
                gate.set()
            self.assertEqual(pending.result(timeout=5), (503, "2", b"busy"))
            self.assertEqual(exchange(fake, "/hapi/data"), (500, None, b"Unexpected HAPI request"))
            self.assertEqual([r.path for r in fake.requests],
                             ["/hapi/data", "/wrong", "/hapi/data", "/hapi/data"])
            self.assertEqual(len(first_snapshot), 1)
            self.assertFalse(fake.wait_for_requests(5, timeout=0))

    def test_each_chunk_gap_can_be_released_independently(self):
        first, second = threading.Event(), threading.Event()
        reply = HapiFakeReply(200, {}, chunks=(b"abc", b"def", b"ghi"), chunk_gates=(first, second))
        with HapiFake((reply,)) as fake, connect(fake) as connection:
            connection.request("GET", "/hapi/data")
            with connection.getresponse() as response:
                self.assertEqual(response.getheader("Transfer-Encoding"), "chunked")
                self.assertEqual(response.read(3), b"abc")
                first.set()
                self.assertEqual(response.read(3), b"def")
                second.set()
                self.assertEqual(response.read(), b"ghi")

    def test_teardown_releases_header_and_body_gates_and_stops_workers(self):
        headers, chunks = threading.Event(), threading.Event()
        replies = (
            HapiFakeReply(200, {}, b"waiting", before_headers=headers),
            HapiFakeReply(200, {}, chunks=(b"sent", b"waiting"), between_chunks=chunks),
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            with HapiFake(replies) as fake:
                pending = pool.submit(exchange, fake, "/hapi/data")
                self.assertTrue(fake.wait_for_requests(1))
                with connect(fake) as connection:
                    connection.request("GET", "/hapi/data")
                    with connection.getresponse() as response:
                        self.assertEqual(response.read(4), b"sent")
                        workers = tuple(fake._server.workers)
                        self.assertTrue(workers)
            self.assertTrue(headers.is_set() and chunks.is_set())
            with self.assertRaises(http.client.RemoteDisconnected):
                pending.result(timeout=5)
        self.assertFalse(fake._thread.is_alive())
        self.assertFalse(any(worker.is_alive() for worker in workers))
        self.assertEqual(fake._server.socket.fileno(), -1)
        self.assertFalse(fake.wait_for_requests(3))

    def test_content_length_can_deliberately_outlive_the_body(self):
        reply = HapiFakeReply(200, {"Content-Length": "10"}, chunks=(b"one", b"two"))
        with HapiFake((reply,)) as fake, connect(fake) as connection:
            connection.request("GET", "/hapi/data")
            with connection.getresponse() as response:
                with self.assertRaises(http.client.IncompleteRead) as thrown:
                    response.read()
                self.assertEqual(thrown.exception.partial, b"onetwo")
