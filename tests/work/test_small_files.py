"""A file shorter than one span is requested without a Range header."""

import hashlib
import http.server
import threading
import unittest
from unittest import mock

from pirateface.work import source

SIZE = 16385


class Server(http.server.BaseHTTPRequestHandler):
    """Hugging Face as seen for a 16,385-byte file: a range that reaches the last byte stalls before it."""

    def do_GET(self):
        cls, data = type(self), type(self).data
        wanted = self.headers["Range"]
        cls.ranges.append(wanted)
        start, end = 0, len(data) - 1
        if wanted:
            start, end = map(int, wanted.removeprefix("bytes=").split("-"))
            end = min(end, len(data) - 1)
        self.send_response(206 if wanted else 200)
        self.send_header("Content-Length", str(end + 1 - start))
        if wanted:
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.end_headers()
        body = data[start : end + 1]
        if wanted and end == len(data) - 1 and cls.stalls:
            self.wfile.write(body[:-1])
            cls.release.wait(5)
        elif cls.cuts:
            cls.cuts -= 1
            self.wfile.write(body[: len(body) // 2])
        else:
            self.wfile.write(body)

    def log_message(self, *args):
        pass


class SmallFiles(unittest.TestCase):
    def setUp(self):
        self.handler = type("Handler", (Server,), {"data": b"x" * SIZE, "ranges": [], "stalls": True, "cuts": 0})
        self.handler.release = threading.Event()
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self.handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.handler.release.set)
        self.url = f"http://127.0.0.1:{server.server_port}/f"
        for name, value in {"TIMEOUT": 0.3, "_backoff": lambda attempt: 0.01}.items():
            self.enterContext(mock.patch.object(source, name, value))

    def read(self, size):
        ended = []
        with source.Stream(self.url, {}, "f", lambda n: None, lambda *a: ended.append(a), expected_size=size) as stream:
            data = b"".join(iter(lambda: stream.read(16384), b""))
        self.assertEqual(ended, [("f", hashlib.sha256(data).hexdigest(), len(data))])
        return data

    def test_a_small_file_is_read_whole_without_a_range(self):
        self.assertEqual(self.read(SIZE), self.handler.data)
        self.assertEqual(self.handler.ranges, [None])

    def test_a_connection_dropped_part_way_is_reopened_where_it_stopped(self):
        self.handler.cuts, self.handler.stalls = 1, False
        self.assertEqual(self.read(SIZE), self.handler.data)
        self.assertEqual(self.handler.ranges, [None, "bytes=8192-16384"])

    def test_a_file_of_a_span_or_more_uses_ranges(self):
        self.handler.stalls = False
        with mock.patch.object(source, "SPAN", 1000):
            for size, count in ((999, 1), (1000, 1), (1001, 2), (2500, 3)):
                self.handler.data, self.handler.ranges[:] = (bytes(range(250)) * 11)[:size], []
                with self.subTest(size=size):
                    self.assertEqual(self.read(size), self.handler.data)
                    self.assertEqual(len(self.handler.ranges), count)
                    self.assertEqual(None in self.handler.ranges, size < 1000)


if __name__ == "__main__":
    unittest.main()
