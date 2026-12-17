"""Hash a job's files in worker processes. Each worker fetches and hashes one file at a time under its own
interpreter lock, so files hashed at once no longer wait on one lock for every span they read."""

import io
import multiprocessing
import os
import tempfile
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from pathlib import Path

from pirateface.seed import hybrid
from pirateface.work import source

REPORT_EVERY = 1 << 20  # bytes a worker reads before it adds them to the shared counter
POLL = 0.5  # seconds between progress reports, and between checks for a stop while waiting on a worker

_shared = None  # in a worker: (byte counter, stop event, rate limiter or None)


def _context():
    """Forkserver (else spawn) workers: each starts from a small process that has imported only what it runs,
    never a fork of this one with its libtorrent and progress state."""
    if "forkserver" not in multiprocessing.get_all_start_methods():
        return multiprocessing.get_context("spawn")
    ctx = multiprocessing.get_context("forkserver")
    ctx.set_forkserver_preload(["pirateface.work.source", "pirateface.seed.hybrid"])
    return ctx


class _SharedRateLimiter:
    """source.RateLimiter over a budget the workers share."""

    def __init__(self, ctx, bytes_per_second):
        self._bytes_per_second = bytes_per_second
        self._started = ctx.Value("d", 0.0, lock=False)
        self._bytes_read = ctx.Value("q", 0, lock=False)
        self._lock = ctx.Lock()

    def wait(self, count):
        with self._lock:
            if not self._started.value:
                self._started.value = time.monotonic()
            self._bytes_read.value += count
            deadline = self._started.value + self._bytes_read.value / self._bytes_per_second
        delay = deadline - time.monotonic()
        if delay > 0:
            time.sleep(delay)


def _executor(workers, ctx, initargs):
    return ProcessPoolExecutor(workers, mp_context=ctx, initializer=_init, initargs=initargs)


def _init(read, stop, limiter):
    global _shared
    _shared = (read, stop, limiter)


def _hash_remote(spec, kwargs):
    """In a worker: stream and hash one file. Returns hybrid's tuple with the path of the block-hash file (or
    None) in place of the open file, and the file's SHA-256 in place of the unused whole-file sum."""
    read, stop, limiter = _shared
    repo, revision, path, size, connections = spec
    pending, sha256 = 0, None

    def report():
        nonlocal pending
        with read.get_lock():
            read.value += pending
        pending = 0

    def on_read(count):
        nonlocal pending
        pending += count
        if pending >= REPORT_EVERY:
            report()

    def on_end(_path, hexdigest, _size):
        nonlocal sha256
        sha256 = hexdigest

    def opener():
        return source.open_file(
            repo, revision, path, on_read, on_end, limiter, expected_size=size, connections=connections
        )

    block_path = block_file = None
    if kwargs["keep_blocks"]:  # written once, where TemporaryFile would put it, for the parent to open
        fd, block_path = tempfile.mkstemp(prefix="pf-blocks-")
        block_file = os.fdopen(fd, "w+b")
    try:
        size, root, layer, pieces, _, block_file = hybrid._hash_file_parallel(
            opener, stop=stop, block_file=block_file, **kwargs
        )
    except (Exception, KeyboardInterrupt):  # Ctrl-C reaches the workers too
        if block_path:
            Path(block_path).unlink(missing_ok=True)
        raise
    finally:
        report()
    if block_file is not None:
        block_file.close()
    return size, root, layer, pieces, sha256, block_path


class Pool:
    """Worker processes for build_from(hash_file=pool.hash_file) over open_spec() sources. Progress and each
    file's SHA-256 reach on_read and on_end here, as from a Stream; workers share one download budget."""

    def __init__(self, workers, on_read, on_end, max_download_rate=None):
        ctx = _context()
        self._read, self._stop = ctx.Value("q", 0), ctx.Event()
        limiter = _SharedRateLimiter(ctx, max_download_rate) if max_download_rate is not None else None
        self._on_read, self._on_end, self._seen = on_read, on_end, 0
        self._pool = _executor(workers, ctx, (self._read, self._stop, limiter))
        self._closed = threading.Event()
        self._reporter = threading.Thread(target=self._report, name="pf-progress", daemon=True)
        self._reporter.start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._pool.shutdown(wait=True, cancel_futures=True)
        self._closed.set()
        self._reporter.join()

    def _report(self):
        while not self._closed.wait(POLL):
            self._flush()
        self._flush()

    def _flush(self):
        total = self._read.value
        if total > self._seen:
            self._on_read(total - self._seen)
            self._seen = total

    def hash_file(self, spec, *, stop, **kwargs):
        future = self._pool.submit(_hash_remote, spec, kwargs)
        while True:
            try:
                size, root, layer, pieces, digest, block_path = future.result(timeout=POLL)
                break
            except FutureTimeout:
                if stop.is_set():
                    self._stop.set()
        self._on_end(spec[2], digest, size)
        return size, root, layer, pieces, None, _claim(block_path)


def _claim(path):
    """The worker's block-hash file, open and already unlinked so closing it frees it (or None)."""
    if path is None:
        return None
    path = Path(path)
    if os.name == "nt":  # an open file cannot be unlinked there: load it into memory (32 bytes per 16 KiB)
        block_file = io.BytesIO(path.read_bytes())
        path.unlink()
        return block_file
    block_file = path.open("rb")  # closed by hybrid
    path.unlink()
    return block_file


def open_spec(repo, revision, path, size, connections):
    """A source for Pool.hash_file: what a worker needs to open the file itself."""
    return (repo, revision, path, size, connections)
