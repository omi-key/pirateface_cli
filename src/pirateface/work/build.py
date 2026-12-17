"""Builds one job's hybrid torrent by streaming its files, and checks the result against the job."""

import contextlib
import threading
import time

from pirateface import ui
from pirateface._internal.folders import packing_name
from pirateface._internal.skip import kept_files
from pirateface.seed import hybrid
from pirateface.work import checkpoint, procs, source
from pirateface.work.errors import WorkError, WorkUnreachable
from pirateface.work.renewal import Lease
from pirateface.work.resumable_hash import ResumableSHA256


def _piece_checkpoints():
    """Probe whether resumable hashing is available."""
    try:
        ResumableSHA256()
        piece_checkpoints = True
    except RuntimeError:
        piece_checkpoints = False
        print("    Using file-boundary checkpoints (resumable hashing unavailable).")
    return piece_checkpoints


def _saved_progress(saved, job, name, plen, have_proofs):
    """Load the resume state."""
    done, partial = saved if saved is not None else checkpoint.load_progress(job, plen, have_proofs, name)
    return done, partial


def _keep_blocks(blocks, done, partial, name, plen):
    """Keep kept files and partial block hashes for the proof pass."""
    if blocks is not None:
        if (
            not done
            and partial is None
            and checkpoint.blocks_path(name).exists()
            and checkpoint.blocks_path(name).stat().st_size
        ):
            print("    Discarding incomplete block hashes; no finished file was checkpointed.")
        kept = [(f["path"], hybrid.ceil_blocks(f["size"])) for f in done]
        if partial:
            kept.append((partial["path"], partial["offset"] // hybrid.BLOCK))
        blocks.keep(kept)
        if partial:
            blocks.verify_partial(partial["path"], bytes.fromhex(partial["roots"]), plen)


def _lease(key, job, total, name, lease):
    """Acquire and start the job's lease."""
    if lease is None:
        lease = Lease(key, job["leaseId"], total, name)
    if lease.renew() == 0:
        # One bounded retry: a brief blip should not cost the whole job. Fail fast only if the retry also
        # returns 0, instead of riding out the grace window before streaming.
        time.sleep(2)
        if lease.renew() == 0:
            raise WorkUnreachable(f"could not reach the site to renew the lease for {job['repoId']}")
    lease.start()
    return lease


def _verify(files, sums, revision):
    """Check the built files against the expected sizes and LFS SHA-256s."""
    for f in files:
        digest, size = sums.get(f["path"], (None, None))
        if size != f["size"]:
            raise WorkError(f"{f['path']} is {size} bytes from Hugging Face, not {f['size']}.")
        if f.get("sha256") and digest != f["sha256"]:
            raise WorkError(f"{f['path']} does not match its LFS SHA-256 at {revision[:12]}.")
    return [{"path": f["path"], "sha256": sums[f["path"]][0]} for f in files]


def build(
    job,
    key,
    trackers,
    name=None,
    blocks=None,
    max_download_rate=None,
    connections=source.CONNECTIONS,
    *,
    saved=None,
    lease=None,
    threads=1,
):
    """Stream a job with piece checkpoints or file-boundary checkpoints."""
    job = {**job, "files": kept_files(job["files"])}
    if not job["files"]:
        raise WorkError(f"{job['repoId']}: every leased file is excluded from the torrent; nothing to build")
    repo, revision = job["repoId"], job["revision"]
    files = checkpoint.sorted_files(job["files"])
    total = sum(f["size"] for f in files)
    plen, have_proofs = hybrid.piece_length(total), blocks is not None
    done, partial = _saved_progress(saved, job, name, plen, have_proofs)
    if threads > 1 and partial:
        print("    Resuming a partial file with one thread for this job.")
        threads = 1
    if threads > 1:
        print(f"    Hashing up to {threads} files at once with file-boundary checkpoints.")
    piece_checkpoints = threads == 1 and _piece_checkpoints()
    if partial and not piece_checkpoints:
        print("    Discarding unfinished piece progress; the interrupted file will be read again.")
        partial = None
        checkpoint.save_files(job, plen, have_proofs, done, name)
    _keep_blocks(blocks, done, partial, name, plen)
    lease = _lease(key, job, total, name, lease)
    progress = ui.work_progress(total)
    rate_limiter = source.RateLimiter(max_download_rate) if max_download_rate is not None else None
    sums = {f["path"]: (f["sha256"], f["size"]) for f in done}
    # All streams contribute to the same lease heartbeat and progress bar.
    progress_lock = threading.Lock()

    def on_read(n):
        with progress_lock:
            lease.note(n)
            progress.update(n)

    def on_reuse(n):
        lease.note(n)
        ui.work_reuse(progress, n)

    def on_end(path, digest, size):
        sums[path] = (digest, size)

    def on_file(path, hashes):
        nonlocal partial
        size, *rest = hashes
        done.append({"path": path, "size": size, "sha256": sums[path][0], "hashes": [h.hex() for h in rest]})
        partial = None
        if blocks is not None:
            blocks.flush()
        checkpoint.save_files(job, plen, have_proofs, done, name)

    sizes = {f["path"]: f["size"] for f in files}

    last_piece_save = 0.0  # seconds since monotonic; piece boundaries save at most every few seconds

    def on_piece(path, offset, v1, roots, stream):
        nonlocal partial, last_piece_save
        if offset >= sizes[path]:
            return  # the finished-file checkpoint follows; avoid an EOF Range request
        partial = {
            "path": path,
            "offset": offset,
            "v1": v1.hex(),
            "roots": roots.hex(),
            "sha256": stream.sha.checkpoint().hex(),
        }
        if blocks is not None:
            blocks.flush()
        now = time.monotonic()
        if now - last_piece_save >= 5.0:
            last_piece_save = now
            checkpoint.save_files(job, plen, have_proofs, done, name, partial=partial)

    def opener(path):
        if not piece_checkpoints:
            return source.open_file(
                repo, revision, path, on_read, on_end, rate_limiter, expected_size=sizes[path], connections=connections
            )
        if partial and partial["path"] == path:
            offset = partial["offset"]
            sha = ResumableSHA256.restore(bytes.fromhex(partial["sha256"]), offset)
        else:
            offset, sha = 0, ResumableSHA256()
        return source.open_file(
            repo, revision, path, on_read, on_end, rate_limiter, offset, sha, sizes[path], connections=connections
        )

    try:
        if done or partial:
            print(f"    resuming: {len(done)} of {len(files)} files already hashed")
            on_reuse(sum(f["size"] for f in done) + (partial["offset"] if partial else 0))
        finished = {f["path"]: (f["size"], *map(bytes.fromhex, f["hashes"])) for f in done}
        sources = [(f["path"].split("/"), lambda f=f: opener(f["path"])) for f in files]
        workers = contextlib.nullcontext()
        if threads > 1:  # each file in a worker process: concurrent files no longer share one interpreter lock
            workers = procs.Pool(threads, on_read, on_end, max_download_rate)
            sources = [
                (f["path"].split("/"), procs.open_spec(repo, revision, f["path"], f["size"], connections))
                for f in files
            ]
        with workers:
            data, v1, _v2 = hybrid.build_from(
                packing_name(repo, revision),
                sources,
                trackers,
                plen,
                blocks=blocks,
                done=finished,
                on_file=on_file,
                partial=partial,
                on_piece=on_piece if piece_checkpoints else None,
                threads=threads,
                hash_file=workers.hash_file if threads > 1 else None,
            )
    finally:
        # The lease is stopped by the caller (the job loop) once proofs.answer() has run, so the
        # heartbeat stays alive through the proof upload.
        progress.close()
    lease.renew()  # the last renewal before the result is submitted
    manifest = _verify(files, sums, revision)
    return data, manifest, v1
