"""Per-job execution for the work runner: build, submit and report one queued job."""

import contextlib
import sys

from pirateface import ui
from pirateface.config import API, flag
from pirateface.seed import hybrid, proofs, user
from pirateface.work import build, checkpoint, site, source, state
from pirateface.work.errors import LeaseHeld, LeaseLost, Oversize, WorkError, WorkUnreachable
from pirateface.work.renewal import Lease
from pirateface.work.runner.helpers import _job_size, _said


def _release(key, job):
    """Give the lease back, best effort: unanswered, the lease lapses on its own. Never masks the
    outcome the caller is already deciding."""
    site.release(key, job["leaseId"])


def _process_job(job, key, trackers, name, max_bytes=None, max_download_rate=None, connections=source.CONNECTIONS):
    total = _job_size(job, max_bytes)
    ui.aligned(
        [
            ("revision", job["revision"][:12]),
            ("files", str(len(job["files"]))),
            ("size", ui.gb(total)),
            ("leased", job["repoId"]),
        ]
    )
    try:
        state.save(job, name)
        plen = hybrid.piece_length(total)
        saved = checkpoint.load_progress(job, plen, not flag("PF_NO_BLOCK_PROOFS"), name)

        def _attempt(saved_checkpoint):
            with proofs.sidecar(checkpoint.blocks_path(name)) as blocks:
                lease = Lease(key, job["leaseId"], total, name)
                try:
                    data, manifest, infohash = build.build(
                        job,
                        key,
                        trackers,
                        name,
                        blocks,
                        max_download_rate,
                        connections,
                        saved=saved_checkpoint,
                        lease=lease,
                    )
                    user.torrent_size_or_fail(data)
                    block_proofs = proofs.answer(key, data, blocks)
                    return data, manifest, infohash, block_proofs
                finally:
                    # The heartbeat stays alive through proofs.answer(), then the job loop stops it.
                    lease.stop()

        try:
            data, manifest, infohash, block_proofs = _attempt(saved)
        except (ValueError, RuntimeError) as e:
            # A checkpoint that does not check out (corrupt block hashes, an unrestorable SHA-256 state)
            # is discarded rather than aborting the run: rebuild from scratch. A save failure (OSError) is
            # not a checkpoint failure: it passes straight through to the local-failure arm, which releases
            # the lease but keeps the checkpoint for the next run.
            if not any(saved):
                raise
            print(f"    Discarded unusable checkpoint ({e}); rebuilding from scratch.")
            # The sidecar is closed by _attempt's `with` block before this unlinks it, so clearing
            # files cannot leave an open handle pointing at an unlinked path.
            checkpoint.clear_files(name)
            data, manifest, infohash, block_proofs = _attempt(([], None))
    except WorkUnreachable:
        raise
    except (WorkError, user.SeedError) as e:
        state.clear(name, files=not isinstance(e, LeaseLost))
        _release(key, job)
        raise
    except (OSError, RuntimeError):
        # A local failure in the job path (an unreadable file, a full disk on the checkpoint, an
        # unrestorable SHA-256 state rebuilt only to fail again) is not a lease failure: give the lease
        # back so the site can offer the row again, keep the checkpoint for the next run, and let the
        # caller turn it into a clean message instead of a traceback.
        with contextlib.suppress(Exception):
            _release(key, job)
        raise
    status, answer = site.complete(key, job["leaseId"], data, manifest, block_proofs)
    if site.transient(status):
        raise WorkUnreachable(f"could not submit the torrent: {_said(answer, 'the site could not be reached')}")
    # A 200 body answers only when the site served the request: ok with a known status and no error key.
    # Anything else (empty or non-dict body, error key, unexpected status) is not listed.
    if (
        status == 200
        and isinstance(answer, dict)
        and answer.get("ok") is True
        and not answer.get("error")
        and answer.get("status") in ("approved", "already_listed", "pending")
    ):
        state.clear(name, files=True)
        # already_listed: the same files are listed under another infohash, which the site returns.
        if answer.get("status") == "already_listed":
            print(f"    Already listed: {API}/{job['repoId']} ({answer.get('infohash', '')})")
        else:
            ui.aligned([("listed", f"{API}/{job['repoId']}"), ("infohash", infohash)])
        return True
    if status == 200:
        # The site answered 200 but not with a listing: a refused job. Release the lease and clear the
        # checkpoint, as the other refused paths do, so the next poll can take the next job; keeping the
        # checkpoint would re-submit the refused lease forever.
        _release(key, job)
        state.clear(name, files=True)
        print(f"    Not listed (unexpected 200 body): {answer!r}")
        return False
    # A refused job: clear the checkpoint and release the lease, so the next poll can take the next job
    # instead of holding this one for the lease's 10-minute lapse.
    _release(key, job)
    state.clear(name, files=True)
    print(f"    Not listed ({status}): {_said(answer, 'request failed')}")
    return False


def _work_once(key, trackers, name, max_bytes=None, max_download_rate=None, connections=source.CONNECTIONS):
    """Take one new job. Returns None if none was queued, else True if listed, False if refused."""
    status, job = site.lease(key, name, max_bytes)
    if status == 204:
        return None
    if status == 409:
        lease_id = site.held_lease_id(job)
        try:
            saved = state.load(name) if lease_id else None
        except OSError as error:
            raise user.SeedError(str(error)) from error
        if saved and saved.get("leaseId") == lease_id:
            print(f"Resuming saved lease for {saved['job'].get('repoId', 'model')}.")
            resumed = _resume_once(key, trackers, name, saved, max_bytes, max_download_rate, connections)
            if resumed is None:
                # The saved lease expired between the 409 and renew. Let the main loop pause and ask for the next
                # job; retrying at once would spin.
                return False
            return resumed
        if lease_id is None:
            # 409 without a lease this client can name: nothing to wait out, so keep the shared curve.
            raise WorkUnreachable(f"lease refused (409): {_said(job, 'lease already held')}")
        raise LeaseHeld(f"lease refused (409): {_said(job, 'lease already held')}; no checkpoint here names it")
    if site.transient(status):
        raise WorkUnreachable(f"lease refused ({status}): {_said(job, 'request failed')}")
    if status != 200:
        raise user.SeedError(f"lease refused ({status}): {(job or {}).get('error', 'request failed')}")
    return _process_job(job, key, trackers, name, max_bytes, max_download_rate, connections)


def _resume_once(key, trackers, name, saved, max_bytes=None, max_download_rate=None, connections=source.CONNECTIONS):
    """Renew and process the saved job. Returns None if the saved lease expired."""
    try:
        _job_size(saved["job"], max_bytes)
    except Oversize:
        state.clear(name)
        raise
    status, answer = site.renew(key, saved["leaseId"], name=name)
    if status in {401, 403, 404, 410}:
        state.clear(name, files=False)  # keep finished-file and piece checkpoints for a later lease
        reason = "expired" if status == 410 else f"could not be renewed ({status})"
        print(f"Saved lease checkpoint {state.lease_path(name)} {reason}; taking a new job.", file=sys.stderr)
        return None
    if site.transient(status):
        raise WorkUnreachable(_said(answer, f"lease renewal failed ({status})"))
    if status != 200:
        raise user.SeedError(f"could not resume lease ({status}): {_said(answer, 'request failed')}")
    print(f"Resuming {saved['job'].get('repoId', 'saved job')}.")
    return _process_job(saved["job"], key, trackers, name, max_bytes, max_download_rate, connections)
