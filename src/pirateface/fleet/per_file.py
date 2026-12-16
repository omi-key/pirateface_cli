"""v2 files are downloaded and seeded through their per-file torrent (/api/files/<root>), which every upload of the
file shares. The model's torrent is not added for them: in the session, libtorrent would ask its peers for the
hashes of all its files and keep a full merkle tree for each one.

The site's .torrent has no piece layers, so libtorrent hash-checks the file on disk once when it is added."""

import libtorrent as lt

from pirateface.client import alerts, api
from pirateface.client.files import real_files
from pirateface.client.torrent.session import _get_session
from pirateface.config import MIN_FILE_BYTES
from pirateface.fleet import download
from pirateface.fleet.store import HeldFile, file_path, torrent_dir
from pirateface.magnet import _CHECKING, _wait_download


def _wanted(entry):
    return not entry.partial and len(entry.file_root) == 64 and entry.size_bytes >= MIN_FILE_BYTES


def _load(entry):
    """The per-file torrent, or None when the site does not list exactly this file."""
    listed = api.file_root(entry.file_root)
    data = listed and api.download(listed["torrent"])
    if not data:
        return None
    try:
        ti = lt.torrent_info(data)
    except RuntimeError:
        return None
    fs = ti.files()
    real = real_files(fs)
    if len(real) != 1 or str(fs.root(real[0])) != entry.file_root or fs.file_size(real[0]) != entry.size_bytes:
        return None
    return ti


def _add(ti, entry, fleet_dir, upload_only):
    atp = lt.add_torrent_params()
    atp.ti = ti
    atp.save_path = str(torrent_dir(fleet_dir, entry.infohash) / entry.torrent_name)
    atp.renamed_files = {real_files(ti.files())[0]: entry.path}  # the site may name the file differently
    if upload_only:
        atp.flags |= lt.torrent_flags.upload_mode  # the file on disk is never rewritten
    return _get_session().add_torrent(atp)


def leave(key, file_handles):
    """Remove one per-file torrent from the session. Call it before deleting the file."""
    h = file_handles.pop(key, None)
    if h is not None:
        _get_session().remove_torrent(h)


def sync(entries, fleet_dir, file_handles):
    """Remove the per-file torrents of files no longer complete in the manifest, and add those of complete files.
    file_handles maps (infohash, path) to a handle. A file the site did not answer for is tried again next time."""
    complete = {(entry.infohash, entry.path): entry for entry in entries if _wanted(entry)}
    for key in set(file_handles) - set(complete):
        leave(key, file_handles)
    for key, entry in complete.items():
        if key in file_handles:
            continue
        try:
            ti = _load(entry)
            if ti:
                file_handles[key] = _add(ti, entry, fleet_dir, upload_only=True)
        except (OSError, RuntimeError, KeyError) as e:
            print(f"[pirateface] smart-seed: {entry.repo_id} {entry.path}: per-file swarm not joined: {e}")


def _fetch_one(entry, ti, fleet_dir, file_handles):
    """Download one file through its per-file torrent. Returns the bytes left on disk when it stalls, else None."""
    key = (entry.infohash, entry.path)
    h = file_handles[key] = _add(ti, entry, fleet_dir, upload_only=False)
    j = real_files(ti.files())[0]
    try:
        _wait_download(
            h, ti, [j], entry.size_bytes, download.MIN_RATE_BPS, download.MIN_RATE_WINDOW, download.DEADLINE_SECONDS
        )
        alerts.flush_to_disk(h)
        return None
    except (RuntimeError, TimeoutError) as e:
        print(f"[pirateface] smart-seed: {entry.repo_id} {entry.path}: {e}")
        try:
            alerts.flush_to_disk(h)  # queued writes are lost when the torrent is removed
        except TimeoutError as flush_error:
            print(f"[pirateface] smart-seed: {entry.repo_id} {entry.path}: {flush_error}; recording what is on disk")
        verified = 0 if h.status().state in _CHECKING else h.file_progress(lt.torrent_handle.piece_granularity)[j]
        leave(key, file_handles)  # frees the file's merkle tree
        return download._partial_size(file_path(fleet_dir, entry), verified)


def fetch(model, files, fleet_dir, file_handles):
    """Fetch the plan files that have a per-file torrent. Returns (torrent name, placed, partials, rest):
    rest has no per-file torrent and goes through the model's torrent. The name is None when the site has no
    .torrent for the model, which names the folder the files go in."""
    if not any(len(file.file_root) == 64 and file.size_bytes >= MIN_FILE_BYTES for file in files):
        return None, (), (), tuple(files)
    ti = download.site_torrent(model)
    if ti is None:
        return None, (), (), tuple(files)
    name = ti.name()
    placed, partials, rest = [], [], []
    for file in files:
        entry = HeldFile(file.path, file.file_root, model.infohash, model.repo_id, name, file.size_bytes)
        per_file_ti = _load(entry) if _wanted(entry) else None
        if per_file_ti is None:
            rest.append(file)
            continue
        left = _fetch_one(entry, per_file_ti, fleet_dir, file_handles)
        if left is None:
            placed.append(file)
        elif left > 0:
            partials.append((file, left))
    return name, tuple(placed), tuple(partials), tuple(rest)
