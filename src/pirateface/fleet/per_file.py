"""Files recorded complete in the manifest also seed through their per-file torrent (/api/files/<root>), which every upload of the file shares.

The site's .torrent has no piece layers, so libtorrent hash-checks the file on disk once when it is added."""

import libtorrent as lt

from pirateface.client import api
from pirateface.client.files import real_files
from pirateface.client.torrent.session import _get_session
from pirateface.config import MIN_FILE_BYTES
from pirateface.fleet.store import torrent_dir


def _wanted(entry):
    return not entry.partial and len(entry.file_root) == 64 and entry.size_bytes >= MIN_FILE_BYTES


def _shared(listed, entry):
    """True when another listed upload also has the file: otherwise the model's torrent reaches every peer."""
    return any(s.get("infohash") != entry.infohash for s in listed.get("siblings") or ())


def _load(listed, entry):
    """The per-file torrent, or None when it does not describe exactly the manifest entry's file."""
    data = api.download(listed["torrent"])
    if not data:
        return None
    ti = lt.torrent_info(data)
    fs = ti.files()
    real = real_files(fs)
    if len(real) != 1 or str(fs.root(real[0])) != entry.file_root or fs.file_size(real[0]) != entry.size_bytes:
        return None
    return ti


def _params(ti, entry, fleet_dir):
    atp = lt.add_torrent_params()
    atp.ti = ti
    atp.save_path = str(torrent_dir(fleet_dir, entry.infohash) / entry.torrent_name)
    atp.renamed_files = {real_files(ti.files())[0]: entry.path}  # the site may name the file differently
    # Never download: the file on disk belongs to the model's torrent too.
    atp.flags |= lt.torrent_flags.upload_mode
    return atp


def _join(entry, fleet_dir):
    listed = api.file_root(entry.file_root)
    if not listed or not _shared(listed, entry):
        return None
    ti = _load(listed, entry)
    return ti and _get_session().add_torrent(_params(ti, entry, fleet_dir))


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
            h = _join(entry, fleet_dir)
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as e:
            print(f"[pirateface] smart-seed: {entry.repo_id} {entry.path}: per-file swarm not joined: {e}")
            continue
        if h:
            file_handles[key] = h
