import os

from .codec import encode
from .durable import sync_directory, write_all
from .errors import InterruptedWrite
from .frames import Frames


def publish(directory, runs, version, hook, short_after):
    with directory.draft.open('wb', buffering=0) as stream:
        write_all(stream, encode({'drop': [], 'add': None}))
        os.fsync(stream.fileno())
        hook('staged')
        for run in runs:
            write_all(stream, encode({'drop': [], 'add': run.encode()}))
        record = encode({'drop': [], 'add': None, 'version': version})
        if short_after is not None:
            write_all(stream, record[:short_after])
            os.fsync(stream.fileno())
            hook('short')
            raise InterruptedWrite('directory slimming interrupted')
        write_all(stream, record)
        os.fsync(stream.fileno())
    os.replace(directory.draft, directory.checkpoint)
    sync_directory(directory.root)
    hook('published')


def _rotate_tail(db, retained):
    """Rebuild the journal tail from frames newer than the slim snapshot.

    The replacement is fully staged and fsynced before the atomic rename, so
    a crash at any point leaves either the old complete tail or the new one
    on disk; no confirmed frame is ever truncated away.
    """
    directory = db.directory
    with directory.tail_new.open('wb', buffering=0) as stream:
        for record in retained:
            write_all(stream, encode(record))
        os.fsync(stream.fileno())
    sync_directory(directory.root)
    os.replace(directory.tail_new, directory.tail)
    sync_directory(directory.root)
    db.catalog.frames = Frames(directory.tail)


def slim(db, hook, short_after):
    with db.catalog_maintenance:
        with db.lock:
            runs = tuple(db.catalog.runs.values())
            version = db.catalog.version
            frames = db.catalog.frames
            boundary = frames.end
        publish(db.directory, runs, version, hook, short_after)
        with db.lock:
            # Frames appended while the published I/O was outstanding stay
            # in the journal; copy only those into the replacement tail.
            retained = frames.scan_from(boundary)
            _rotate_tail(db, retained)
            # The legacy full journal predates the first checkpoint and is
            # now fully captured by it.
            db.directory.catalog.unlink(missing_ok=True)
