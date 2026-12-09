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


def slim(db, hook, short_after):
    with db.catalog_maintenance:
        with db.lock:
            runs = tuple(db.catalog.runs.values())
            version = db.catalog.version
        publish(db.directory, runs, version, hook, short_after)
        with db.lock:
            db.directory.catalog.unlink(missing_ok=True)
            db.directory.tail.unlink(missing_ok=True)
            db.catalog.frames = Frames(db.directory.tail)
