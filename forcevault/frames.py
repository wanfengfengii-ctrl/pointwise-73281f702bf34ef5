import os
from . import codec
from .durable import sync_directory, write_all
from .errors import InterruptedWrite


class Frames:
    def __init__(self, path):
        self.path = path
        self.end = 0
        if not path.exists():
            with path.open('xb', buffering=0) as stream:
                os.fsync(stream.fileno())
            sync_directory(path.parent)

    def scan(self):
        records = []
        with self.path.open('rb') as stream:
            while True:
                record = codec.decode(stream)
                if record is None:
                    break
                records.append(record)
                self.end = stream.tell()
        return records

    def scan_from(self, offset):
        """Return complete journal frames strictly after ``offset``.

        A torn frame at the end of the file (for example the prefix left by
        an interrupted write) is ignored, so short records never take
        effect. ``offset`` must be the end of a previously scanned prefix.
        """
        records = []
        with self.path.open('rb') as stream:
            stream.seek(offset)
            while True:
                record = codec.decode(stream)
                if record is None:
                    break
                records.append(record)
                self.end = stream.tell()
        return records

    def append(self, record, *, short_after=None):
        frame = codec.encode(record)
        with self.path.open('r+b', buffering=0) as stream:
            stream.seek(self.end)
            stream.truncate()
            if short_after is not None:
                write_all(stream, frame[:short_after])
                os.fsync(stream.fileno())
                raise InterruptedWrite('catalog record interrupted')
            write_all(stream, frame)
            os.fsync(stream.fileno())
        self.end += len(frame)
