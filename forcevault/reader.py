from .errors import Damaged
from .runs import digest


class Reader:
    def __init__(self, catalog, payloads, lock):
        self.catalog, self.payloads, self.lock = catalog, payloads, lock

    def _read(self, ref, lease):
        try:
            if lease is None:
                with self.payloads.open(ref.name) as source:
                    raw = source.read(ref.size, ref.offset)
            else:
                raw = lease.read(ref.size, ref.offset)
        except FileNotFoundError:
            return None
        if len(raw) == ref.size and digest(raw) == ref.digest:
            return raw
        return None

    def read(self, ref, lease=None):
        with self.lock:
            raw = self._read(ref, lease)
            if raw is not None:
                return raw
            for run in self.catalog.runs.values():
                if run.name == ref.name:
                    continue
                for other in run.rows:
                    if (other.key, other.version, other.size, other.digest) != (ref.key, ref.version, ref.size, ref.digest):
                        continue
                    raw = self._read(other, None)
                    if raw is not None:
                        return raw
            raise Damaged(ref.key, ref.version)

    def get(self, key):
        with self.lock:
            ref = self.catalog.latest(key)
            return None if ref is None else self.read(ref)
