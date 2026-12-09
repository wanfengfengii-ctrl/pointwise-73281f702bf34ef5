class Snapshot:
    def __init__(self, reader, rows):
        self.reader = reader
        self.rows = iter(rows)
        self.leases = {}
        self.closed = False
        try:
            for row in rows:
                if row.name not in self.leases:
                    try:
                        self.leases[row.name] = reader.payloads.open(row.name)
                    except FileNotFoundError:
                        self.leases[row.name] = None
        except BaseException:
            self.close()
            raise

    def __iter__(self):
        return self

    def __next__(self):
        if self.closed:
            raise StopIteration
        row = next(self.rows)
        return row.key, self.reader.read(row, self.leases[row.name])

    def close(self):
        for lease in self.leases.values():
            if lease is not None:
                lease.close()
        self.leases.clear()
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
