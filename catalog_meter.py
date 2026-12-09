import os
import stat
import sys
from threading import Lock, local, setprofile


class CatalogMeter:
    before = {'close', 'remove', 'rename', 'replace', 'unlink'}
    after = {'close', 'flush', 'fsync', 'ftruncate', 'link', 'pwrite', 'remove',
             'rename', 'replace', 'truncate', 'unlink', 'write', 'writev'}

    def __init__(self, root):
        self.root = root
        self.known = set()
        self.peak = 0
        self.lock = Lock()
        self.local = local()

    @staticmethod
    def identity(info):
        return info.st_dev, info.st_ino

    def sample(self):
        self.local.sampling = True
        try:
            with self.lock:
                sizes = {}
                for folder, dirs, names in os.walk(self.root):
                    for name in names:
                        if folder == os.fspath(self.root / 'data') and name.endswith('.raw'):
                            continue
                        try:
                            info = os.stat(os.path.join(folder, name), follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        if stat.S_ISREG(info.st_mode):
                            sizes[self.identity(info)] = info.st_size
                self.known.update(sizes)
                for name in os.listdir('/dev/fd'):
                    if not name.isdecimal():
                        continue
                    try:
                        info = os.fstat(int(name))
                    except OSError:
                        continue
                    ident = self.identity(info)
                    if info.st_nlink == 0 and ident in self.known and stat.S_ISREG(info.st_mode):
                        sizes[ident] = info.st_size
                total = sum(sizes.values())
                self.peak = max(self.peak, total)
                return total
        finally:
            self.local.sampling = False

    def observe(self, frame, event, function):
        if getattr(self.local, 'sampling', False):
            return
        if ((event == 'c_call' and function.__name__ in self.before)
                or (event == 'c_return' and function.__name__ in self.after)):
            self.sample()

    def __enter__(self):
        self.sample()
        setprofile(self.observe)
        sys.setprofile(self.observe)
        return self

    def __exit__(self, *_):
        sys.setprofile(None)
        setprofile(None)
        self.sample()
