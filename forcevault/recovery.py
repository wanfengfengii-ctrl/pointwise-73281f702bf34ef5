from .catalog import Catalog
from .frames import Frames


def restore(directory):
    if not directory.checkpoint.exists():
        return Catalog(directory.catalog)
    catalog = Catalog(directory.checkpoint)
    tail = Frames(directory.tail)
    tail.scan()
    catalog.frames = tail
    return catalog
