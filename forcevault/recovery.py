from .catalog import Catalog
from .frames import Frames


def restore(directory):
    # Staging files from an interrupted slimming never became visible and
    # must not be mistaken for committed catalog state.
    directory.draft.unlink(missing_ok=True)
    directory.tail_new.unlink(missing_ok=True)
    if not directory.checkpoint.exists():
        return Catalog(directory.catalog)
    catalog = Catalog(directory.checkpoint)
    # While the original full journal is still linked, the first slimming
    # has not finished rotating it: it is the complete authoritative journal
    # (it also holds every frame confirmed during the published I/O window),
    # so replay it rather than an empty or stale tail. Once rotation has
    # committed, the full journal is unlinked and the tail takes over.
    journal = directory.catalog if directory.catalog.exists() else directory.tail
    frames = Frames(journal)
    # The checkpoint is only a compacted base: every journal frame written
    # after it must be replayed so confirmed batches survive a cold open.
    # Replaying frames already captured in the checkpoint is harmless because
    # drops/adds and the monotone version are idempotent. Torn trailing
    # frames (interrupted short writes) are simply ignored.
    for record in frames.scan():
        catalog._apply(record)
    catalog.frames = frames
    return catalog
