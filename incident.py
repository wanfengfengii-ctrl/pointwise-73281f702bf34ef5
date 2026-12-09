import argparse
from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
import hashlib
import json
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event

from catalog_meter import CatalogMeter
from forcevault import Damaged, Store, peak_to_peak


MARKER = 'FORCEVAULT_CATALOG_READBACK_MISMATCH'
WATCHDOG = 30
ROUNDS = 1024
WINDOW = 16
LIMIT = 128 * 1024
CRASH_CASES = ('short-kill', 'published-kill', 'returned-kill')


def samples(round_no):
    return {
        'left': struct.pack('<hh', -round_no, 20 + round_no) * 256,
        'right': struct.pack('<hh', -2400 + round_no, 3000 + round_no) * 256,
    }


def show(report):
    print(json.dumps(report, sort_keys=True), flush=True)


def describe(rows, expected):
    return {
        'matches': rows == list(expected.items()),
        'rows': [dict(key=key, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest(),
                      peak_to_peak=peak_to_peak(raw)) for key, raw in rows],
    }


def readback(db, round_no, extra=None):
    rows = []
    damaged = []
    with db.snapshot() as view:
        while True:
            try:
                rows.append(next(view))
            except StopIteration:
                break
            except Damaged as exc:
                damaged.append([exc.key, exc.version])
    expected = samples(round_no)
    if extra is not None:
        expected.update(extra)
    report = describe(rows, expected)
    report['matches'] &= not damaged
    report['damaged'] = damaged
    return report


def advance(db, start, stop):
    confirmations = []
    for round_no in range(start, stop + 1):
        batch = db.write(samples(round_no))
        segment = db.compact()
        confirmations.append([batch, segment])
    return confirmations


def sequential(confirmations, previous=0):
    for batch, segment in confirmations:
        if type(batch) is not int or batch <= previous or not segment:
            return False
        previous = batch
    return bool(confirmations)


class Pause:
    def __init__(self, phases):
        self.arrived = {phase: Event() for phase in phases}
        self.release = {phase: Event() for phase in phases}

    def __call__(self, phase):
        if phase in self.arrived:
            self.arrived[phase].set()
            if not self.release[phase].wait(3 * WATCHDOG):
                raise RuntimeError(f'{phase} gate timed out')

    def wait(self, phase, maintenance):
        if not self.arrived[phase].wait(WATCHDOG):
            if maintenance.done():
                maintenance.result()
            raise RuntimeError(f'did not reach {phase} gate')
        if maintenance.done():
            raise RuntimeError(f'maintenance returned while {phase} was held')

    def resume_all(self):
        for release in self.release.values():
            release.set()


def quiet(root):
    db = Store(root)
    confirmed = advance(db, 1, 1)
    db.slim_catalog()
    first = readback(Store(root), 1)
    db = Store(root)
    confirmed += advance(db, 2, 4)
    db.slim_catalog()
    last = readback(Store(root), 4)
    show(dict(case='quiet', first=first, last=last, confirmations=confirmed))
    return first['matches'] and last['matches'] and sequential(confirmed)


def legacy(root):
    fixture = Path(__file__).with_name('fixtures') / 'quiet-fv1.json'
    source = json.loads(fixture.read_text(encoding='utf-8'))
    for name, block in source['data'].items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(bytes.fromhex(block['chunk']) * block['repeat']
                         + bytes.fromhex(block['tail']) * block['tail_repeat'])
    for name, encoded in source['catalog'].items():
        (root / name).write_bytes(b64decode(encoded, validate=True))
    db = Store(root)
    observed = readback(db, 2)
    continued = advance(db, 3, 3) if observed['matches'] else []
    show(dict(case='legacy-slim', cold=observed, continued=continued))
    return observed['matches'] and sequential(continued, 2) and readback(Store(root), 3)['matches']


def load(root):
    db = Store(root)
    confirmed = advance(db, 1, 1)
    round_no = 1
    windows_ok = True
    reclaims = []
    with CatalogMeter(root) as meter, db.snapshot() as old:
        first = next(old)
        for stop in range(96, ROUNDS - 2 * WINDOW + 1, 96):
            confirmed += advance(db, round_no + 1, stop)
            round_no = stop
            before = meter.sample()
            pause = Pause(('staged', 'published'))
            with ThreadPoolExecutor(max_workers=2) as pool:
                maintenance = pool.submit(db.slim_catalog, hook=pause)
                try:
                    for phase in pause.arrived:
                        pause.wait(phase, maintenance)
                        stop_at = round_no + WINDOW
                        window = pool.submit(advance, db, round_no + 1, stop_at)
                        results = window.result(timeout=WATCHDOG)
                        online = readback(db, stop_at)
                        pending = not maintenance.done()
                        show(dict(case='load', phase=phase, rounds=stop_at,
                                  before_release=pending, confirmations=results, online=online))
                        windows_ok &= pending and online['matches'] and len(results) == WINDOW
                        confirmed += results
                        round_no = stop_at
                        pause.release[phase].set()
                finally:
                    pause.resume_all()
                maintenance.result(timeout=WATCHDOG)
            reclaims.append([before, meter.sample()])
        confirmed += advance(db, round_no + 1, ROUNDS)
        retained = describe([first] + list(old), samples(1))
        online = readback(db, ROUNDS)
    cold = readback(Store(root), ROUNDS)
    show(dict(case='load', rounds=len(confirmed), directory_peak_bytes=meter.peak,
              before_after_bytes=reclaims, last_confirmed=confirmed[-1][0],
              retained=retained, online=online, cold=cold))
    return (windows_ok and len(confirmed) == ROUNDS and sequential(confirmed)
            and retained['matches'] and online['matches'] and cold['matches']
            and meter.peak <= LIMIT)


def unanswered_samples():
    return {'waiting-left': b'\x09\x00', 'waiting-right': b'\x13\x00'}


def catalog_sizes(root):
    return {str(path.relative_to(root)): path.stat().st_size
            for path in sorted(root.rglob('*')) if path.is_file()
            and not (path.parent == root / 'data' and path.suffix == '.raw')}


def child(case, root):
    db = Store(root)
    confirmed = advance(db, 1, 1)
    if case != 'published-kill':
        db.slim_catalog()
    round_no = 1 + WINDOW
    if case == 'returned-kill':
        confirmed += advance(db, 2, round_no)
        online = readback(db, round_no)
        write_code = db.write.__func__.__code__

        def hold_reply(frame, event, result):
            if frame.f_code is write_code and event == 'return' and type(result) is int:
                show(dict(ready=case, phase='returned', confirmations=confirmed,
                          online=online, catalog_files=catalog_sizes(root)))
                Event().wait(3 * WATCHDOG)
                raise RuntimeError('parent did not kill returned worker')

        sys.setprofile(hold_reply)
        try:
            db.write(unanswered_samples())
        finally:
            sys.setprofile(None)
        raise RuntimeError('optional batch returned without reaching the reply gate')
    phases = ('staged', 'short') if case == 'short-kill' else ('published',)
    pause = Pause(phases)
    with ThreadPoolExecutor(max_workers=2) as pool:
        options = {'short_after': 5} if case == 'short-kill' else {}
        maintenance = pool.submit(db.slim_catalog, hook=pause, **options)
        try:
            pause.wait(phases[0], maintenance)
            confirmed += pool.submit(advance, db, 2, round_no).result(timeout=WATCHDOG)
            if case == 'short-kill':
                pause.release['staged'].set()
                pause.wait('short', maintenance)
            online = pool.submit(readback, db, round_no).result(timeout=WATCHDOG)
            show(dict(ready=case, phase=phases[-1], confirmations=confirmed, online=online,
                      catalog_files=catalog_sizes(root)))
            Event().wait(2 * WATCHDOG)
            raise RuntimeError('parent did not kill paused worker')
        finally:
            pause.resume_all()


def crash(case, root):
    argv = [sys.executable, '-B', __file__, '--worker', case, str(root)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE, text=True) as worker:
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(worker.stdout, selectors.EVENT_READ)
                if not sel.select(3 * WATCHDOG):
                    raise RuntimeError(f'{case} worker did not report the crash point')
                ready = json.loads(worker.stdout.readline())
            if ready.get('ready') != case:
                raise RuntimeError(f'{case} worker reported an invalid crash point')
            worker.kill()
            status = worker.wait(timeout=WATCHDOG)
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=WATCHDOG)
    if status != -signal.SIGKILL:
        raise RuntimeError(f'{case} worker exit {status} was not SIGKILL')
    confirmed = ready['confirmations']
    if len(confirmed) != 1 + WINDOW or not sequential(confirmed) or not ready['online']['matches']:
        show(dict(case=case, worker_exit=status, ready=ready))
        return False
    db = Store(root)
    cold = readback(db, 1 + WINDOW)
    extra = None
    if case == 'returned-kill' and not cold['matches']:
        possible = readback(db, 1 + WINDOW, unanswered_samples())
        if possible['matches']:
            extra, cold = unanswered_samples(), possible
    report = dict(case=case, worker_exit=status, ready=ready, cold=cold,
                  unanswered_retained=extra is not None)
    if not cold['matches']:
        show(report)
        return False
    continued = advance(db, 2 + WINDOW, 2 + WINDOW)
    after = readback(Store(root), 2 + WINDOW, extra)
    show(dict(report, continued=continued, next_cold=after))
    return sequential(continued, confirmed[-1][0]) and after['matches']


def run(case='all'):
    cases = ('quiet', 'legacy-slim', *CRASH_CASES, 'load') if case == 'all' else (case,)
    failures = []
    errors = []
    for name in cases:
        try:
            with TemporaryDirectory(prefix='forcevault-catalog-') as folder:
                root = Path(folder)
                if name == 'quiet':
                    passed = quiet(root)
                elif name == 'legacy-slim':
                    passed = legacy(root)
                elif name == 'load':
                    passed = load(root)
                else:
                    passed = crash(name, root)
            if not passed:
                failures.append(name)
        except (OSError, ValueError, RuntimeError, FutureTimeout, subprocess.TimeoutExpired) as exc:
            errors.append(name)
            print(f'catalog exercise error in {name}: {type(exc).__name__}: {exc}', file=sys.stderr)
    if failures:
        print(MARKER, ','.join(failures), flush=True)
    return 2 if errors else int(bool(failures))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case', choices=('all', 'quiet', 'legacy-slim', 'load', *CRASH_CASES), default='all')
    parser.add_argument('--worker', nargs=2, metavar=('CASE', 'DIRECTORY'), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        child(args.worker[0], Path(args.worker[1]))
    return run(args.case)


if __name__ == '__main__':
    raise SystemExit(main())
