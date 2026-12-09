import unittest

from incident import run


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.discover('tests')
    original = unittest.TextTestRunner(verbosity=2).run(suite)
    incident = run()
    raise SystemExit(2 if incident == 2 else int(not original.wasSuccessful() or incident != 0))
