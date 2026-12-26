"""Run the full regression suite; CI requires a real PostgreSQL and no skips."""
import os
import sys
import unittest


def main():
    if not os.environ.get('AMD_TEST_POSTGRES_DSN'):
        print('CI requires AMD_TEST_POSTGRES_DSN', file=sys.stderr)
        return 1
    suite = unittest.defaultTestLoader.discover('tests')
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if result.skipped:
        print('CI requires no skipped tests (including PostgreSQL)', file=sys.stderr)
    return 0 if result.wasSuccessful() and not result.skipped else 1


if __name__ == '__main__':
    sys.exit(main())
