import unittest


class TestBranchProtectionProbe(unittest.TestCase):
    def test_intentional_failure(self):
        self.fail("Intentional failure to verify required CI checks")


if __name__ == "__main__":
    unittest.main()
