import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_rust_coverage", Path(__file__).with_name("check-rust-coverage.py")
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

BASE = {("src/a.rs", 1): True, ("src/a.rs", 2): True}
LOWER = {("src/a.rs", 1): True, ("src/a.rs", 2): False}


class CheckTest(unittest.TestCase):
    def test_decrease_without_rust_changes_passes(self):
        module.check(BASE, LOWER, "")

    def test_decrease_with_rust_changes_fails(self):
        diff = "+++ b/src/a.rs\n@@ -1 +1 @@\n"
        with self.assertRaisesRegex(SystemExit, "Workspace line coverage decreased"):
            module.check(BASE, LOWER, diff)

    def test_decrease_after_deleting_rust_lines_fails(self):
        diff = "--- a/src/b.rs\n+++ /dev/null\n@@ -1,3 +0,0 @@\n"
        with self.assertRaisesRegex(SystemExit, "Workspace line coverage decreased"):
            module.check(BASE, LOWER, diff)


if __name__ == "__main__":
    unittest.main()
