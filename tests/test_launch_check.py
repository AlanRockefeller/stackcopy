"""The packaged-app launch check must not mistake an error dialog for success."""

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "packaging"))

import launch_check  # noqa: E402


class StartupProblemTests(unittest.TestCase):
    def test_running_app_with_its_main_window_passes(self):
        titles = ["Program Manager", "Stackcopy 1.6.4 - Import from card"]
        self.assertIsNone(launch_check.startup_problem(None, "", titles))
        self.assertIsNone(launch_check.startup_problem(None, "", None))

    def test_early_exit_fails_even_with_status_zero(self):
        self.assertIn("status 0", launch_check.startup_problem(0, "", None))

    def test_error_dialog_fails_although_the_process_is_alive(self):
        titles = ["Stackcopy cannot start"]
        self.assertIn(
            "cannot start", launch_check.startup_problem(None, "", titles)
        )
        self.assertIsNotNone(
            launch_check.startup_problem(None, "Stackcopy cannot start", None)
        )

    def test_window_title_matches_the_gui(self):
        source = (ROOT / "stackcopy_gui.py").read_text(encoding="utf-8")
        self.assertIn(f"- {launch_check.WINDOW_TITLE}\")", source)


if __name__ == "__main__":
    unittest.main()
