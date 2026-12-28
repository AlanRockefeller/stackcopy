"""Display-free helper coverage for the explanatory GUI."""

import json
import os
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def load_gui_module():
    try:
        import stackcopy_gui

        return stackcopy_gui
    except ImportError:
        pass

    class AnyModule(types.ModuleType):
        def __getattr__(self, name):
            if name.startswith("__"):
                raise AttributeError(name)
            placeholder = type(name, (object,), {})
            setattr(self, name, placeholder)
            return placeholder

    stubs = {
        name: AnyModule(name)
        for name in (
            "customtkinter",
            "tkinter",
            "tkinter.filedialog",
            "tkinter.messagebox",
        )
        if name not in sys.modules
    }
    with mock.patch.dict(sys.modules, stubs):
        import stackcopy_gui

        return stackcopy_gui


gui = load_gui_module()


def plan_payload(**changes):
    payload = {
        "total": 348,
        "bytes": 8_600_000_000,
        "stacks": 12,
        "stacked_outputs": 12,
        "stack_inputs": 96,
        "others": 240,
        "newest_date": "2026-08-25",
        "dest_lightroom": r"Pictures\Lightroom\2026\2026-08-25",
        "dest_stack_input": r"Pictures\olympus.stack.input.photos\2026\2026-08-25",
        "source_subdirs_scanned": [r"DCIM\100OMSYS", r"DCIM\101OMSYS"],
        "source_is_removable": True,
        "source_would_be_empty_after": True,
    }
    payload.update(changes)
    return payload


class FolderOpenerEnvironmentTests(unittest.TestCase):
    def test_venv_paths_are_removed_without_changing_parent_or_desktop_settings(self):
        venv = os.path.abspath("test-venv")
        bin_dir = os.path.join(venv, "bin")
        original = {
            "PATH": os.pathsep.join((bin_dir, "/usr/local/bin", "/usr/bin")),
            "VIRTUAL_ENV": venv,
            "PYTHONHOME": venv,
            "PYTHONPATH": "/custom/python",
            "DISPLAY": ":1",
            "DBUS_SESSION_BUS_ADDRESS": "unix:path=/session/bus",
        }
        with mock.patch.dict(os.environ, original, clear=True), mock.patch.object(
            sys, "prefix", venv
        ), mock.patch.object(sys, "base_prefix", "/system"), mock.patch.object(
            sys, "exec_prefix", venv
        ):
            env = gui.folder_opener_environment()
            self.assertEqual(dict(os.environ), original)
        self.assertEqual(env["PATH"], os.pathsep.join(("/usr/local/bin", "/usr/bin")))
        for key in ("VIRTUAL_ENV", "PYTHONHOME", "PYTHONPATH"):
            self.assertNotIn(key, env)
        self.assertEqual(env["DISPLAY"], original["DISPLAY"])
        self.assertEqual(env["DBUS_SESSION_BUS_ADDRESS"], original["DBUS_SESSION_BUS_ADDRESS"])

    def test_direct_venv_python_is_handled_without_activation(self):
        venv = os.path.abspath("test-venv")
        with mock.patch.dict(os.environ, {
            "PATH": os.pathsep.join((os.path.join(venv, "bin"), "/usr/bin")),
        }, clear=True), mock.patch.object(sys, "prefix", venv), mock.patch.object(
            sys, "base_prefix", "/system"
        ), mock.patch.object(sys, "exec_prefix", venv):
            self.assertEqual(gui.folder_opener_environment()["PATH"], "/usr/bin")

    def test_frozen_linux_restores_original_library_path(self):
        for original in (None, "", "/system/libs"):
            variables = {"LD_LIBRARY_PATH": "/bundled/libs"}
            if original is not None:
                variables["LD_LIBRARY_PATH_ORIG"] = original
            with mock.patch.dict(os.environ, variables, clear=True), mock.patch.object(
                sys, "frozen", True, create=True
            ), mock.patch.object(sys, "platform", "linux"):
                env = gui.folder_opener_environment()
            self.assertEqual(env.get("LD_LIBRARY_PATH"), original or None)

    def test_linux_folder_button_passes_clean_environment(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._last_dest = "/photos"
        with mock.patch.object(gui.os.path, "isdir", return_value=True), mock.patch.object(
            gui.os, "name", "posix"
        ), mock.patch.object(sys, "platform", "linux"), mock.patch.object(
            gui, "folder_opener_environment", return_value={"PATH": "/usr/bin"}
        ), mock.patch.object(gui.subprocess, "Popen") as popen:
            gui.StackcopyGUI._open_dest(window)
        popen.assert_called_once_with(["xdg-open", "/photos"], env={"PATH": "/usr/bin"})


class PlanParserTests(unittest.TestCase):
    def test_valid_payload_is_normalized(self):
        parsed = gui.parse_plan_json(json.dumps(plan_payload()))
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["total"], 348)
        self.assertEqual(parsed["others"], 240)

    def test_nested_others_total_is_accepted_for_compatibility(self):
        parsed = gui.parse_plan_json(
            json.dumps(plan_payload(others={"total": 240, "photos": 220, "videos": 20}))
        )
        self.assertEqual(parsed["others"], 240)

    def test_malformed_or_inconsistent_payload_degrades_to_no_plan(self):
        self.assertIsNone(gui.parse_plan_json("not json"))
        self.assertIsNone(gui.parse_plan_json(json.dumps(plan_payload(total=349))))
        self.assertIsNone(gui.parse_plan_json(json.dumps(plan_payload(bytes=-1))))


class DatedFolderSummaryTests(unittest.TestCase):
    def test_single_date_discloses_nothing(self):
        summary, folders = gui.dated_folder_summary(
            plan_payload(
                dest_dates=["2026-08-25"],
                dest_dirs=[r"Pictures\Lightroom\2026\2026-08-25"],
            )
        )
        self.assertEqual(summary, "")
        self.assertEqual(folders, [])

    def test_older_cli_without_folder_fields_discloses_nothing(self):
        self.assertEqual(gui.dated_folder_summary(plan_payload()), ("", []))
        self.assertEqual(gui.dated_folder_summary(None), ("", []))

    def test_multiple_dates_name_every_folder(self):
        dirs = [
            r"Pictures\Lightroom\2026\2026-08-23",
            r"Pictures\Lightroom\2026\2026-08-25",
            r"Pictures\olympus.stack.input.photos\2026\2026-08-25",
        ]
        summary, folders = gui.dated_folder_summary(
            plan_payload(
                dest_dates=["2026-08-23", "2026-08-25"], dest_dirs=dirs
            )
        )
        self.assertIn("2 dates", summary)
        self.assertIn("2026-08-23 to 2026-08-25", summary)
        self.assertIn("3 dated folders", summary)
        self.assertEqual(folders, dirs)


class DestinationChangeTests(unittest.TestCase):
    def test_paths_follow_dates_for_each_destination_without_changing_counts(self):
        plan = plan_payload(
            dest_lightroom_dates=["2026-08-23", "2026-08-25"],
            dest_stack_input_dates=["2026-08-25"],
        )
        updated = gui.update_plan_destinations(plan, "/photos", "/inputs")
        self.assertEqual(updated["dest_lightroom"], os.path.join("/photos", "2026", "2026-08-25"))
        self.assertEqual(updated["dest_stack_input"], os.path.join("/inputs", "2026", "2026-08-25"))
        self.assertEqual(updated["dest_dirs"], [
            os.path.join("/inputs", "2026", "2026-08-25"),
            os.path.join("/photos", "2026", "2026-08-23"),
            os.path.join("/photos", "2026", "2026-08-25"),
        ])
        self.assertEqual(updated["total"], plan["total"])
        self.assertEqual(updated["bytes"], plan["bytes"])
        self.assertNotEqual(updated["dest_lightroom"], plan["dest_lightroom"])

    def test_shared_destinations_can_split_and_merge_without_losing_roles(self):
        plan = plan_payload(
            dest_lightroom_dates=["2026-08-25"],
            dest_stack_input_dates=["2026-08-25"],
        )
        merged = gui.update_plan_destinations(plan, "/shared", "/shared")
        self.assertEqual(merged["dest_dirs"], [os.path.join("/shared", "2026", "2026-08-25")])
        split = gui.update_plan_destinations(merged, "/photos", "/inputs")
        self.assertEqual(len(split["dest_dirs"]), 2)

    def test_destination_change_preserves_completed_or_pending_scan(self):
        for plan in (None, plan_payload()):
            window = mock.Mock(spec=gui.StackcopyGUI)
            window._plan = plan
            window._plan_generation = 7
            window.dst_var = mock.Mock()
            window.dst_var.get.return_value = "/photos"
            window.stk_var = mock.Mock()
            window.stk_var.get.return_value = "/inputs"
            gui.StackcopyGUI._on_destination_changed(window)
            window._schedule_plan_scan.assert_not_called()
            window._cancel_plan_scan.assert_not_called()
            self.assertEqual(window._plan_generation, 7)
            window._refresh_idle_plan.assert_called_once()

    def test_scan_result_uses_current_destinations(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window.dst_var = mock.Mock()
        window.dst_var.get.return_value = "/latest/photos"
        window.stk_var = mock.Mock()
        window.stk_var.get.return_value = "/latest/inputs"
        window.source_scan_var = mock.Mock()
        gui.StackcopyGUI._apply_plan(window, plan_payload(
            dest_lightroom_dates=["2026-08-25"],
            dest_stack_input_dates=["2026-08-25"],
        ))
        self.assertEqual(window._plan["dest_lightroom"], os.path.join("/latest/photos", "2026", "2026-08-25"))
        self.assertEqual(window._plan["dest_stack_input"], os.path.join("/latest/inputs", "2026", "2026-08-25"))

    def test_empty_plan_uses_destination_roots(self):
        updated = gui.update_plan_destinations(
            plan_payload(newest_date=None), "/photos", "/inputs"
        )
        self.assertEqual(updated["dest_lightroom"], "/photos")
        self.assertEqual(updated["dest_dirs"], [])


class OtherCardFilesTests(unittest.TestCase):
    def test_no_note_when_card_holds_only_media(self):
        self.assertEqual(gui.describe_other_card_files(plan_payload()), "")
        self.assertEqual(gui.describe_other_card_files(None), "")

    def test_trivial_only_is_a_gentle_ignore_message(self):
        note = gui.describe_other_card_files(
            plan_payload(other_files=0, other_files_trivial=4)
        )
        self.assertIn("safe to ignore", note)
        self.assertIn("format the card in the camera", note)

    def test_real_data_triggers_a_keep_warning(self):
        note = gui.describe_other_card_files(
            plan_payload(
                other_files=2,
                other_files_bytes=5_000_000,
                other_files_trivial=3,
                other_file_kinds={".TXT": 1, ".PDF": 1},
                other_file_examples=["notes.txt", "invoice.pdf"],
            )
        )
        self.assertIn("not photos or videos", note)
        self.assertIn("notes.txt", note)
        self.assertIn("Copy anything you want to keep", note)
        self.assertIn("format the card in the camera", note)

    def test_post_import_notice_carries_extra_and_tiny_file_warning(self):
        title, body = gui.post_import_card_notice(
            plan_payload(
                other_files=2,
                other_files_bytes=5_000_000,
                other_files_trivial=3,
                other_file_kinds={".TXT": 2},
            ),
            leave_on_card=True,
        )
        self.assertEqual(title, "Before you format the card")
        self.assertIn("not photos or videos", body)
        self.assertIn("3 tiny camera files are ignored", body)
        self.assertIn("format the card in the camera", body)

    def test_post_import_notice_always_includes_formatting_advice(self):
        title, body = gui.post_import_card_notice(
            plan_payload(), leave_on_card=True
        )
        self.assertEqual(title, "Before your next shoot")
        self.assertIn("format the card in the camera", body)

    def test_post_import_notice_is_omitted_for_non_removable_source(self):
        notice = gui.post_import_card_notice(
            plan_payload(
                source_is_removable=False,
                other_files=1,
                other_files_bytes=100,
            ),
            leave_on_card=False,
        )
        self.assertIsNone(notice)


class PlanScanActivityTests(unittest.TestCase):
    def test_scan_activity_bar_starts_and_stops_with_scan(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_slow_after = None
        window._plan_scanning = False
        window._running = False
        window.source_scan_progress = mock.Mock()
        window.source_scan_var = mock.Mock()
        window.start_btn = mock.Mock()

        gui.StackcopyGUI._set_plan_scanning(window, True)
        window.source_scan_progress.grid.assert_called_once_with()
        window.source_scan_progress.start.assert_called_once_with()
        window.start_btn.configure.assert_called_with(state="normal")

        gui.StackcopyGUI._set_plan_scanning(window, False)
        window.source_scan_progress.stop.assert_called_once_with()
        window.source_scan_progress.grid_remove.assert_called_once_with()

    def test_import_stays_disabled_during_scan_when_an_import_is_running(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_slow_after = None
        window._plan_scanning = False
        window._running = True
        window.source_scan_progress = mock.Mock()
        window.source_scan_progress.cget.return_value = "indeterminate"
        window.source_scan_var = mock.Mock()
        window.start_btn = mock.Mock()

        gui.StackcopyGUI._set_plan_scanning(window, True)

        window.start_btn.configure.assert_called_once_with(state="disabled")

    def test_repeated_scanning_calls_do_not_restart_activity_bar(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_slow_after = None
        window._plan_scanning = False
        window._running = False
        window.source_scan_progress = mock.Mock()
        window.source_scan_var = mock.Mock()
        window.start_btn = mock.Mock()

        window.source_scan_progress.cget.return_value = "indeterminate"

        gui.StackcopyGUI._set_plan_scanning(window, True)
        gui.StackcopyGUI._set_plan_scanning(window, True)
        gui.StackcopyGUI._set_plan_scanning(window, True)

        window.source_scan_progress.start.assert_called_once_with()

    def test_a_rescan_returns_a_filling_bar_to_activity_mode(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_slow_after = None
        window._plan_scanning = True
        window._running = False
        window.source_scan_progress = mock.Mock()
        window.source_scan_progress.cget.return_value = "determinate"
        window.source_scan_var = mock.Mock()
        window.start_btn = mock.Mock()

        gui.StackcopyGUI._set_plan_scanning(window, True)

        window.source_scan_progress.configure.assert_called_once_with(
            mode="indeterminate"
        )
        window.source_scan_progress.start.assert_called_once_with()

    def test_metadata_progress_fills_the_scan_bar_and_names_the_counts(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_slow_after = None
        window._scan_found = None
        window.source_scan_progress = mock.Mock()
        window.source_scan_progress.cget.return_value = "indeterminate"
        window.source_scan_var = mock.Mock()

        gui.StackcopyGUI._show_plan_progress(
            window, {"phase": "scanned", "files": "3460", "other": "3"}
        )
        gui.StackcopyGUI._show_plan_progress(
            window, {"phase": "metadata", "done": "450", "total": "1800"}
        )

        window.source_scan_var.set.assert_called_with(
            "Found 3,460 photos and videos - checking 1,800 JPEGs for camera "
            "stacks (450 of 1,800)…"
        )
        window.source_scan_progress.stop.assert_called_once_with()
        window.source_scan_progress.configure.assert_called_once_with(
            mode="determinate"
        )
        window.source_scan_progress.set.assert_called_once_with(0.25)


class ScanProgressTextTests(unittest.TestCase):
    def test_found_files_are_reported_as_soon_as_the_walk_finishes(self):
        self.assertEqual(
            gui.scan_progress_text({"phase": "scanned", "files": "12"}, 12),
            "Found 12 photos and videos",
        )
        self.assertEqual(
            gui.scan_progress_text({"phase": "scanned", "files": "1"}, 1),
            "Found 1 photo or video",
        )

    def test_metadata_progress_without_a_walk_count_still_reads_naturally(self):
        self.assertEqual(
            gui.scan_progress_text(
                {"phase": "metadata", "done": "1", "total": "1"}, None
            ),
            "Checking 1 JPEG for camera stacks (1 of 1)…",
        )

    def test_other_phases_and_empty_metadata_are_not_described(self):
        self.assertIsNone(gui.scan_progress_text({"phase": "copy"}, 5))
        self.assertIsNone(
            gui.scan_progress_text({"phase": "metadata", "total": "0"}, 5)
        )

    def test_metadata_cache_lives_in_a_private_session_directory(self):
        with mock.patch.object(gui, "_metadata_cache_dir", None):
            path = gui.metadata_cache_path()
            try:
                self.assertEqual(os.path.basename(path), gui.METADATA_CACHE_FILENAME)
                cache_dir = os.path.dirname(path)
                self.assertTrue(os.path.isdir(cache_dir))
                self.assertTrue(
                    os.path.basename(cache_dir).startswith("stackcopy-metadata-")
                )
                # Every scan and import in one session shares the same file.
                self.assertEqual(gui.metadata_cache_path(), path)
            finally:
                shutil.rmtree(os.path.dirname(path), ignore_errors=True)

    def test_a_new_session_does_not_inherit_the_previous_cache(self):
        with mock.patch.object(gui, "_metadata_cache_dir", None):
            first = gui.metadata_cache_path()
        with mock.patch.object(gui, "_metadata_cache_dir", None):
            second = gui.metadata_cache_path()
        try:
            self.assertNotEqual(os.path.dirname(first), os.path.dirname(second))
        finally:
            shutil.rmtree(os.path.dirname(first), ignore_errors=True)
            shutil.rmtree(os.path.dirname(second), ignore_errors=True)

    def test_clearing_the_metadata_cache_removes_its_file(self):
        with mock.patch.object(gui, "_metadata_cache_dir", None):
            path = gui.metadata_cache_path()
            try:
                Path(path).write_text("{}", encoding="utf-8")
                gui.clear_metadata_cache()
                self.assertFalse(os.path.exists(path))
                gui.clear_metadata_cache()  # already gone: still fine
            finally:
                shutil.rmtree(os.path.dirname(path), ignore_errors=True)

    def test_card_change_clears_the_cache_and_rescans_a_reinserted_source(self):
        app = types.SimpleNamespace(
            _card_poll_busy=True,
            _known_cards=set(),
            _running=False,
            src_var=mock.Mock(get=mock.Mock(return_value="/media/card/DCIM")),
            _on_path_changed=mock.Mock(),
        )
        with mock.patch.object(gui, "clear_metadata_cache") as clear:
            gui.StackcopyGUI._handle_cards(app, ["/media/card"])
        clear.assert_called_once_with()
        app._on_path_changed.assert_called_once_with()

    def test_an_unchanged_card_set_keeps_the_cache(self):
        app = types.SimpleNamespace(
            _card_poll_busy=True,
            _known_cards={"/media/card"},
            _running=False,
            src_var=mock.Mock(get=mock.Mock(return_value="/media/card")),
            _on_path_changed=mock.Mock(),
        )
        with mock.patch.object(gui, "clear_metadata_cache") as clear:
            gui.StackcopyGUI._handle_cards(app, ["/media/card"])
        clear.assert_not_called()
        app._on_path_changed.assert_not_called()


class ResultCardNoticeTests(unittest.TestCase):
    @staticmethod
    def result_window(plan):
        window = mock.Mock(spec=gui.StackcopyGUI)
        for name in (
            "activity",
            "running_controls",
            "result_controls",
            "open_btn",
            "result_action_btn",
            "result_settings_btn",
            "phase_var",
            "meta_var",
            "result_body_var",
            "result_body_label",
            "progress",
            "current_file_label",
            "card_followup_note",
            "card_followup_title_var",
            "card_followup_body_var",
            "card_followup_body_label",
            "after_idle",
        ):
            setattr(window, name, mock.Mock())
        window._plan = plan
        window.mode_var = mock.Mock()
        window.mode_var.get.return_value = gui.COPY_MODE
        return window

    def test_card_warning_is_shown_after_success(self):
        window = self.result_window(
            plan_payload(other_files=1, other_files_bytes=100, other_files_trivial=2)
        )

        gui.StackcopyGUI._show_result(
            window,
            "1 file imported",
            "done",
            problems=0,
            allow_open=True,
            success=True,
        )

        window.card_followup_note.grid.assert_called_once_with()
        body = window.card_followup_body_var.set.call_args.args[0]
        self.assertIn("not photos or videos", body)
        self.assertIn("2 tiny camera files are ignored", body)
        window.after_idle.assert_called_once_with(window._scroll_result_into_view)

    def test_card_warning_is_hidden_when_import_did_not_succeed(self):
        window = self.result_window(
            plan_payload(other_files=1, other_files_bytes=100, other_files_trivial=2)
        )

        gui.StackcopyGUI._show_result(
            window,
            "Import did not finish",
            "failed",
            problems=1,
            allow_open=False,
        )

        window.card_followup_note.grid.assert_not_called()
        window.card_followup_note.grid_remove.assert_called_once_with()

    def test_retry_result_offers_the_same_operation_again(self):
        window = self.result_window(plan_payload())

        gui.StackcopyGUI._show_result(
            window,
            "Import cancelled",
            "Completed files are safe.",
            problems=0,
            allow_open=True,
            retry_label="Continue import",
        )

        window.open_btn.configure.assert_called_once_with(state="normal")
        window.result_action_btn.configure.assert_called_once_with(
            text="Continue import", command=window._retry_current_operation
        )
        # The way back to the source/destination/advanced settings stays.
        window.result_settings_btn.grid.assert_called_once_with()
        window.result_settings_btn.grid_remove.assert_not_called()

    def test_ordinary_result_restores_the_import_another_card_action(self):
        window = self.result_window(plan_payload())

        gui.StackcopyGUI._show_result(
            window,
            "1 file imported",
            "done",
            problems=0,
            allow_open=True,
            success=True,
        )

        window.result_action_btn.configure.assert_called_once_with(
            text="Import another card", command=window._import_another
        )
        window.result_settings_btn.grid_remove.assert_called_once_with()
        window.result_settings_btn.grid.assert_not_called()

    def test_completion_scrolls_to_the_visible_result_area(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window.body = mock.Mock()
        window.body._parent_canvas = mock.Mock()

        gui.StackcopyGUI._scroll_result_into_view(window)

        window.body._parent_canvas.yview_moveto.assert_called_once_with(1.0)

    def test_card_warning_is_hidden_for_non_removable_source(self):
        window = self.result_window(plan_payload(source_is_removable=False))

        gui.StackcopyGUI._show_result(
            window,
            "1 file imported",
            "done",
            problems=0,
            allow_open=True,
            success=True,
        )

        window.card_followup_note.grid.assert_not_called()
        window.card_followup_note.grid_remove.assert_called_once_with()


class InterruptedResultTests(unittest.TestCase):
    @staticmethod
    def window(*, preview: bool = False):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._terminated_by_user = True
        window._close_when_stopped = False
        window._proc = mock.Mock()
        window._pending = ([], "/photos", "/stacks", preview)
        window.progress = mock.Mock()
        return window

    def test_cancelled_import_can_continue_and_open_its_destination(self):
        window = self.window()

        gui.StackcopyGUI._handle_done(window, 143)

        window._show_result.assert_called_once_with(
            "Import cancelled",
            "Completed files are safe. Continue the import to pick up "
            "everything left on the card.",
            problems=0,
            allow_open=True,
            retry_label="Continue import",
        )

    def test_cancelled_preview_only_offers_to_retry_the_preview(self):
        window = self.window(preview=True)

        gui.StackcopyGUI._handle_done(window, 143)

        window._show_result.assert_called_once_with(
            "Preview cancelled",
            "Nothing was moved. You can retry the preview.",
            problems=0,
            allow_open=False,
            retry_label="Retry preview",
        )

    def test_declined_low_space_warning_can_be_retried(self):
        window = self.window()
        window._terminated_by_user = False
        window._low_space_report = {"destination": "/photos"}
        window._assume_yes = False

        with mock.patch.object(gui.messagebox, "askyesno", return_value=False):
            gui.StackcopyGUI._handle_done(window, 1)

        window._show_result.assert_called_once_with(
            "Import stopped - low disk space",
            "No new file was started after the space check. Free some space, "
            "then try the import again.",
            problems=0,
            allow_open=True,
            retry_label="Try import again",
        )


class FailedRunResultTests(unittest.TestCase):
    """A card that drops out mid-import must leave a way to continue."""

    @staticmethod
    def window(source: str, *, preview: bool = False, degraded: bool = False):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._terminated_by_user = False
        window._close_when_stopped = False
        window._proc = mock.Mock()
        window._low_space_report = None
        window._assume_yes = False
        window._log_lines = ["Failures: 3\n"]
        window._total = 10
        window._degraded = degraded
        window._plan = None
        args = ["--lightroomimport", source] + (["--dry"] if preview else [])
        window._pending = (args, "/photos", "/stacks", preview)
        window.progress = mock.Mock()
        return window

    def test_disconnected_card_offers_to_continue_after_reconnecting(self):
        missing = os.path.join(tempfile.gettempdir(), "stackcopy-no-such-card")
        window = self.window(missing)

        gui.StackcopyGUI._handle_done(window, 1)

        args, kwargs = window._show_result.call_args
        self.assertEqual(args[0], "Import did not finish")
        self.assertIn("Reconnect it, then choose Continue import", args[1])
        self.assertEqual(kwargs["retry_label"], "Continue import")
        self.assertTrue(kwargs["allow_open"])
        self.assertEqual(kwargs["problems"], 3)

    def test_failed_import_with_source_present_can_still_continue(self):
        with tempfile.TemporaryDirectory() as source:
            window = self.window(source)
            gui.StackcopyGUI._handle_done(window, 1)

        args, kwargs = window._show_result.call_args
        self.assertNotIn("Reconnect", args[1])
        self.assertEqual(kwargs["retry_label"], "Continue import")

    def test_degraded_import_keeps_its_caution_and_can_continue(self):
        missing = os.path.join(tempfile.gettempdir(), "stackcopy-no-such-card")
        window = self.window(missing, degraded=True)

        gui.StackcopyGUI._handle_done(window, 1)

        args, kwargs = window._show_result.call_args
        self.assertEqual(args[0], "Import finished, but not as planned")
        self.assertIn("review the log before erasing the card", args[1])
        self.assertIn("Reconnect it", args[1])
        self.assertEqual(kwargs["retry_label"], "Continue import")

    def test_failed_preview_offers_to_retry_the_preview(self):
        missing = os.path.join(tempfile.gettempdir(), "stackcopy-no-such-card")
        window = self.window(missing, preview=True)

        gui.StackcopyGUI._handle_done(window, 1)

        args, kwargs = window._show_result.call_args
        self.assertEqual(args[0], "Preview did not finish")
        self.assertEqual(kwargs["retry_label"], "Retry preview")
        self.assertFalse(kwargs["allow_open"])


class ConditionalScrollbarTests(unittest.TestCase):
    def test_scrollbar_is_hidden_when_content_fits_and_restored_when_needed(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._body_scrollbar_visible = None
        window.body = mock.Mock()
        window.body._parent_canvas = mock.Mock()
        window.body._scrollbar = mock.Mock()
        window.body._parent_canvas.winfo_height.return_value = 700
        window.body.winfo_reqheight.return_value = 650

        gui.StackcopyGUI._update_body_scrollbar(window)
        window.body._scrollbar.grid_remove.assert_called_once_with()

        window.body.winfo_reqheight.return_value = 750
        gui.StackcopyGUI._update_body_scrollbar(window)
        window.body._scrollbar.grid.assert_called_once_with()


class TimeRemainingTests(unittest.TestCase):
    def test_waits_for_both_time_and_file_warmup(self):
        self.assertIsNone(gui.estimate_remaining_seconds(14, 20, 100, 200, 1000))
        self.assertIsNone(gui.estimate_remaining_seconds(60, 4, 100, 200, 1000))
        self.assertEqual(gui.estimate_remaining_seconds(15, 5, 100, 200, 1000), 60)

    def test_mixed_file_sizes_do_not_change_estimate_at_constant_byte_rate(self):
        # Five small JPGs, then a large RAW: file count makes the ETA jump,
        # while byte throughput correctly predicts the same finishing time.
        early = gui.estimate_remaining_seconds(20, 5, 100, 100, 1000)
        later = gui.estimate_remaining_seconds(40, 6, 100, 200, 1000)
        self.assertEqual(early, 180)
        self.assertEqual(later, 160)
        self.assertEqual(20 + early, 40 + later)

    def test_handles_no_work_and_completion(self):
        for done, total, completed_bytes, total_bytes in (
            (0, 0, 0, 0), (0, 100, 0, 1000), (5, 100, 0, 1000),
            (5, 100, 0, 0), (5, 100, 1000, 1000), (100, 100, 1000, 1000),
        ):
            with self.subTest(done=done, total=total, completed_bytes=completed_bytes):
                self.assertIsNone(gui.estimate_remaining_seconds(
                    60, done, total, completed_bytes, total_bytes
                ))

    def test_old_cli_can_fall_back_to_file_count(self):
        self.assertEqual(gui.estimate_remaining_seconds(20, 5, 50), 180)

    def test_gui_excludes_preparation_and_uses_current_import_byte_counts(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._started_at = 400  # Ten minutes of scanning and safety checks.
        window._pending = None
        window._plan = plan_payload(bytes=999999999)
        window._bucket_done = {"stack_output": 0, "stack_input": 0, "other": 0}
        for name in ("progress", "phase_var", "current_file_var", "meta_var"):
            setattr(window, name, mock.Mock())
        window._update_meta.side_effect = lambda: gui.StackcopyGUI._update_meta(window)
        with mock.patch.object(gui.time, "perf_counter", side_effect=[1000, 1030]):
            gui.StackcopyGUI._handle_progress(
                window, "@@SCPROGRESS phase=start done=0 total=10 bytes_total=10240"
            )
            gui.StackcopyGUI._handle_progress(
                window, "@@SCPROGRESS phase=copy done=5 total=10 "
                "bytes_done=2048 bytes_total=10240 role=other file=A.ORF"
            )
        window.meta_var.set.assert_called_with(
            "5 of 10 files · 2.0 KB · about 2 minutes left"
        )

        # Preview work has no transfer ETA, and completion clears the ETA.
        window._pending = ([], "", "", True)
        gui.StackcopyGUI._update_meta(window)
        window.meta_var.set.assert_called_with("5 of 10 files · 2.0 KB")
        window._pending = None
        gui.StackcopyGUI._handle_progress(
            window, "@@SCPROGRESS phase=done done=10 total=10 "
            "bytes_done=10240 bytes_total=10240"
        )
        window.meta_var.set.assert_called_with("10 of 10 files · 10.0 KB")


class ProgressParserTests(unittest.TestCase):
    def test_role_and_stack_output_name_survive_spaces(self):
        fields, filename = gui.parse_progress(
            "@@SCPROGRESS phase=move done=31 total=348 role=stack_input "
            "stack_output_name=P8081918%20stacked.jpg file=P8081912.ORF\n"
        )
        self.assertEqual(fields["role"], "stack_input")
        self.assertEqual(fields["stack_output_name"], "P8081918 stacked.jpg")
        self.assertEqual(filename, "P8081912.ORF")

    def test_recorded_progress_sequence_counts_each_lines_own_role(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._total = 0
        window._done = 0
        window._current_role = None
        window._bucket_done = {"stack_output": 0, "stack_input": 0, "other": 0}
        window._degraded = False
        window._plan = plan_payload(
            total=5, stacked_outputs=1, stack_inputs=2, others=2
        )
        window.progress = mock.Mock()
        window.phase_var = mock.Mock()
        window.current_file_var = mock.Mock()

        lines = [
            "@@SCPROGRESS phase=start done=0 total=5",
            "@@SCPROGRESS phase=move done=0 total=5 role=stack_output file=A.JPG",
            "@@SCPROGRESS phase=move done=1 total=5 role=stack_input file=A.ORF",
            "@@SCPROGRESS phase=move done=2 total=5 role=stack_input file=B.ORF",
            "@@SCPROGRESS phase=move done=3 total=5 role=other file=C.JPG",
            "@@SCPROGRESS phase=move done=4 total=5 role=other file=D.MOV",
            "@@SCPROGRESS phase=done done=5 total=5 degraded=0",
        ]
        for line in lines:
            gui.StackcopyGUI._handle_progress(window, line)

        self.assertEqual(
            window._bucket_done,
            {"stack_output": 1, "stack_input": 2, "other": 2},
        )
        self.assertEqual(window._done, 5)
        window.progress.set.assert_called_with(1.0)


class ButtonLabelTests(unittest.TestCase):
    def test_plan_count_and_mode_drive_primary_label(self):
        plan = plan_payload()
        self.assertEqual(
            gui.import_button_label(plan, leave_on_card=False), "Move 348 files"
        )
        self.assertEqual(
            gui.import_button_label(plan, leave_on_card=True), "Copy 348 files"
        )

    def test_no_plan_uses_generic_label(self):
        self.assertEqual(
            gui.import_button_label(None, leave_on_card=False), "Start import"
        )

    def test_preview_label_is_explicitly_non_destructive(self):
        self.assertEqual(
            gui.import_button_label(plan_payload(), leave_on_card=False, preview=True),
            "Preview without moving anything",
        )


class ModeChangeTests(unittest.TestCase):
    def test_mode_change_relabels_cached_plan_without_scheduling_a_scan(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._plan_generation = 7
        window._plan = plan_payload()

        gui.StackcopyGUI._on_mode_changed(window, gui.COPY_MODE)

        window._sync_mode_help.assert_called_once_with()
        window._schedule_save.assert_called_once_with()
        window._refresh_idle_plan.assert_called_once_with()
        window._schedule_plan_scan.assert_not_called()
        self.assertEqual(window._plan_generation, 7)
        self.assertEqual(window._plan, plan_payload())

    def test_card_empty_expectation_is_derived_from_current_mode(self):
        plan = plan_payload()
        self.assertTrue(gui.source_will_be_empty(plan, leave_on_card=False))
        self.assertFalse(gui.source_will_be_empty(plan, leave_on_card=True))


class ImportAnotherTests(unittest.TestCase):
    def test_keeps_remembered_source_and_rescans_it(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window.activity = mock.Mock()
        window.actions = mock.Mock()
        window.src_var = mock.Mock()
        window._plan = plan_payload()
        window._plan_generation = 4

        gui.StackcopyGUI._import_another(window)

        window.src_var.set.assert_not_called()
        self.assertIsNone(window._plan)
        self.assertEqual(window._plan_generation, 5)
        window._refresh_idle_plan.assert_called_once_with()
        window._schedule_plan_scan.assert_called_once_with()

    def test_retry_repeats_the_pending_import_mode(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._pending = (["--lightroomimport", "/card"], "/photos", "/stacks", False)

        gui.StackcopyGUI._retry_current_operation(window)

        window._start.assert_called_once_with(False)

    def test_retry_repeats_a_preview_without_moving_files(self):
        window = mock.Mock(spec=gui.StackcopyGUI)
        window._pending = (
            ["--lightroomimport", "/card", "--dry"],
            "/photos",
            "/stacks",
            True,
        )

        gui.StackcopyGUI._retry_current_operation(window)

        window._start.assert_called_once_with(True)


class TerminalSummaryTests(unittest.TestCase):
    def test_success_metrics_include_time_bytes_rate_and_failure_state(self):
        self.assertEqual(
            gui.success_metrics(20.0, 10 * 1024 * 1024),
            "20.0 seconds · 10.0 MB · 512.0 KB/s · nothing failed",
        )

    def test_success_metrics_pluralize_reported_problems(self):
        self.assertEqual(gui.success_metrics(1.0, 0, 1), "1.0 seconds · 1 problem")
        self.assertEqual(gui.success_metrics(1.0, 0, 3), "1.0 seconds · 3 problems")

    def test_cli_summary_uses_final_failure_and_import_counts(self):
        parsed = gui.parse_cli_summary(
            "Files safely placed: 348\n  Failures: 0\n"
            "Done. Imported 348 files in 18.4 seconds\n"
        )
        self.assertEqual(parsed, {"problems": 0, "imported": 348})


class CardDetectionTests(unittest.TestCase):
    MOUNTS = (
        "/dev/nvme0n1p5 /boot vfat rw 0 0\n"
        "/dev/mmcblk0p1 /run/media/alan/OM\\040SYSTEM exfat rw 0 0\n"
        "server:/share /mnt/photos nfs4 rw 0 0\n"
        "/dev/sdb1 /media/usb vfat rw 0 0\n"
        "C:\\134 /mnt/c 9p rw 0 0\n"
        "portal /run/user/1000/doc fuse.portal rw 0 0\n"
    )

    def test_linux_candidates_are_removable_mounts_with_decoded_names(self):
        self.assertEqual(
            gui._linux_card_candidates(self.MOUNTS),
            ["/run/media/alan/OM SYSTEM", "/media/usb", "/mnt/c"],
        )

    def test_inserted_card_replaces_a_remembered_non_card_folder(self):
        with mock.patch.object(gui, "path_is_within", lambda p, r: p.startswith(r)):
            self.assertEqual(
                gui.choose_startup_source("/home/me/old", ["/media/CARD"]),
                "/media/CARD",
            )
            self.assertEqual(
                gui.choose_startup_source("/media/CARD/DCIM", ["/media/CARD"]),
                "/media/CARD/DCIM",
            )
            self.assertEqual(gui.choose_startup_source("/home/me/old", []), "/home/me/old")
            self.assertEqual(gui.choose_startup_source("", []), "")

    def test_find_camera_cards_requires_a_dcim_folder(self):
        import tempfile

        with tempfile.TemporaryDirectory() as root:
            card = Path(root, "card")
            (card / "DCIM").mkdir(parents=True)
            disk = Path(root, "disk")
            disk.mkdir()
            with mock.patch.object(gui.os, "name", "posix"), mock.patch.object(
                gui.sys, "platform", "linux"
            ), mock.patch.object(
                gui, "_linux_card_candidates", return_value=[str(card), str(disk)]
            ), mock.patch("builtins.open", mock.mock_open(read_data="")):
                self.assertEqual(gui.find_camera_cards(), [str(card)])


class DisplayScaleTests(unittest.TestCase):
    def test_override_then_gdk_then_qt_then_xft(self):
        self.assertEqual(
            gui.linux_display_scale({"STACKCOPY_UI_SCALE": "1.5", "GDK_SCALE": "2"}),
            1.5,
        )
        self.assertEqual(gui.linux_display_scale({"GDK_SCALE": "2"}), 2.0)
        self.assertEqual(
            gui.linux_display_scale({"GDK_SCALE": "2", "GDK_DPI_SCALE": "0.75"}), 1.5
        )
        self.assertEqual(gui.linux_display_scale({"QT_SCALE_FACTOR": "1.25"}), 1.25)
        self.assertEqual(gui.linux_display_scale({}, "Xft.dpi:\t192\n"), 2.0)
        self.assertEqual(gui.linux_display_scale({}), 1.0)

    def test_nonsense_hints_are_ignored(self):
        self.assertEqual(gui.linux_display_scale({"GDK_SCALE": "banana"}), 1.0)
        self.assertEqual(gui.linux_display_scale({"GDK_SCALE": "0"}), 1.0)

    def test_tk_without_scalable_fonts_is_explained(self):
        problem = gui.scalable_fonts_problem("x11")
        self.assertIn("Xft", problem)
        self.assertIn("python3-tk", problem)
        for font_system in ("xft", "gdi", "cocoa"):
            self.assertIsNone(gui.scalable_fonts_problem(font_system))

    def test_window_identifies_itself_to_the_desktop(self):
        class Constructed(Exception):
            pass

        base = gui.StackcopyGUI.__mro__[1]
        with mock.patch.object(base, "__init__", side_effect=Constructed) as init:
            with self.assertRaises(Constructed):
                gui.StackcopyGUI()
        self.assertEqual(init.call_args.kwargs, {"className": "Stackcopy"})


if __name__ == "__main__":
    unittest.main()
