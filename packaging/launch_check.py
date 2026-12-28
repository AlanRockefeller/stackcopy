#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Start a built Stackcopy GUI and check that its main window comes up.

The build workflow runs this against the packaged app, because PyInstaller can
finish without errors and still produce an app that cannot start.  A process
that merely stays alive is not enough: a packaged app with missing libraries
sits there showing an error dialog.  So on Windows the main window's title must
appear, and elsewhere nothing may be reported on stderr.

Usage:
    python packaging/launch_check.py EXECUTABLE [--screenshot PNG] [--seconds N]

--screenshot captures the whole screen and needs Pillow.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
import time
from pathlib import Path

WINDOW_TITLE = "Import from card"
FAILURE_MARKERS = ("Traceback (most recent call last)", "cannot start", "Failed to")


def windows_titles() -> list[str]:
    """Titles of all visible top-level windows."""
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    titles: list[str] = []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def visit(window, _parameter):
        if user32.IsWindowVisible(window):
            buffer = ctypes.create_unicode_buffer(512)
            user32.GetWindowTextW(window, buffer, 512)
            if buffer.value:
                titles.append(buffer.value)
        return True

    user32.EnumWindows(visit, 0)
    return titles


def startup_problem(
    returncode: int | None, output: str, titles: list[str] | None
) -> str | None:
    """Say what went wrong, or None. ``titles`` is None where unavailable."""
    if returncode is not None:
        return f"the app exited with status {returncode}"
    if any(marker in output for marker in FAILURE_MARKERS):
        return "the app reported an error"
    if titles is not None and not any(WINDOW_TITLE in title for title in titles):
        return f"no window titled {WINDOW_TITLE!r}; visible windows: {titles}"
    return None


def take_screenshot(path: Path) -> None:
    """Save the screen. A failure here says nothing about the app itself."""
    try:
        from PIL import ImageGrab

        path.parent.mkdir(parents=True, exist_ok=True)
        ImageGrab.grab().save(path)
        print(f"Screenshot saved to {path}")
    except Exception as error:  # noqa: BLE001
        print(f"WARNING: no screenshot: {error}", file=sys.stderr)


def stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("--screenshot", type=Path)
    parser.add_argument("--seconds", type=float, default=15)
    args = parser.parse_args()

    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(
            [str(args.executable.resolve())], stdout=log, stderr=subprocess.STDOUT
        )
        try:
            deadline = time.monotonic() + args.seconds
            while process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.5)
            returncode = process.poll()
            titles = windows_titles() if sys.platform == "win32" else None
            if args.screenshot:
                take_screenshot(args.screenshot)
        finally:
            stop(process)
        log.seek(0)
        output = log.read().decode("utf-8", "replace")

    if output.strip():
        print(f"--- app output ---\n{output.strip()}\n------------------")
    problem = startup_problem(returncode, output, titles)
    if problem:
        print(f"ERROR: {problem}", file=sys.stderr)
        return 1
    print(f"{args.executable.name} was still running after {args.seconds:g} seconds")
    return 0


if __name__ == "__main__":
    sys.exit(main())
