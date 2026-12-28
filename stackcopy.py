#!/usr/bin/python3
# SPDX-License-Identifier: MIT

# Stackcopy by Alan Rockefeller (see STACKCOPY_VERSION below)
# 08/24/26

# Copies / renames only the photos that have been stacked in-camera - designed for Olympus / OM System, though it might work for other cameras too.
# Works on Linux, WSL, and Windows.

from __future__ import annotations

import sys
import os
import platform
import shutil
import stat
import uuid
import time
import argparse
import re
import errno
import json
import subprocess
from urllib.parse import quote
from bisect import bisect_left
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, date, timedelta
from enum import Enum
from typing import Any

STACKCOPY_VERSION = "1.6.5"

# ---------------------------------------------------------------------------
# Platform helpers
# ---------------------------------------------------------------------------


def _is_wsl() -> bool:
    """Detect if running under Windows Subsystem for Linux."""
    try:
        with open("/proc/version", "r") as f:
            return "microsoft" in f.read().lower()
    except (OSError, IOError):
        return False


IS_WINDOWS = platform.system() == "Windows"
IS_MACOS = platform.system() == "Darwin"
IS_WSL = _is_wsl()

_wsl_warning_shown = False

# ---------------------------------------------------------------------------
# Path comparison for destructive safety checks
# ---------------------------------------------------------------------------
# Stackcopy compares paths in three different ways, and they must not be
# confused with one another:
#
#   * display_path()            - how a path is shown to a human.  Never used
#                                 to decide anything.
#   * safety_comparison_keys()  - equality and containment tests that gate
#                                 destructive work (is this the same file?  is
#                                 the source inside a destination tree?).
#                                 Conservative: it may say "same" when in
#                                 doubt, which only ever keeps a source file.
#   * reservation_key()         - same-run destination reservations.  Folds
#                                 case unconditionally; the cost of a false
#                                 match is a "__2" suffix, so it is always
#                                 taken.
#
# A Windows drive reached through WSL's /mnt/<letter>/ bridge is
# case-insensitive in practice, but Linux's os.path.normcase() is the identity
# function and leaves /mnt/c/Photos and /mnt/c/photos looking like two
# different places.  normcase() alone is therefore never enough here.
_WINDOWS_BACKED_MOUNT_REGEX = re.compile(r"^/mnt/[A-Za-z](?:/|$)")
_WSL_DRIVE_ROOT_REGEX = re.compile(r"^/[A-Za-z](?:/|$)")


def path_comparison_is_case_insensitive(path: str) -> bool:
    """True when two spellings of *path* differing only in case are one file.

    Windows and macOS default to case-insensitive volumes.  On Linux, a path
    under /mnt/<letter>/ is a mounted Windows volume by convention - that is
    exactly what WSL's automount bridge produces - so it is treated as
    case-insensitive too.  The shape test is deliberately *not* gated on
    actually running under WSL, both so the behavior can be exercised
    portably and because treating such a path as case-insensitive can only
    make a safety comparison more cautious.
    """
    if IS_WINDOWS or IS_MACOS:
        return True
    normalized = os.path.abspath(path).replace(os.sep, "/")
    if _WINDOWS_BACKED_MOUNT_REGEX.match(normalized):
        return True
    # Some WSL installs automount the Windows drives at /c, /d, ... instead of
    # under /mnt.  Only trust that shape when actually running under WSL: on a
    # real Linux box "/c" is just a directory.
    return bool(IS_WSL and _WSL_DRIVE_ROOT_REGEX.match(normalized))


def safety_comparison_keys(*paths: str) -> list[str]:
    """Normalize paths so they may be compared with each other for safety.

    Case is folded for *all* of them as soon as *any* one of them lives where
    case does not distinguish files, so a case-only difference can never hide
    a same-file or containment relationship.  Folding a path that really is on
    a case-sensitive filesystem makes Stackcopy more cautious - it can turn a
    move into a no-op, never a deletion.
    """
    normalized = [
        os.path.normcase(os.path.abspath(os.path.normpath(path))) for path in paths
    ]
    if any(path_comparison_is_case_insensitive(path) for path in paths):
        normalized = [key.casefold() for key in normalized]
    return normalized


def _is_wsl_cross_fs(path: str) -> bool:
    """Return True if *path* lives on a Windows volume accessed through WSL's
    /mnt/ bridge (e.g. /mnt/c/..., /mnt/e/...).  These paths go through the
    9P file-system driver and are dramatically slower than native ext4."""
    if not IS_WSL:
        return False
    abspath = os.path.abspath(path)
    return bool(re.match(r"^/mnt/[a-zA-Z]/", abspath))


def _warn_wsl_performance(paths: list[str], operation_desc: str) -> None:
    """Print a one-time warning when WSL cross-filesystem paths are involved."""
    global _wsl_warning_shown
    if _wsl_warning_shown:
        return
    cross = [p for p in paths if _is_wsl_cross_fs(p)]
    if not cross:
        return
    _wsl_warning_shown = True
    prefixes: set[str] = set()
    for p in cross:
        parts = os.path.abspath(p).split("/")
        prefixes.add("/".join(parts[:4]))
    print(
        f"\nPerformance warning: This {operation_desc} operation involves path(s) on a\n"
        f"  Windows filesystem accessed via WSL's /mnt/ bridge, which is significantly\n"
        f"  slower than native Linux filesystems due to 9P protocol overhead."
    )
    for pfx in sorted(prefixes):
        print(f"    {pfx}/...")
    print(
        "\n  Tips to improve speed:\n"
        "    - Copy files to a native Linux path (e.g. ~/photos/) before processing\n"
        "    - Or run stackcopy natively on Windows:  python stackcopy.py ...\n"
        "  See: https://learn.microsoft.com/en-us/windows/wsl/filesystems\n"
    )


# ---------------------------------------------------------------------------
# Optional machine-readable progress (used by the GUI; OFF by default)
# ---------------------------------------------------------------------------
# When STACKCOPY_PROGRESS=1, emit one progress event per line on stderr, which
# is otherwise unused by this program. The GUI parses these to drive a progress
# bar. With the variable unset, nothing is emitted and CLI output is unchanged.

_PROGRESS_ENABLED = os.environ.get("STACKCOPY_PROGRESS") == "1"
_PROGRESS_SENTINEL = "@@SCPROGRESS"
_LOW_SPACE_REPORTS_ENABLED = os.environ.get("STACKCOPY_LOW_SPACE_REPORT") == "1"
_LOW_SPACE_SENTINEL = "@@SCLOWSPACE"


def _emit_progress(file: str | None = None, **fields: Any) -> None:
    """Write a progress event to stderr when STACKCOPY_PROGRESS=1.

    Numeric/token fields are emitted as key=value pairs; the optional *file*
    name is emitted last (after ``file=``) so the reader can treat the rest of
    the line as the name, even though filenames may contain spaces."""
    if not _PROGRESS_ENABLED:
        return
    try:
        parts = " ".join(f"{k}={v}" for k, v in fields.items())
        line = f"{_PROGRESS_SENTINEL} {parts}"
        if file is not None:
            line += f" file={file}"
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
    except (OSError, ValueError):
        pass


# "Stop after this file" from the GUI.  The GUI names a file that does not yet
# exist and creates it when the user asks to stop; the import loop checks for
# it before starting each file, so the file in progress always finishes.  A
# file rather than a signal because it works the same on Windows (where
# terminating a process cannot be caught) and cannot interrupt a copy midway,
# which would strand a partial temp file in the destination.
STOP_FILE_ENV = "STACKCOPY_STOP_FILE"


class StopRequested(Exception):
    """The GUI asked this import to stop before its next file."""


def stop_requested() -> bool:
    path = os.environ.get(STOP_FILE_ENV)
    return bool(path) and os.path.exists(path)


def report_stop(stop: BaseException) -> None:
    """Say why the import stopped early (a stop file or Ctrl-C)."""
    reason = (
        "Import stopped as requested"
        if isinstance(stop, StopRequested)
        else "Import interrupted by user"
    )
    print(
        f"\n{reason}. No new operations will be started; "
        "the import can be safely run again."
    )


def _use_utf8_output_for_gui() -> None:
    """Write UTF-8 when the GUI is the reader (STACKCOPY_PROGRESS=1).

    The GUI decodes this process's output as UTF-8.  On Windows a piped stdout
    otherwise uses the ANSI code page with strict errors, so printing a
    destination such as ``C:\\Users\\张伟\\Pictures`` raised UnicodeEncodeError
    and killed the import before its first file, and even an encodable "é"
    reached the GUI as mojibake.  "replace" also covers undecodable POSIX
    file names, which would otherwise make print() raise.
    """
    if not _PROGRESS_ENABLED:
        return
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, LookupError, OSError, ValueError):
            pass


def _emit_low_space_report(report: dict[str, Any]) -> None:
    if not _LOW_SPACE_REPORTS_ENABLED:
        return
    try:
        payload = json.dumps(report, separators=(",", ":"))
        sys.stderr.write(f"{_LOW_SPACE_SENTINEL} {payload}\n")
        sys.stderr.flush()
    except (OSError, TypeError, ValueError):
        pass


def _default_pictures_dir() -> str:
    """Return the user's Pictures directory, respecting platform conventions."""
    if IS_WINDOWS:
        try:
            import ctypes
            import ctypes.wintypes

            CSIDL_MYPICTURES = 0x0027
            buf = ctypes.create_unicode_buffer(ctypes.wintypes.MAX_PATH)
            # Fetch the path and check HRESULT (0 == S_OK)
            hresult = ctypes.windll.shell32.SHGetFolderPathW(
                None, CSIDL_MYPICTURES, None, 0, buf
            )
            if hresult == 0:
                if buf.value:
                    return buf.value
        except (ImportError, AttributeError):
            pass
    # On Linux/WSL, prefer ~/pictures if it exists (common convention),
    # otherwise fall back to ~/Pictures.
    home = os.path.expanduser("~")
    lowercase = os.path.join(home, "pictures")
    if os.path.exists(lowercase):
        return lowercase
    return os.path.join(home, "Pictures")


def _lightroom_import_base_dir() -> str:
    """Resolve the --lightroomimport destination (env override or default)."""
    env_base = os.environ.get("STACKCOPY_LIGHTROOM_IMPORT_DIR")
    if env_base:
        return os.path.abspath(os.path.expanduser(env_base))
    return os.path.join(_default_pictures_dir(), "Lightroom")


# ---------------------------------------------------------------------------
# Default paths - override with environment variables if needed:
#   STACKCOPY_STACK_INPUT_DIR       - where stack input photos go
#   STACKCOPY_LIGHTROOM_IMPORT_DIR  - where stacked outputs and remaining files go
# ---------------------------------------------------------------------------

_env_stack_input = os.environ.get("STACKCOPY_STACK_INPUT_DIR")
if _env_stack_input:
    STACK_INPUT_DIR = os.path.abspath(os.path.expanduser(_env_stack_input))
else:
    STACK_INPUT_DIR = os.path.join(
        _default_pictures_dir(), "olympus.stack.input.photos"
    )

# Regex to identify numeric stems for sequence grouping.
# It assumes numeric parts are 6 or more digits, common for Olympus/OM System in-camera stacking.
# Stems with fewer digits (e.g., 4-digit counters) will not be treated as numeric sequences.

NUMERIC_STEM_REGEX = re.compile(r"^([A-Za-z0-9_-]*?)(\d{6,})$")
CAMERA_ROLL_DIR_REGEX = re.compile(r"^(\d{3})([A-Za-z0-9_]{5})$")

# Stack-detection timing/burst thresholds (shared by the --lightroomimport and
# --lightroom backward-scan passes).
MAX_OUTPUT_LAG_SECONDS = 120
MAX_INPUT_GAP_SECONDS = 6
MAX_BURST_GAP_SECONDS = 2.0
MIN_STACK_INPUT_FRAMES = 3
MAX_STACK_INPUT_FRAMES = 15
BURST_EXTRA_FRAMES_REQUIRED = 3
# Secondary sanity boundary for frames borrowed from the *previous* camera
# folder.  Folder provenance is the principal protection (see
# get_stack_sequence); this only rejects candidates whose timestamps make a
# shared capture implausible.  Deliberately generous: a real in-camera stack
# captures every frame within seconds, while an unrelated older photo that
# happens to sit at the missing number is typically hours or days away.
MAX_CROSS_FOLDER_INPUT_GAP_SECONDS = 300

# How many "__N" collision suffixes to try before giving up on a stem.  Kept as
# a module-level constant so the exhaustion path can be exercised cheaply.
MAX_DESTINATION_NAME_ATTEMPTS = 999


def collect_consecutive_probe_stems(
    sequence,
    *,
    start_index,
    expected_num,
    direction,
    required_count,
) -> tuple[str, ...]:
    """Collect up to ``required_count`` numerically consecutive probe stems.

    ``direction`` is ``-1`` for a backward probe and ``+1`` for a forward
    probe. Collection stops at sequence bounds or the first numeric gap.
    """
    if direction not in (-1, 1):
        raise ValueError("direction must be -1 or +1")
    if required_count < 0:
        raise ValueError("required_count must be non-negative")

    stems = []
    probe_index = start_index
    probe_expected_num = expected_num
    while 0 <= probe_index < len(sequence) and len(stems) < required_count:
        probe_num, probe_stem = sequence[probe_index]
        if probe_num != probe_expected_num:
            break
        stems.append(probe_stem)
        probe_expected_num += direction
        probe_index += direction

    return tuple(stems)


@dataclass
class PlannedMove:
    """A single file move operation planned during --lightroomimport."""

    src_path: str
    dest_path: str  # final destination (single move, no intermediate steps)
    category: str  # "stack_output", "stack_input", "remaining"
    stem: str
    file_type: str  # "jpg", "raw", "ori", or "video"
    mtime: datetime | None
    basename_orig: str  # original filename
    basename_dest: (
        str  # destination filename (may include "stacked" rename + collision suffix)
    )
    dest_dir: str
    # The date the planner assigned this file, i.e. the date folder inside
    # dest_dir.  It is not always the file's own mtime date: companion files of
    # one frame all follow the RAW/ORI date so a stem that straddles midnight
    # stays together.  Report dated folders from this, never from mtime.
    dest_date: date
    stack_output_name: str | None = None
    destination_check: DestinationCheck | None = None


class DestinationState(Enum):
    """Relevant state of a destination at planning/execution time."""

    ABSENT = "absent"
    IDENTICAL = "identical"
    ZERO_BYTE_RECOVERABLE = "zero_byte_recoverable"
    CONFLICT = "conflict"


@dataclass(frozen=True)
class FileFingerprint:
    device: int
    inode: int
    size: int
    mtime_ns: int


@dataclass(frozen=True)
class DestinationCheck:
    state: DestinationState
    source_fingerprint: FileFingerprint | None
    destination_fingerprint: FileFingerprint | None


class OperationOutcome(Enum):
    """How a single copy/move actually ended.

    ``COPIED_SOURCE_REMAINS`` exists because a cross-device move is two steps:
    the destination can be written durably and the source deletion can still
    fail.  That is neither a normal move nor a failure, and conflating it with
    either misreports what is on the card.
    """

    SUCCESS = "success"
    COPIED_SOURCE_REMAINS = "copied_source_remains"
    FAILED = "failed"


@dataclass(frozen=True)
class OperationResult:
    """Result of one file operation.

    Truthy whenever the destination was placed, so the many existing
    ``success, _ = safe_file_operation(...)`` call sites keep their meaning
    ("the destination is there, do not retry or recover it").
    """

    outcome: OperationOutcome
    forced_overwrite: bool = False

    def __bool__(self) -> bool:
        return self.outcome is not OperationOutcome.FAILED


def operation_outcome_of(result) -> OperationOutcome:
    """Read the outcome from a result, tolerating a plain boolean.

    Tests (and any future caller) may substitute a bare ``(bool, int)`` tuple
    for ``safe_file_operation``; those degrade to SUCCESS/FAILED.
    """
    if isinstance(result, OperationResult):
        return result.outcome
    return OperationOutcome.SUCCESS if result else OperationOutcome.FAILED


def forced_overwrite_of(result) -> bool:
    """True when this result overwrote a differing pre-existing destination."""
    return isinstance(result, OperationResult) and result.forced_overwrite


class StackMetadataState(Enum):
    UNKNOWN = "unknown"
    FOCUS_STACK = "focus_stack"
    NOT_FOCUS_STACK = "not_focus_stack"


@dataclass(frozen=True)
class StackMetadata:
    state: StackMetadataState
    frame_count: int | None = None
    raw_value: str | None = None


def has_standard_raw(record) -> bool:
    """True when a stem has ordinary RAW backing (ORF/CR2/NEF/ARW/...).

    ``.ORI`` deliberately does not count here.  It is an Olympus/OM companion
    to a High Res Shot or in-camera-processed JPG, not evidence that the frame
    was captured as a normal RAW-backed exposure, so the focus-stack input
    heuristic must not treat it as ordinary RAW backing.
    """
    return bool(record.get("has_raw"))


def has_raw_like_companion(record) -> bool:
    """True when a stem has ordinary RAW backing *or* an ``.ORI`` companion.

    Used where the question is "does this JPG have a sibling original file?"
    (for example, deciding whether a JPG is an unpaired in-camera output)
    rather than "was this frame a normal RAW capture?".
    """
    return bool(record.get("has_raw") or record.get("has_ori"))


def get_file_mtime(file_record, verbose=False):
    """Lazily fetch mtime, caching the result."""
    if file_record.get("mtime") is not None:
        return file_record["mtime"]
    if "entry" in file_record:
        try:
            stat_info = file_record["entry"].stat(follow_symlinks=False)
            mtime_dt = datetime.fromtimestamp(stat_info.st_mtime)
            file_record["mtime"] = mtime_dt
            file_record["date"] = mtime_dt.date()
            return mtime_dt
        except (OSError, ValueError, OverflowError) as e:
            if verbose:
                print(
                    f"Warning: Could not determine timestamp for "
                    f"'{file_record['path']}': {e}"
                )
            pass
    return None


def get_file_date(file_record, verbose=False):
    """Lazily fetch date, caching the result."""
    if file_record.get("date") is not None:
        return file_record["date"]
    # Calling get_file_mtime will populate both mtime and date
    if get_file_mtime(file_record, verbose):
        return file_record.get("date")
    return None


def path_is_within(path: str, root: str) -> bool:
    """True if `path` equals `root` or is nested within it (both absolute).

    Both sides go through safety_comparison_keys(), so a case-only difference
    cannot hide a containment relationship on Windows, on macOS, or on a
    Windows volume seen through WSL's /mnt/ bridge.
    """
    normalized_path, normalized_root = safety_comparison_keys(path, root)
    try:
        return os.path.commonpath([normalized_path, normalized_root]) == normalized_root
    except ValueError:
        # Different drives (Windows) or an abs/relative mismatch -> not within.
        return False


_CARD_HOUSEKEEPING_FILES = {
    ".ds_store",
    "desktop.ini",
    "thumbs.db",
}
_CARD_HOUSEKEEPING_PATHS = {
    ("misc", "autprint.mrk"),
}

# Small files a camera or card reader drops on its own: folder catalogs, print
# marks, clip-info sidecars, thumbnails, index and log files, OS metadata.  When
# one of these is tiny it is treated as disposable and never counted as "real
# data" the photographer might want to keep before formatting the card.
_CAMERA_JUNK_EXTENSIONS = {
    ".ctg",  # Canon folder catalog
    ".mrk",  # Olympus/OM print-order mark
    ".mrf",
    ".dat",
    ".idx",
    ".ind",  # Sony index
    ".bin",
    ".log",
    ".tmp",
    ".sdd",
    ".acdb",
    ".modd",  # Sony clip metadata
    ".moff",
    ".thm",  # video thumbnail
    ".xml",  # camera clip-info sidecars (small)
}
_CAMERA_JUNK_NAMES = {
    ".ds_store",
    "desktop.ini",
    "thumbs.db",
}
# Documents, archives and sidecars a photographer might deliberately keep on a
# card.  These count as real data no matter how small they are.
_OTHER_DATA_EXTENSIONS = {
    ".txt", ".rtf", ".doc", ".docx", ".pdf", ".odt", ".pages",
    ".csv", ".xlsx", ".numbers", ".key", ".ppt", ".pptx",
    ".zip", ".rar", ".7z", ".tar", ".gz",
    ".gpx", ".kml", ".fit", ".tcx",
    ".wav", ".mp3", ".m4a", ".aac", ".flac", ".aif", ".aiff",
    ".psd", ".tif", ".tiff", ".png", ".gif", ".bmp", ".heic", ".heif", ".webp",
    ".xmp", ".lrcat", ".dop", ".cos", ".pp3",
}

# A genuine photo or video is far larger than this; anything smaller with an
# unrecognized extension is assumed to be camera/card housekeeping.
TRIVIAL_OTHER_FILE_BYTES = 1024 * 1024

# macOS writes an AppleDouble companion ("._P8080001.JPG") beside a file on a
# FAT/exFAT card whenever it stores extended attributes for it - just from a
# Finder visit.  It holds metadata only, never image data, so despite its
# extension it is not a photo and must not be imported or paired as one.
APPLEDOUBLE_LABEL = "._* (macOS metadata)"


def is_appledouble_file(name: str) -> bool:
    """True for a macOS AppleDouble metadata file such as ``._P8080001.JPG``."""
    return name.startswith("._")


# Folders an operating system keeps on a removable volume.  The trash folders
# hold photos the user deleted on purpose (in Finder, or a Linux file manager's
# .Trash-<uid>); the rest are indexes and journals.  A recursive import never
# descends into them, and they do not stop a card from counting as empty.
_SYSTEM_DIR_NAMES = {
    ".trashes",  # macOS trash on removable volumes
    ".trash",
    "$recycle.bin",  # Windows
    "recycler",
    ".spotlight-v100",  # macOS Spotlight index
    ".fseventsd",  # macOS file-system event journal
    ".temporaryitems",
    ".documentrevisions-v100",
    "system volume information",  # Windows
}


def is_system_dir(name: str) -> bool:
    """True for an OS trash or metadata folder (see _SYSTEM_DIR_NAMES)."""
    folded = name.casefold()
    # .Trash-1000 and friends: the freedesktop.org trash for one user.
    return folded in _SYSTEM_DIR_NAMES or folded.startswith(".trash-")


def classify_other_source_file(name: str, ext_lower: str, size: int) -> str:
    """Bucket a non-media source file as ``"data"`` or ``"trivial"``.

    ``"trivial"`` means known camera/OS housekeeping or something too small to
    be real photo/video data.  ``"data"`` means a file the photographer might
    not want to lose when they format the card.
    """
    lowered = name.casefold()
    # Known housekeeping filenames are trivial no matter their size.
    if lowered in _CAMERA_JUNK_NAMES or lowered in _CARD_HOUSEKEEPING_FILES:
        return "trivial"
    # A recognized data extension is always worth preserving, even when the
    # name starts with a dot (e.g. ``.shotlist.txt``, ``.settings.xmp``).
    if ext_lower in _OTHER_DATA_EXTENSIONS:
        return "data"
    # Camera-junk extensions are only disposable while the file stays small;
    # a large ``.bin``/``.xml``/``.log`` is treated as data the user may keep.
    if ext_lower in _CAMERA_JUNK_EXTENSIONS:
        return "trivial" if size <= TRIVIAL_OTHER_FILE_BYTES else "data"
    # Any other small file, including a generic hidden dotfile, is housekeeping.
    if size <= TRIVIAL_OTHER_FILE_BYTES:
        return "trivial"
    return "data"


def card_would_be_empty_after(source_dir: str, removed_paths=()) -> bool:
    """Return whether only ignorable camera/card housekeeping would remain.

    Directory shells such as ``DCIM`` do not make a card non-empty. A small
    allowlist of known metadata files is ignored, but every directory is
    inspected because names such as ``PRIVATE`` and ``MISC`` can also contain
    media or user files. Every other file must be in ``removed_paths`` for this
    to return true. Unreadable trees and directory symlinks fail closed.
    """
    removed = {
        os.path.normcase(os.path.realpath(os.fspath(path))).casefold()
        for path in removed_paths
    }

    def raise_walk_error(error):
        raise error

    try:
        if not os.path.isdir(source_dir) or os.path.islink(source_dir):
            return False
        for root, dirs, files in os.walk(source_dir, onerror=raise_walk_error):
            # Trash and OS index folders are not the photographer's data, and
            # formatting the card in the camera is exactly what clears them.
            dirs[:] = [name for name in dirs if not is_system_dir(name)]
            relative_root = os.path.relpath(root, source_dir)
            parts = () if relative_root == "." else _path_parts(relative_root)
            relative_parts = tuple(part.casefold() for part in parts)
            if any(os.path.islink(os.path.join(root, name)) for name in dirs):
                return False
            for filename in files:
                file_path = os.path.join(root, filename)
                if os.path.islink(file_path):
                    return False
                if filename.casefold() in _CARD_HOUSEKEEPING_FILES:
                    continue
                if is_appledouble_file(filename):
                    continue
                if (*relative_parts, filename.casefold()) in _CARD_HOUSEKEEPING_PATHS:
                    continue
                path_key = os.path.normcase(os.path.realpath(file_path)).casefold()
                if path_key not in removed:
                    return False
    except OSError:
        return False
    return True


def _path_parts(path: str) -> tuple[str, ...]:
    """Split a relative path using the current platform's path rules."""
    normalized = os.path.normpath(path)
    parts: list[str] = []
    while normalized not in ("", "."):
        normalized, tail = os.path.split(normalized)
        if not tail:
            break
        parts.append(tail)
    return tuple(reversed(parts))


def source_is_removable(source_dir: str) -> bool:
    """Best-effort removable-media detection for the plan payload."""
    absolute = os.path.abspath(source_dir)
    if IS_WINDOWS:
        try:
            import ctypes

            drive, _ = os.path.splitdrive(absolute)
            root = drive + "\\" if drive else absolute
            return ctypes.windll.kernel32.GetDriveTypeW(root) == 2
        except (AttributeError, OSError):
            return False
    if IS_MACOS:
        return path_is_within(absolute, "/Volumes")
    normalized = absolute.replace(os.sep, "/")
    if _WINDOWS_BACKED_MOUNT_REGEX.match(normalized) or (
        IS_WSL and _WSL_DRIVE_ROOT_REGEX.match(normalized)
    ):
        # A Windows volume reached through WSL's drive bridge.  /mnt/e may be
        # a card reader but /mnt/c and /mnt/d are the machine's fixed disks,
        # and nothing on this side of the bridge can tell them apart.  Say no:
        # a missed "your card is empty" hint costs nothing, while a wrong one
        # tells somebody to format their internal drive in the camera.
        return False
    return normalized.startswith(("/media/", "/run/media/", "/mnt/"))


def lightroom_import_source_conflict(
    src_dir: str, lightroom_base_dir: str, stack_input_dir: str
) -> str | None:
    """Return an error message if a --lightroomimport source sits in a destination.

    Returns None when the layout is fine.
    """
    real_source = os.path.realpath(src_dir)
    for label, destination_root in (
        ("Lightroom import destination", lightroom_base_dir),
        ("stack input destination", stack_input_dir),
    ):
        real_root = os.path.realpath(destination_root)
        if not path_is_within(real_source, real_root):
            continue
        # Folded equality, so a case-only difference on a Windows/WSL volume
        # reads as "is" rather than the nonsensical "is inside".
        source_key, root_key = safety_comparison_keys(real_source, real_root)
        relation = "is" if source_key == root_key else "is inside"
        return (
            f"Error: the source folder {relation} the {label}.\n"
            f"  Source:      {display_path(real_source)}\n"
            f"  Destination: {display_path(real_root)}\n"
            "  Importing a destination back into itself would re-sort and rename "
            "files\n  Stackcopy has already filed. Point --lightroomimport at the "
            "camera card\n  or another folder outside the destination trees."
        )
    return None


def _relative_dir_lookup_key(relative_dir: str) -> tuple[str, str]:
    """Key a scanned relative directory for the previous-roll lookup.

    Only the folder's own name ignores case (101OLYMP's predecessor may be
    spelled 100olymp).  The parent is kept exactly as scanned: both paths come
    from one scan, so a shared parent is spelled the same, while dcim/100OLYMP
    beside DCIM/101OLYMP on a case-sensitive disk is an unrelated folder.
    """
    parent, name = os.path.split(os.path.normpath(relative_dir or "."))
    return parent, os.path.normcase(name).casefold()


def previous_adjacent_camera_dir(
    relative_dir: str, known_relative_dirs_by_key: dict[tuple[str, str], str]
) -> str | None:
    """Return the previous sibling camera roll dir, if `relative_dir` has one."""
    normalized = os.path.normpath(relative_dir or ".")
    if normalized == ".":
        return None

    parent, folder = os.path.split(normalized)
    match = CAMERA_ROLL_DIR_REGEX.fullmatch(folder)
    if not match:
        return None

    folder_number = int(match.group(1))
    if folder_number <= 0:
        return None

    suffix = match.group(2)
    previous_folder = f"{folder_number - 1:03d}{suffix}"
    previous_dir = os.path.normpath(os.path.join(parent, previous_folder))
    return known_relative_dirs_by_key.get(_relative_dir_lookup_key(previous_dir))


def iter_source_file_entries(src_dir: str, recursive: bool = False, exclude_dirs=()):
    """Yield files from src_dir, optionally descending into subdirectories.

    Subdirectories whose real path is at or under any path in `exclude_dirs`
    are skipped, so a recursive scan never descends into its own destination
    dirs. Unreadable subdirectories are reported and skipped rather than
    aborting the whole scan (a failure on the top-level src_dir still
    propagates to the caller).
    """
    with os.scandir(src_dir) as entries:
        sorted_entries = sorted(entries, key=lambda e: e.name.lower())

    for entry in sorted_entries:
        if entry.is_file():
            yield entry
        elif recursive and entry.is_dir(follow_symlinks=False):
            if is_system_dir(entry.name):
                # Trashed photos were deleted on purpose; indexes are not photos.
                continue
            if any(
                path_is_within(os.path.realpath(entry.path), excl)
                for excl in exclude_dirs
            ):
                continue
            try:
                yield from iter_source_file_entries(
                    entry.path, recursive=True, exclude_dirs=exclude_dirs
                )
            except OSError as scan_error:
                print(
                    f"Warning: skipping unreadable directory '{entry.path}': {scan_error}"
                )


def get_stem_mtime(record, verbose=False):
    """
    Get the mtime for a stem record, preferring RAW over JPG.
    Uses get_file_mtime, which caches the value and handles logging.
    """
    raw_files = record["files"].get("raw")
    if raw_files:
        mtime = get_file_mtime(raw_files, verbose)
        if mtime:
            return mtime

    ori_file = record["files"].get("ori")
    if ori_file:
        mtime = get_file_mtime(ori_file, verbose)
        if mtime:
            return mtime

    jpg_files = record["files"].get("jpg")
    if jpg_files:
        mtime = get_file_mtime(jpg_files, verbose)
        if mtime:
            return mtime

    return None


def prefix_validation_error(prefix: str | None) -> str | None:
    """Return an error message for an unusable ``--prefix``, or None.

    ``--prefix`` becomes part of a destination filename, so it must not be
    able to redirect that filename into another directory or make it
    impossible to create.  Deliberately conservative: anything questionable is
    rejected with an explanation instead of being silently rewritten, and
    ordinary human-readable prefixes (spaces, punctuation, accents) still pass.
    """
    if prefix is None:
        return None
    separators = {"/", "\\", os.sep}
    if os.altsep:
        separators.add(os.altsep)
    if any(separator in prefix for separator in separators):
        return "--prefix may not contain path separators."
    if "\0" in prefix:
        return "--prefix may not contain NUL characters."
    if any(ord(character) < 32 or ord(character) == 127 for character in prefix):
        return "--prefix may not contain control characters."
    if prefix.strip() in {".", ".."}:
        return "--prefix may not be '.' or '..'."
    if IS_WINDOWS:
        reserved = ':*?"<>|'
        if any(character in prefix for character in reserved):
            return (
                "--prefix may not contain any of " + " ".join(reserved) + " on Windows."
            )
    return None


def create_new_filename(stem, ext, prefix=None):
    """Create a new filename with optional prefix and 'stacked' suffix."""
    parts = [stem]
    if prefix:
        # Trim whitespace from prefix to avoid double spaces
        prefix = prefix.strip()
        if prefix:  # Only add if not empty after stripping
            parts.append(prefix)
    parts.append("stacked")
    # Join with single space and collapse any multiple spaces
    new_stem = " ".join(parts)
    # Collapse multiple spaces into single spaces
    new_stem = re.sub(r"\s+", " ", new_stem)
    return f"{new_stem}{ext}"


def ensure_directory_once(path, created_cache, dry_run=False):
    """Create a directory only once per execution (no-op during dry runs)."""
    if dry_run:
        return

    norm_path = os.path.abspath(os.path.normpath(path))
    if norm_path in created_cache:
        return
    os.makedirs(norm_path, exist_ok=True)
    created_cache.add(norm_path)


def is_already_processed(filename):
    """Check if a file has already been processed (contains 'stacked' as a word)."""
    stem, _ext = os.path.splitext(filename)
    # Match 'stacked' as a complete word, where an underscore also separates
    # words.  A plain \b would not: '_' is a regex word character, so
    # Stackcopy's own collision-suffixed output "P8081888 stacked__2.JPG"
    # would look unprocessed and be renamed a second time.
    # This matches: "image stacked.jpg", "image stacked__2.jpg",
    # "stacked_image.jpg", "stacked-photo.jpg"; not "unstacked.jpg".
    return bool(re.search(r"(?<![^\W_])stacked(?![^\W_])", stem.lower()))


def normalize_path(path):
    """Normalize and resolve a path to its absolute form."""
    return os.path.abspath(os.path.expanduser(path))


def display_path(path):
    """Format a path for user display, shortening to ~ on non-Windows platforms."""
    if os.name == "nt":
        return os.path.abspath(path)
    home = os.path.expanduser("~")
    abspath = os.path.abspath(path)
    if abspath == home:
        return "~"
    prefix = home + os.sep
    if abspath.startswith(prefix):
        return "~" + os.sep + abspath[len(prefix) :]
    return abspath


def paths_are_same(path1, path2):
    """Check if two paths refer to the same location, handling non-existent paths."""
    norm_path1 = normalize_path(path1)
    norm_path2 = normalize_path(path2)

    # If both paths exist, use samefile
    if os.path.exists(norm_path1) and os.path.exists(norm_path2):
        try:
            return os.path.samefile(norm_path1, norm_path2)
        except OSError:
            return False

    # Otherwise, compare normalized paths
    return norm_path1 == norm_path2


def files_identical(src_path, dest_path, chunk_size=1024 * 1024):
    """Return True if src and dest have identical content, False otherwise."""
    try:
        if os.path.getsize(src_path) != os.path.getsize(dest_path):
            return False
        with open(src_path, "rb") as fsrc, open(dest_path, "rb") as fdst:
            while True:
                b1 = fsrc.read(chunk_size)
                b2 = fdst.read(chunk_size)
                if not b1 and not b2:
                    return True
                if b1 != b2:
                    return False
    except OSError:
        # If we can't read either file, treat them as non-identical and let the caller decide.
        return False


def inode_identity_is_meaningful(
    first: FileFingerprint | None, second: FileFingerprint | None
) -> bool:
    """True when ``(device, inode)`` may be trusted to prove file identity.

    Some filesystems (notably several FUSE and network mounts, and some
    Windows shares seen through WSL) report ``st_ino == 0`` for every file.
    Two unrelated files would then look like the same inode on the same
    device, so the shortcut must not be taken; callers fall back to ordinary
    size/content comparison instead.
    """
    if first is None or second is None:
        return False
    return first.inode != 0 and second.inode != 0


def paths_resolve_to_same_file(first: str, second: str) -> bool:
    """Path-based same-file test, used where inode identity is untrustworthy.

    ``os.path.samefile`` is itself ``(st_dev, st_ino)`` based, so it cannot
    answer this on a filesystem that reports inode zero.  The comparison is
    deliberately case-folding where case cannot distinguish files (see
    safety_comparison_keys): under WSL, ``/mnt/c/Photos/P8081234.JPG`` and
    ``/mnt/c/photos/p8081234.jpg`` are one file, and concluding otherwise
    would let a "move" delete the only copy of a photo.
    """
    try:
        first_key, second_key = safety_comparison_keys(
            os.path.realpath(first), os.path.realpath(second)
        )
    except OSError:
        return False
    return first_key == second_key


def is_same_physical_file(
    src_path: str, dest_path: str, check: DestinationCheck | None = None
) -> bool:
    """True when src and dest are the very same file on disk.

    A move must never delete the source in that case: it would delete the
    destination as well.
    """
    if check is not None and inode_identity_is_meaningful(
        check.source_fingerprint, check.destination_fingerprint
    ):
        assert check.source_fingerprint is not None
        assert check.destination_fingerprint is not None
        if (
            check.source_fingerprint.device == check.destination_fingerprint.device
            and check.source_fingerprint.inode == check.destination_fingerprint.inode
        ):
            return True
    return paths_resolve_to_same_file(src_path, dest_path)


def _file_fingerprint(path: str) -> FileFingerprint | None:
    """Return a cheap identity/change fingerprint, or None when unavailable."""
    try:
        stat_result = os.stat(path, follow_symlinks=False)
    except OSError:
        return None
    return FileFingerprint(
        device=stat_result.st_dev,
        inode=stat_result.st_ino,
        size=stat_result.st_size,
        mtime_ns=stat_result.st_mtime_ns,
    )


def classify_destination(src_path: str, dest_path: str) -> DestinationCheck:
    """Classify a destination without applying overwrite policy.

    This is shared by planning and execution.  A planning result may safely be
    reused only while both cheap stat fingerprints remain unchanged.
    """
    source_fingerprint = _file_fingerprint(src_path)
    destination_fingerprint = _file_fingerprint(dest_path)
    if destination_fingerprint is None:
        return DestinationCheck(
            DestinationState.ABSENT, source_fingerprint, destination_fingerprint
        )

    if source_fingerprint is not None:
        if inode_identity_is_meaningful(
            source_fingerprint, destination_fingerprint
        ) and (
            source_fingerprint.device == destination_fingerprint.device
            and source_fingerprint.inode == destination_fingerprint.inode
        ):
            return DestinationCheck(
                DestinationState.IDENTICAL,
                source_fingerprint,
                destination_fingerprint,
            )
        if source_fingerprint.size > 0 and destination_fingerprint.size == 0:
            return DestinationCheck(
                DestinationState.ZERO_BYTE_RECOVERABLE,
                source_fingerprint,
                destination_fingerprint,
            )
        if source_fingerprint.size == destination_fingerprint.size and files_identical(
            src_path, dest_path
        ):
            return DestinationCheck(
                DestinationState.IDENTICAL,
                source_fingerprint,
                destination_fingerprint,
            )

    return DestinationCheck(
        DestinationState.CONFLICT, source_fingerprint, destination_fingerprint
    )


def refresh_destination_check(
    src_path: str,
    dest_path: str,
    planned_check: DestinationCheck | None,
) -> DestinationCheck:
    """Reuse a planned classification only if neither path has changed."""
    if planned_check is not None:
        source_now = _file_fingerprint(src_path)
        destination_now = _file_fingerprint(dest_path)
        if (
            source_now == planned_check.source_fingerprint
            and destination_now == planned_check.destination_fingerprint
        ):
            return planned_check
    return classify_destination(src_path, dest_path)


class DestinationNameExhausted(Exception):
    """No collision-free destination basename could be found for a stem.

    Raised instead of returning a name that already failed the collision or
    same-run reservation checks: Stackcopy must never knowingly plan a move
    onto a destination it just rejected.
    """

    def __init__(self, dest_dir: str, basenames):
        self.dest_dir = dest_dir
        self.basenames = sorted(basenames)
        super().__init__(
            f"no collision-free destination name in '{dest_dir}' after "
            f"{MAX_DESTINATION_NAME_ATTEMPTS} attempts for: "
            + ", ".join(self.basenames)
        )


def add_counter_suffix(basename: str, counter: int) -> str:
    """
    Insert a counter suffix before the extension: IMG.JPG -> IMG__2.JPG
    Counter=1 returns the original basename.
    """
    if counter <= 1:
        return basename
    stem, ext = os.path.splitext(basename)
    return f"{stem}__{counter}{ext}"


def reservation_key(path: str) -> str:
    """Return a conservative key for same-run destination reservations.

    Unlike safety_comparison_keys(), this folds case unconditionally rather
    than only where case cannot distinguish files: the worst a false match can
    do here is add an unnecessary ``__2`` suffix, which is far preferable to
    letting two files from one run target the same effective destination.
    """
    normalized = os.path.normcase(os.path.abspath(os.path.normpath(path)))
    return normalized.casefold()


def dest_conflicts(
    src_path: str,
    dest_path: str,
    force: bool,
    destination_checks: dict[tuple[str, str], DestinationCheck] | None = None,
) -> bool:
    """
    Return True if dest_path exists and we should NOT overwrite it.
    If contents are identical, it's not a conflict (we treat it as safe).
    If --force is set, we consider it not a conflict (user explicitly wants overwrite).

    A matching camera basename does not prove that two files are the same photo.
    For example, an OM-1 using File Name = Reset can reuse a sequence number after
    cards are swapped or removed, producing two different P8081868.ORF files.
    """
    check = classify_destination(src_path, dest_path)
    if destination_checks is not None:
        destination_checks[(src_path, dest_path)] = check
    if check.state in {
        DestinationState.ABSENT,
        DestinationState.IDENTICAL,
        DestinationState.ZERO_BYTE_RECOVERABLE,
    }:
        return False
    return not force


def pick_unique_basenames_for_stem(
    dest_dir: str,
    files_by_type: dict[str, Any],
    force: bool,
    _dry_run: bool,
    reserved_paths: set[str] | None = None,
    destination_checks: dict[tuple[str, str], DestinationCheck] | None = None,
) -> tuple[int, dict[str, str]]:
    """
    Choose a single counter for *all* files in this stem (e.g., JPG+ORF) so they stay paired.
    Returns (counter, {file_type: chosen_basename}).
    Raises DestinationNameExhausted if no collision-free set of names exists.
    Existing files may be overwritten with --force, but destinations reserved by
    this invocation always receive a counter suffix.

    reserved_paths: optional set of destination paths already claimed by earlier planned
    moves (used by --lightroomimport plan-then-execute to avoid two planned moves
    targeting the same path).
    """
    orig = {ft: fi["basename"] for ft, fi in files_by_type.items() if fi}
    srcs = {ft: fi["path"] for ft, fi in files_by_type.items() if fi}

    # Suffixes protect against genuine camera filename reuse, not just importing an
    # unrelated directory twice. In particular, OM-1 File Name = Reset can reuse
    # sequence numbers after card swaps/removals. Keep one suffix for all companions.
    # Try counters starting at 1 until all destinations are non-conflicting.
    # (Hard cap avoids infinite loops in weird cases.)
    for counter in range(1, MAX_DESTINATION_NAME_ATTEMPTS + 1):
        chosen = {}
        ok = True
        for ft, basename in orig.items():
            candidate_basename = add_counter_suffix(basename, counter)
            candidate_path = os.path.join(dest_dir, candidate_basename)
            # Paths claimed by this invocation are never overwriteable, even
            # with --force.  --force only applies to pre-existing files.
            if reserved_paths and reservation_key(candidate_path) in reserved_paths:
                ok = False
                break
            if dest_conflicts(
                srcs[ft],
                candidate_path,
                force=force,
                destination_checks=destination_checks,
            ):
                ok = False
                break
            chosen[ft] = candidate_basename
        if ok:
            return counter, chosen

    # Every candidate conflicted.  Fail loudly rather than returning a name
    # that was just rejected: callers must skip the stem instead of risking an
    # overwrite.  (Extremely unlikely in practice.)
    raise DestinationNameExhausted(dest_dir, orig.values())


def print_collision_rename_notice(
    dest_dir: str, stem_label: str, changes: list[tuple[str, str]], dry_run: bool
) -> None:
    """
    Always prints (even without --verbose) when we rename due to destination collisions.
    """
    if not changes:
        return
    verb = "Would rename" if dry_run else "Renaming"
    print(
        f"Note: {verb} files for '{stem_label}' in '{dest_dir}' due to a filename "
        "collision. Cameras can reuse numbers after card swaps or numbering resets; "
        "Stackcopy preserves the existing photo."
    )
    for old, new in changes:
        print(f"  - {old} -> {new}")


class DurabilityError(OSError):
    """A required durability operation failed.

    Raised instead of silently continuing, so a cross-device move can leave the
    source untouched rather than deleting irreplaceable camera files whose copy
    is not known to have reached stable storage.
    """


# Errnos meaning "this filesystem does not implement fsync on directories"
# rather than "the data is at risk".  exFAT/FAT card mounts, CIFS shares and
# WSL's 9P bridge routinely land here; the file contents are already durable,
# only the directory entry could not be confirmed.
#
# Every entry is a documented "this object cannot be fsynced" signal - EINVAL
# is the POSIX one.  Permission errors are deliberately absent: EPERM and
# EACCES say we were denied, which is not proof that the operation is
# unimplemented, and an unexplained denial is exactly the ambiguous case where
# an irreplaceable camera original must be kept rather than deleted.  A
# conservative false alarm on an odd filesystem is the cheaper mistake.
_DIRECTORY_FSYNC_UNSUPPORTED_ERRNOS = frozenset(
    getattr(errno, name)
    for name in ("EINVAL", "ENOTSUP", "EOPNOTSUPP", "ENOSYS")
    if hasattr(errno, name)
)

_directory_fsync_warning_shown = False


def directory_fsync_supported() -> bool:
    """True when this platform can fsync a directory at all.

    Windows has no way to open a directory as a file descriptor, and NTFS
    journals its own metadata, so the rename is not made durable by hand
    there.  This must not turn into an import failure on Windows.
    """
    return not IS_WINDOWS and hasattr(os, "O_DIRECTORY")


def fsync_file(fd: int) -> None:
    """Flush an already-open file's contents to stable storage.

    Takes a descriptor rather than a path on purpose.  The caller opens the
    temp file for writing *before* stamping the source's metadata onto it, so
    a read-only camera original can never leave Stackcopy unable to reopen its
    own copy for the flush.  A writable descriptor is also what Windows needs,
    where ``os.fsync`` is implemented via ``_commit()``.
    """
    os.fsync(fd)


class DirectorySync(Enum):
    """Outcome of trying to make a renamed directory entry durable."""

    SYNCED = "synced"
    # The platform or filesystem has no way to do this (Windows, exFAT card
    # mounts, CIFS, WSL's 9P bridge).  The file contents are already flushed,
    # which is as durable as this platform gets, so a move may still complete.
    UNSUPPORTED = "unsupported"
    # A real I/O error on a filesystem that does support it - the destination
    # filesystem is in trouble, so the source must be kept.
    FAILED = "failed"


def fsync_directory(path: str) -> DirectorySync:
    """Make a directory entry durable, reporting what the platform managed."""
    global _directory_fsync_warning_shown
    if not directory_fsync_supported():
        return DirectorySync.UNSUPPORTED
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError as open_error:
        if open_error.errno in _DIRECTORY_FSYNC_UNSUPPORTED_ERRNOS:
            return _note_directory_fsync_unsupported(path, open_error)
        print(
            f"Error: could not open directory '{display_path(path)}' to flush "
            f"it: {open_error}"
        )
        return DirectorySync.FAILED
    try:
        os.fsync(fd)
    except OSError as sync_error:
        if sync_error.errno in _DIRECTORY_FSYNC_UNSUPPORTED_ERRNOS:
            return _note_directory_fsync_unsupported(path, sync_error)
        print(
            f"Error: could not flush directory '{display_path(path)}' to "
            f"storage: {sync_error}"
        )
        return DirectorySync.FAILED
    finally:
        os.close(fd)
    return DirectorySync.SYNCED


def _note_directory_fsync_unsupported(path: str, error: OSError) -> DirectorySync:
    global _directory_fsync_warning_shown
    if not _directory_fsync_warning_shown:
        _directory_fsync_warning_shown = True
        print(
            f"Note: this filesystem cannot flush directory entries "
            f"('{display_path(path)}': {error.strerror or error}). File "
            "contents are still flushed before any source file is deleted."
        )
    return DirectorySync.UNSUPPORTED


# ---------------------------------------------------------------------------
# Atomic no-clobber destination commits
# ---------------------------------------------------------------------------
# Stackcopy classifies a destination (absent / identical / zero-byte /
# conflict) and only later commits to it.  Anything may happen in between:
# another importer, a sync client, a card reader daemon, or a second Stackcopy.
# Re-stat'ing just before the commit narrows that window but never closes it,
# because the stat and the rename are two separate syscalls.
#
# The commit itself therefore has to be no-clobber, so that "the destination
# appeared after we looked" is decided by the kernel rather than by a race:
#
#   NATIVE_RENAME     renameat2(RENAME_NOREPLACE) on Linux, renamex_np(
#                     RENAME_EXCL) on macOS, MoveFileExW without
#                     MOVEFILE_REPLACE_EXISTING on Windows.  One syscall, no
#                     intermediate state, EEXIST decided atomically.
#   HARD_LINK         link() is required by POSIX to fail with EEXIST rather
#                     than replace, so it commits the destination atomically.
#                     The source name is removed afterward; if that fails,
#                     both names are retained. Used where the kernel or
#                     filesystem has no rename-flag support (older kernels,
#                     WSL's /mnt bridge, several FUSE mounts).
#
# There is deliberately no fallback based on an O_EXCL reservation.  Once the
# reservation descriptor is closed, another process can replace that public
# name before a following rename, and os.replace() would then destroy its file.
# If neither primitive above works, the commit fails closed and the source is
# left alone.


class NoReplaceUnsupported(OSError):
    """This filesystem cannot perform *this* no-clobber mechanism.

    Internal signalling only - it means "try the next mechanism", never "give
    up and overwrite".  It is not raised out of atomic_rename_no_replace().
    """


class HardLinkSourceRemovalError(OSError):
    """The destination link landed, but the source link could not be removed."""


class NoReplaceMechanism(Enum):
    """Which atomic no-clobber primitive committed a destination."""

    NATIVE_RENAME = "native_rename"
    HARD_LINK = "hard_link"


_TEMP_PREFIX = ".__stackcopy_tmp__"
_GUARD_PREFIX = ".__stackcopy_guard__"
_PIN_PREFIX = ".__stackcopy_pin__"

# "The kernel or filesystem does not implement this", as opposed to "the
# operation was refused".  Only these fall through to the next mechanism; a
# genuine EACCES/EROFS/ENOSPC must surface as the failure it is.
_MECHANISM_UNSUPPORTED_ERRNOS = frozenset(
    getattr(errno, name)
    for name in ("EINVAL", "ENOSYS", "ENOTSUP", "EOPNOTSUPP", "EPERM", "EMLINK")
    if hasattr(errno, name)
)

# Linux renameat2()
_AT_FDCWD = -100
_RENAME_NOREPLACE = 1
# macOS renamex_np()
_RENAME_EXCL = 0x00000004
# Windows error codes that MoveFileExW reports for the cases we care about.
_ERROR_FILE_NOT_FOUND = 2
_ERROR_PATH_NOT_FOUND = 3
_ERROR_NOT_SAME_DEVICE = 17
_ERROR_FILE_EXISTS = 80
_ERROR_ALREADY_EXISTS = 183

# System call numbers for renameat2 on the Linux ports Stackcopy is likely to
# meet, used only when libc is too old to export a renameat2() wrapper.
# Anything not listed simply falls through to the hard-link mechanism.
_LINUX_RENAMEAT2_SYSCALL_NUMBERS = {
    "x86_64": 316,
    "i386": 353,
    "i486": 353,
    "i586": 353,
    "i686": 353,
    "aarch64": 276,
    "aarch64_be": 276,
    "armv6l": 382,
    "armv7l": 382,
    "armv8l": 382,
    "ppc64": 357,
    "ppc64le": 357,
    "s390x": 347,
    "riscv64": 276,
    "loongarch64": 276,
}

# Resolved once per process: a callable(src, dest) -> None, or None when this
# platform has no native no-replace rename at all.
_native_rename_no_replace_impl: Any = "unresolved"


def _sidecar_path(dest_path: str, prefix: str) -> str:
    """A unique name beside dest_path, used for temp/guard/pin files.

    Uniqueness is what makes the guard and pin safe: a name nothing else can
    hold cannot be clobbered by, or clobber, anybody.
    """
    dest_dir = os.path.dirname(dest_path) or "."
    return os.path.join(
        dest_dir, f"{prefix}{os.path.basename(dest_path)}.{uuid.uuid4().hex}"
    )


def _windows_native_rename_no_replace():
    """MoveFileExW with no flags: no replace, no cross-volume copy."""
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    move_file = kernel32.MoveFileExW
    move_file.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD]
    move_file.restype = wintypes.BOOL

    def rename(src_path: str, dest_path: str) -> None:
        # dwFlags = 0 deliberately.  MOVEFILE_REPLACE_EXISTING is the clobber
        # this module exists to avoid, and MOVEFILE_COPY_ALLOWED would turn a
        # cross-volume move into an unflushed copy+delete behind Stackcopy's
        # back instead of reporting EXDEV so the durable path can run.
        ctypes.set_last_error(0)
        if move_file(src_path, dest_path, 0):
            return
        code = ctypes.get_last_error()
        raise _windows_error_to_oserror(code, src_path, dest_path) or ctypes.WinError(
            code
        )

    return rename


def _windows_error_to_oserror(
    code: int, src_path: str, dest_path: str
) -> OSError | None:
    """Map the MoveFileExW failures Stackcopy has to distinguish.

    Returns None for anything else, so the caller can fall back to ctypes'
    own rendering of the Windows error.
    """
    if code in (_ERROR_ALREADY_EXISTS, _ERROR_FILE_EXISTS):
        return FileExistsError(errno.EEXIST, "destination already exists", dest_path)
    if code == _ERROR_NOT_SAME_DEVICE:
        return OSError(errno.EXDEV, "Invalid cross-device link", src_path)
    if code in (_ERROR_FILE_NOT_FOUND, _ERROR_PATH_NOT_FOUND):
        return FileNotFoundError(errno.ENOENT, "no such file", src_path)
    return None


def _linux_native_rename_no_replace():
    """renameat2(AT_FDCWD, src, AT_FDCWD, dest, RENAME_NOREPLACE)."""
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    call = getattr(libc, "renameat2", None)
    if call is not None:
        call.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_uint,
        ]
        call.restype = ctypes.c_int

        def invoke(src: bytes, dest: bytes) -> int:
            return call(_AT_FDCWD, src, _AT_FDCWD, dest, _RENAME_NOREPLACE)

    else:
        number = _LINUX_RENAMEAT2_SYSCALL_NUMBERS.get(platform.machine())
        if number is None:
            return None
        syscall = libc.syscall
        syscall.restype = ctypes.c_long

        def invoke(src: bytes, dest: bytes) -> int:
            return syscall(
                ctypes.c_long(number),
                ctypes.c_int(_AT_FDCWD),
                ctypes.c_char_p(src),
                ctypes.c_int(_AT_FDCWD),
                ctypes.c_char_p(dest),
                ctypes.c_uint(_RENAME_NOREPLACE),
            )

    def rename(src_path: str, dest_path: str) -> None:
        ctypes.set_errno(0)
        if invoke(os.fsencode(src_path), os.fsencode(dest_path)) == 0:
            return
        raise _errno_to_oserror(ctypes.get_errno(), src_path, dest_path)

    return rename


def _macos_native_rename_no_replace():
    """renamex_np(src, dest, RENAME_EXCL), available since macOS 10.12."""
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    call = getattr(libc, "renamex_np", None)
    if call is None:
        return None
    call.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
    call.restype = ctypes.c_int

    def rename(src_path: str, dest_path: str) -> None:
        ctypes.set_errno(0)
        result = call(
            os.fsencode(src_path), os.fsencode(dest_path), ctypes.c_uint(_RENAME_EXCL)
        )
        if result == 0:
            return
        raise _errno_to_oserror(ctypes.get_errno(), src_path, dest_path)

    return rename


def _errno_to_oserror(code: int, src_path: str, dest_path: str) -> OSError:
    """Turn a raw libc errno into the exception the callers expect."""
    if code == errno.EEXIST:
        return FileExistsError(code, "destination already exists", dest_path)
    if code == errno.ENOENT:
        return FileNotFoundError(code, "no such file or directory", src_path)
    if code in _MECHANISM_UNSUPPORTED_ERRNOS:
        return NoReplaceUnsupported(code, os.strerror(code) if code else "unsupported")
    return OSError(code, os.strerror(code) if code else "rename failed", src_path)


def native_rename_no_replace_available() -> bool:
    """True when this platform exports a no-replace rename at all.

    Resolved once per process; a platform without one is not an error, it just
    means the hard-link mechanism carries the commits where the filesystem
    supports it.
    """
    global _native_rename_no_replace_impl
    if _native_rename_no_replace_impl == "unresolved":
        try:
            if IS_WINDOWS:
                _native_rename_no_replace_impl = _windows_native_rename_no_replace()
            elif IS_MACOS:
                _native_rename_no_replace_impl = _macos_native_rename_no_replace()
            elif sys.platform.startswith("linux"):
                _native_rename_no_replace_impl = _linux_native_rename_no_replace()
            else:
                _native_rename_no_replace_impl = None
        except (OSError, AttributeError, ImportError, ValueError):
            _native_rename_no_replace_impl = None
    return _native_rename_no_replace_impl is not None


def _native_rename_no_replace(src_path: str, dest_path: str) -> NoReplaceMechanism:
    if not native_rename_no_replace_available():
        raise NoReplaceUnsupported(
            errno.ENOSYS, "no native no-replace rename on this platform"
        )
    _native_rename_no_replace_impl(src_path, dest_path)
    return NoReplaceMechanism.NATIVE_RENAME


def _hard_link_rename_no_replace(src_path: str, dest_path: str) -> NoReplaceMechanism:
    """link() then unlink(): POSIX guarantees link() fails on EEXIST."""
    try:
        os.link(src_path, dest_path)
    except FileExistsError:
        raise
    except FileNotFoundError:
        raise
    except OSError as link_error:
        if link_error.errno == errno.EXDEV:
            raise
        if link_error.errno in _MECHANISM_UNSUPPORTED_ERRNOS:
            raise NoReplaceUnsupported(
                link_error.errno, f"hard links unavailable here: {link_error}"
            ) from link_error
        raise
    try:
        os.unlink(src_path)
    except OSError as unlink_error:
        # Never roll back through the public destination name.  Another
        # process can replace that name between link() and cleanup, in which
        # case unlink(dest_path) would delete an unrelated file.  Retaining
        # both links is safe and lets the caller report the degraded move.
        raise HardLinkSourceRemovalError(
            unlink_error.errno,
            f"source '{src_path}' could not be removed after destination link "
            f"'{dest_path}' was created; Stackcopy did not unlink the "
            f"destination: {unlink_error}",
            src_path,
        ) from unlink_error
    return NoReplaceMechanism.HARD_LINK


def atomic_rename_no_replace(src_path: str, dest_path: str) -> NoReplaceMechanism:
    """Rename src_path onto dest_path, never replacing an existing dest_path.

    On success src_path no longer exists and dest_path holds it.  Raises
    FileExistsError when the destination is already taken - decided by the
    kernel, not by a preceding stat - OSError(EXDEV) for a cross-filesystem
    rename, and OSError for anything else.  It never overwrites.
    """
    for mechanism in (
        _native_rename_no_replace,
        _hard_link_rename_no_replace,
    ):
        try:
            return mechanism(src_path, dest_path)
        except NoReplaceUnsupported:
            continue
    raise OSError(
        errno.ENOSYS,
        "no atomic no-clobber rename is available on this filesystem",
        dest_path,
    )


def quarantine_destination(dest_path: str) -> str | None:
    """Atomically move whatever is at dest_path aside to a unique guard name.

    Returns the guard path, or None when the destination had already vanished.
    Nothing is destroyed: this only frees the name, so the caller can verify
    that what it captured really is the file it planned to replace before
    anything irreversible happens.
    """
    guard_path = _sidecar_path(dest_path, _GUARD_PREFIX)
    try:
        atomic_rename_no_replace(dest_path, guard_path)
    except FileNotFoundError:
        return None
    return guard_path


def restore_quarantined_destination(guard_path: str, dest_path: str) -> bool:
    """Put a quarantined destination back, reporting whether it got home."""
    try:
        atomic_rename_no_replace(guard_path, dest_path)
    except OSError:
        return False
    return True


def release_quarantined_destination(
    guard_path: str, dest_path: str, operation_name: str
) -> None:
    """Undo a quarantine after the replacement did not happen.

    If the destination name has been taken in the meantime the guarded file
    cannot go home, so it is kept under its guard name and reported.  Deleting
    it here is never an option: it is the user's file.
    """
    if restore_quarantined_destination(guard_path, dest_path):
        return
    print(
        f"Warning: {operation_name} left the previous '{display_path(dest_path)}' "
        f"at '{display_path(guard_path)}' because the destination name was "
        "taken again before it could be restored. That file was not deleted."
    )


# Read size for cross-filesystem copies.  See _copy_file_contents.
_COPY_BUFFER_SIZE = 4 * 1024 * 1024


def _copy_file_contents(src_path: str, dest_path: str) -> None:
    """Copy file data using reads large enough to keep a card reader busy.

    On Linux, shutil.copyfile() falls back to sendfile() between different
    filesystems.  sendfile() moves data through a 64 KiB pipe, so the kernel
    never sees a read bigger than the device's readahead window (128 KiB by
    default).  SD readers pay a fixed cost per request, which makes that far
    slower than the 512 KiB requests a large read() produces.

    Same-filesystem copies still go through shutil.copyfile(), which can
    reflink or copy inside the kernel.
    """
    if not sys.platform.startswith("linux"):
        shutil.copyfile(src_path, dest_path)
        return
    src_stat = os.stat(src_path)
    if src_stat.st_dev == os.stat(os.path.dirname(dest_path) or ".").st_dev:
        shutil.copyfile(src_path, dest_path)
        return
    # As shutil.copyfile() does: opening a pipe could block forever.
    if stat.S_ISFIFO(src_stat.st_mode):
        raise shutil.SpecialFileError(f"`{src_path}` is a named pipe")
    buffer = memoryview(bytearray(_COPY_BUFFER_SIZE))
    with open(src_path, "rb", buffering=0) as fsrc:
        with open(dest_path, "wb") as fdst:
            while count := fsrc.readinto(buffer):
                fdst.write(buffer[:count])


def _atomic_copy2(src_path: str, dest_path: str, durable: bool = False) -> bool:
    """Copy to a temp file in dest dir, then atomically commit it to dest_path.

    The commit is no-clobber (see atomic_rename_no_replace): if the
    destination has appeared since it was classified, FileExistsError is
    raised and nothing is overwritten.  Callers that intend to replace an
    existing destination must quarantine it first, so that by the time this
    runs the destination name really is expected to be free.

    With ``durable=True`` the copied bytes are flushed to stable storage
    *before* the commit, and the resulting directory entry is flushed after
    it.  Returns True when it is safe to delete the source: either the
    directory entry was flushed, or this platform/filesystem has no way to
    flush one and the (already durable) file contents are the best guarantee
    available.  Callers about to delete the source must pass ``durable=True``;
    a plain copy leaves the source in place and does not need the cost.
    """
    dest_dir = os.path.dirname(dest_path)
    os.makedirs(dest_dir, exist_ok=True)
    tmp_path = _sidecar_path(dest_path, _TEMP_PREFIX)
    try:
        _copy_file_contents(src_path, tmp_path)
        # Order matters: the writable descriptor used for the durability flush
        # is opened *before* copystat stamps the source's mode bits onto the
        # temp file.  Camera originals are often write-protected, and applying
        # those bits first would make a reopen-to-fsync fail with EACCES on a
        # copy that had in fact succeeded.  Holding the descriptor across
        # copystat keeps the flush independent of the resulting permissions,
        # while the destination still ends up with the source's metadata.
        temp_fd = None
        if durable:
            try:
                temp_fd = os.open(tmp_path, os.O_RDWR)
            except OSError as open_error:
                raise DurabilityError(
                    open_error.errno,
                    f"could not open the copy of '{dest_path}' to flush it: "
                    f"{open_error}",
                ) from open_error
        try:
            shutil.copystat(src_path, tmp_path)
            if temp_fd is not None:
                try:
                    fsync_file(temp_fd)
                except OSError as sync_error:
                    raise DurabilityError(
                        sync_error.errno,
                        f"could not flush '{dest_path}' to storage: {sync_error}",
                    ) from sync_error
        finally:
            if temp_fd is not None:
                os.close(temp_fd)
        # Atomic no-clobber commit: dest_path ends up either untouched (because
        # somebody else got there first) or holding the complete copy, never
        # partial and never somebody else's file.
        atomic_rename_no_replace(tmp_path, dest_path)
    finally:
        # Clean up temp if something went wrong before the commit
        try:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
        except OSError:
            pass

    if not durable:
        return True
    return fsync_directory(dest_dir) is not DirectorySync.FAILED


# Destinations that existed before this invocation and were replaced (or, in a
# dry run, would be replaced) because --force was given.  Module-level so every
# operation mode reports the same tally; reset at the start of each run.
forced_overwrite_paths: list[str] = []

# Sources whose data reached the destination but which could not be removed.
# Tallied at the point the outcome is decided so no call site can forget it.
source_remains_paths: list[str] = []


def _destination_still_holds(dest_path: str, pinned: FileFingerprint | None) -> bool:
    """True when dest_path still names exactly the pinned file."""
    if pinned is None:
        return False
    current = _file_fingerprint(dest_path)
    if current is None or not inode_identity_is_meaningful(current, pinned):
        return False
    return current.device == pinned.device and current.inode == pinned.inode


def _delete_redundant_source(
    src_path: str, dest_path: str, expected: FileFingerprint | None
) -> tuple[OperationResult, int]:
    """Finish a move whose destination already holds an identical copy.

    Emptying the card on a repeated import is the useful part of this case, but
    the "is it identical?" check and the deletion are separate steps: if the
    destination were replaced in between, the unlink would destroy the only
    remaining copy of the photo.

    So the destination is *pinned* first - a second hard link to that exact
    inode, under a unique name nothing else can reach.  A pin cannot be taken
    away by anyone renaming, replacing or deleting the destination, so the
    verified bytes stay reachable whatever happens next.  The source is removed
    only while the pinned inode is still the file that was compared, and if the
    destination is swapped anyway the pin - not the card - is what keeps the
    photo, and the run says so instead of reporting a clean move.
    """
    destination_now = _file_fingerprint(dest_path)
    if (
        expected is None
        or destination_now is None
        or not inode_identity_is_meaningful(destination_now, expected)
    ):
        # Without trustworthy inode identity there is no way to prove the
        # destination stays put, so the card keeps the only provable copy.
        print(
            f"Note: destination '{dest_path}' already exists with identical "
            "content, but this filesystem cannot prove it stays put while the "
            f"source is removed; kept '{src_path}'."
        )
        source_remains_paths.append(src_path)
        return OperationResult(OperationOutcome.COPIED_SOURCE_REMAINS), 0

    pin_path = _sidecar_path(dest_path, _PIN_PREFIX)
    try:
        os.link(dest_path, pin_path)
    except OSError as pin_error:
        print(
            f"Note: destination '{dest_path}' already exists with identical "
            "content, but this filesystem cannot hold it still while the "
            f"source is removed ({pin_error}); kept '{src_path}'."
        )
        source_remains_paths.append(src_path)
        return OperationResult(OperationOutcome.COPIED_SOURCE_REMAINS), 0

    pinned = _file_fingerprint(pin_path)
    keep_pin = False
    try:
        # Equality with the fingerprint the identical-content comparison was
        # made against is what makes the pin meaningful: same device, same
        # inode, same size, same mtime means this is that very file in that
        # very state, so it does not have to be read again.
        if pinned != expected or not _destination_still_holds(dest_path, pinned):
            print(
                f"Warning: '{dest_path}' changed after Stackcopy compared it, "
                f"so the source '{src_path}' was kept rather than deleted."
            )
            return OperationResult(OperationOutcome.FAILED), 0

        try:
            os.unlink(src_path)
        except OSError as delete_error:
            # The destination already holds this photo, so this is not a
            # failure to retry or recover - it is a move that stopped one
            # step short, and the card still holds the original.
            print(
                f"Note: destination '{dest_path}' already exists with identical content; "
                f"source '{src_path}' could not be deleted: {delete_error}"
            )
            source_remains_paths.append(src_path)
            return OperationResult(OperationOutcome.COPIED_SOURCE_REMAINS), 0

        if _destination_still_holds(dest_path, pinned):
            print(
                f"Note: destination '{dest_path}' already exists with identical content; "
                f"deleted source '{src_path}'."
            )
            return OperationResult(OperationOutcome.SUCCESS), 0

        # The destination was swapped in the instant after it was verified.
        # Nothing was lost - the pin still holds the photo - but this is not a
        # move that finished, so it is never reported as one.
        keep_pin = True
        print(
            f"Warning: '{dest_path}' was replaced immediately after Stackcopy "
            f"verified it and removed '{src_path}'. The verified photo was not "
            f"lost: it is kept at '{display_path(pin_path)}'."
        )
        return OperationResult(OperationOutcome.FAILED), 0
    finally:
        if not keep_pin:
            try:
                os.unlink(pin_path)
            except OSError:
                pass


def _report_destination_taken(
    operation_name: str, src_path: str, dest_path: str
) -> None:
    print(
        f"Warning: '{display_path(dest_path)}' appeared while Stackcopy was "
        f"{operation_name} '{display_path(src_path)}'. That file was left "
        "untouched and the source was kept; re-run to file this photo."
    )


def safe_file_operation(
    operation,
    src_path,
    dest_path,
    operation_name,
    force=False,
    dry_run=False,
    destination_check: DestinationCheck | None = None,
):
    """
    Perform a safe file copy or move.
    Returns: (OperationResult, bytes_copied_count)

    The result is truthy whenever the destination was placed, so callers that
    only ask "did this land?" need no changes; callers that must distinguish a
    finished move from a copy whose source could not be removed read
    ``result.outcome``.

    Every destructive step is fail-closed rather than merely re-checked:
    destinations are committed with an atomic no-clobber rename, a destination
    Stackcopy means to replace is quarantined and identified before anything
    irreversible happens, and a redundant source is deleted only while a pinned
    destination provably still holds its content.
    """
    succeeded = OperationResult(OperationOutcome.SUCCESS)

    # Determine size before operation in case of move/deletion
    src_size = 0
    if os.path.exists(src_path):
        try:
            src_size = os.path.getsize(src_path)
        except OSError:
            pass

    check = refresh_destination_check(src_path, dest_path, destination_check)

    # The same-file case is classified as identical, but must remain a no-op:
    # deleting the source of a move would delete the destination too.  Inode
    # identity is only consulted where it is meaningful (see
    # is_same_physical_file); otherwise the paths themselves decide.
    if check.state == DestinationState.IDENTICAL and is_same_physical_file(
        src_path, dest_path, check
    ):
        return succeeded, 0

    # --force permits replacement of conflicting content; it does not require
    # rewriting a destination that is already identical.
    if check.state == DestinationState.IDENTICAL:
        if dry_run:
            if operation == "move":
                print(
                    "Would delete source because identical destination already "
                    f"exists: '{src_path}'"
                )
            else:
                print(
                    "Would skip copy because identical destination already "
                    f"exists: '{dest_path}'"
                )
            return succeeded, 0

        if operation == "move":
            return _delete_redundant_source(
                src_path, dest_path, check.destination_fingerprint
            )

        print(
            f"Note: destination '{dest_path}' already exists with identical content; "
            f"skipping copy from '{src_path}'."
        )
        return succeeded, 0

    forced_overwrite = False
    # The exact destination Stackcopy intends to replace, or None when it
    # expects to commit onto a free name.  Replacing anything else - a file
    # that appeared or changed since classification - is never allowed.
    replaced_fingerprint: FileFingerprint | None = None
    if check.state == DestinationState.ZERO_BYTE_RECOVERABLE:
        if not force:
            msg = (
                "replacing from source" if not dry_run else "would replace from source"
            )
            print(f"Note: destination '{dest_path}' exists but is 0 bytes; {msg}.")
        replaced_fingerprint = check.destination_fingerprint
    elif check.state == DestinationState.CONFLICT:
        if not force:
            if dry_run:
                print(
                    f"Warning: '{dest_path}' already exists. Would need --force to overwrite."
                )
            else:
                print(
                    f"Warning: '{dest_path}' already exists. Use --force to overwrite."
                )
            return OperationResult(OperationOutcome.FAILED), 0
        # Destroying a pre-existing, differing file is the one destructive
        # thing Stackcopy does.  Always say so, with or without --verbose, and
        # tally it here so no mode can forget to report it.
        forced_overwrite = True
        replaced_fingerprint = check.destination_fingerprint
        verb = "Would overwrite" if dry_run else "Overwriting"
        print(f"{verb} differing existing file because --force:")
        print(f"  {dest_path}")

    def placed(outcome=OperationOutcome.SUCCESS) -> OperationResult:
        """Build a result for a destination that was actually written.

        The forced-overwrite tally is recorded here rather than at the point
        of decision, so a copy that then fails - leaving the pre-existing
        destination intact - is never counted as an overwrite.
        """
        if forced_overwrite:
            forced_overwrite_paths.append(dest_path)
        if outcome is OperationOutcome.COPIED_SOURCE_REMAINS:
            source_remains_paths.append(src_path)
        return OperationResult(outcome, forced_overwrite=forced_overwrite)

    if dry_run:
        return placed(), 0

    guard_path: str | None = None
    if replaced_fingerprint is not None:
        # Free the destination name by moving the existing file aside rather
        # than by overwriting it.  Quarantining destroys nothing, so the
        # captured file can still be identified - and put back - before any
        # irreversible step.  This is what turns "stat again and hope" into a
        # decision the kernel makes.
        try:
            guard_path = quarantine_destination(dest_path)
        except OSError as guard_error:
            print(
                f"Error {operation_name} '{src_path}' to '{dest_path}': the "
                f"existing destination could not be set aside safely "
                f"({guard_error}). The source was left untouched."
            )
            return OperationResult(OperationOutcome.FAILED), 0
        if guard_path is None:
            # It vanished by itself, so nothing is being replaced after all and
            # nothing may be tallied as an overwrite.
            forced_overwrite = False
        elif _file_fingerprint(guard_path) != replaced_fingerprint:
            release_quarantined_destination(guard_path, dest_path, operation_name)
            print(
                f"Warning: '{display_path(dest_path)}' changed after Stackcopy "
                "checked it, so it was not replaced. The source was kept; "
                "re-run to reclassify it."
            )
            return OperationResult(OperationOutcome.FAILED), 0

    try:
        result, moved = _run_file_operation(
            operation,
            src_path,
            dest_path,
            operation_name,
            src_size,
            placed,
        )
    except BaseException:
        # Includes KeyboardInterrupt: an interrupted replacement must put the
        # destination it borrowed back.
        if guard_path is not None:
            release_quarantined_destination(guard_path, dest_path, operation_name)
        raise

    if guard_path is not None:
        if result:
            # The replacement landed, so the identified file it replaced is
            # genuinely finished with.  Nothing else knows this name, so there
            # is no other claim on it to respect.
            try:
                os.unlink(guard_path)
            except OSError as cleanup_error:
                print(
                    f"Note: the replaced copy of '{display_path(dest_path)}' "
                    f"could not be removed from '{display_path(guard_path)}': "
                    f"{cleanup_error}"
                )
        else:
            release_quarantined_destination(guard_path, dest_path, operation_name)

    return result, moved


def _run_file_operation(
    operation, src_path, dest_path, operation_name, src_size, placed
):
    """Commit one copy or move onto a destination name expected to be free."""
    try:
        if operation == "move":
            try:
                # Same-filesystem fast path (metadata only).  Nothing is
                # copied, so no fsync is warranted here.
                atomic_rename_no_replace(src_path, dest_path)
                return placed(), 0
            except FileExistsError:
                _report_destination_taken(operation_name, src_path, dest_path)
                return OperationResult(OperationOutcome.FAILED), 0
            except OSError as move_error:
                if move_error.errno == errno.EXDEV:
                    # Cross-device: durable copy, then delete the source.  The
                    # source is never deleted before the destination bytes are
                    # known to have reached storage.
                    source_may_be_deleted = _atomic_copy2(
                        src_path, dest_path, durable=True
                    )
                    if not source_may_be_deleted:
                        print(
                            f"Note: {operation_name} '{src_path}' to '{dest_path}' copied "
                            "the data, but its durability could not be confirmed; "
                            "the source was left in place."
                        )
                        return (
                            placed(OperationOutcome.COPIED_SOURCE_REMAINS),
                            src_size,
                        )
                    try:
                        os.unlink(src_path)
                    except OSError as delete_error:
                        print(
                            f"Note: {operation_name} '{src_path}' to '{dest_path}' completed, "
                            f"but source could not be deleted: {delete_error}"
                        )
                        return (
                            placed(OperationOutcome.COPIED_SOURCE_REMAINS),
                            src_size,
                        )
                    # For cross-device moves, bytes were physically moved
                    return placed(), src_size
                else:
                    raise
        elif operation == "copy":
            # The source stays put, so the extra flush would buy nothing.
            _atomic_copy2(src_path, dest_path)
            return placed(), src_size

        # Unknown operation: nothing was written, so nothing is tallied.
        return OperationResult(OperationOutcome.SUCCESS), 0

    except FileExistsError:
        # Something else claimed the destination between classification and
        # commit.  The no-clobber commit refused rather than overwriting it.
        _report_destination_taken(operation_name, src_path, dest_path)
        return OperationResult(OperationOutcome.FAILED), 0
    except HardLinkSourceRemovalError as removal_error:
        print(
            f"Note: {operation_name} '{src_path}' to '{dest_path}' created the "
            "destination link, but the source could not be removed "
            f"({removal_error.__cause__ or removal_error}). Stackcopy did not "
            "unlink the destination; the source was kept."
        )
        return placed(OperationOutcome.COPIED_SOURCE_REMAINS), 0
    except DurabilityError as durability_error:
        print(
            f"Error {operation_name} '{src_path}' to '{dest_path}': "
            f"{durability_error.strerror or durability_error}. "
            "The source was left untouched."
        )
        return OperationResult(OperationOutcome.FAILED), 0
    except (OSError, shutil.Error) as e:
        print(f"Error {operation_name} '{src_path}' to '{dest_path}': {e}")
        return OperationResult(OperationOutcome.FAILED), 0


def format_bytes(n: int) -> str:
    """Format bytes into human readable string (KiB, MiB, etc)."""
    # Special case for bytes to avoid decimals (e.g. "12 B" not "12.0 B")
    if abs(n) < 1024:
        return f"{int(n)} B"

    val = float(n) / 1024.0
    for unit in ["KiB", "MiB", "GiB", "TiB"]:
        if abs(val) < 1024.0:
            return f"{val:3.1f} {unit}"
        val /= 1024.0
    return f"{val:.1f} PiB"


def get_existing_parent(path: str) -> str | None:
    """Return the nearest existing parent directory for a path."""
    try:
        path = os.path.abspath(path)
        while not os.path.exists(path):
            parent = os.path.dirname(path)
            if parent == path:  # Root reached and doesn't exist? Unlikely.
                return None
            path = parent
        return path
    except OSError:
        return None


def get_device_id(path: str) -> int | None:
    """Get the device ID for a path, walking up if it doesn't exist."""
    existing_path = get_existing_parent(path)
    if existing_path:
        try:
            return os.stat(existing_path).st_dev
        except OSError:
            return None
    return None


def estimate_required_bytes_for_ops(ops: list[tuple[str, str, str]]) -> dict[int, dict]:
    """
    Estimate space requirements for operations.
    ops: list of (src_path, dest_path, op_type) where op_type is 'move' or 'copy'.
    Returns: {device_id: {'bytes': int, 'count': int, 'sample_path': str}}
    """
    req_map = defaultdict(lambda: {"bytes": 0, "count": 0, "sample_path": None})

    for src_path, dest_path, op_type in ops:
        # 1. Get source size and device
        try:
            src_stat = os.stat(src_path)
            src_size = src_stat.st_size
            src_dev = src_stat.st_dev
        except OSError:
            # If source is missing/unreadable, we can't estimate size.
            # Treat as 0 bytes to avoid crashing.
            src_size = 0
            src_dev = None

        # 2. Get destination device
        dest_dev = get_device_id(dest_path)
        if dest_dev is None:
            continue

        # 3. Determine if this writes to destination
        writes_to_dest = False
        if op_type == "copy":
            writes_to_dest = True
        elif op_type == "move" and (src_dev is None or src_dev != dest_dev):
            # If we can't determine source device, assume cross-device (safest)
            writes_to_dest = True

        if writes_to_dest:
            info = req_map[dest_dev]
            info["bytes"] += src_size
            info["count"] += 1
            if info["sample_path"] is None:
                info["sample_path"] = dest_path

    return req_map


# Cache for confirmed filesystems to avoid repeated prompts
_confirmed_filesystems = set()


def _abort_low_space_without_confirmation(quiet: bool = False) -> None:
    if not quiet:
        print(
            "Refusing to proceed: destination space is low and no TTY is available to confirm."
        )
    sys.exit(1)


def confirm_if_low_space(ops: list[tuple[str, str, str]], dry_run: bool) -> None:
    """
    Check if destination filesystems have enough space. Prompt user if low.
    """
    required_map = estimate_required_bytes_for_ops(ops)

    for dev_id, info in required_map.items():
        if dev_id in _confirmed_filesystems:
            continue

        req_bytes = info["bytes"]
        count = info["count"]
        sample_path = info["sample_path"]
        if not sample_path:
            continue

        # Get free space
        check_path = get_existing_parent(sample_path)
        if not check_path:
            continue

        try:
            usage = shutil.disk_usage(check_path)
            free_bytes = usage.free
            total_bytes = usage.total
        except OSError:
            continue

        # Threshold: max(2 GiB, 5% of total) capped at 50 GiB for large drives
        reserve_bytes = max(2 * 1024**3, min(int(total_bytes * 0.05), 50 * 1024**3))

        estimated_free = free_bytes - req_bytes

        is_low = (req_bytes > free_bytes) or (estimated_free < reserve_bytes)

        if is_low:
            report = {
                "dry_run": dry_run,
                "sample_path": sample_path,
                "destination": check_path,
                "free_bytes": free_bytes,
                "required_bytes": req_bytes,
                "estimated_free_bytes": estimated_free,
                "reserve_bytes": reserve_bytes,
                "count": count,
                "free": format_bytes(free_bytes),
                "required": format_bytes(req_bytes),
                "estimated_free": format_bytes(estimated_free),
                "reserve": format_bytes(reserve_bytes),
                "shortfall": (
                    format_bytes(-estimated_free) if estimated_free < 0 else None
                ),
            }

            if os.environ.get("STACKCOPY_ASSUME_YES") == "1" and not dry_run:
                if not _LOW_SPACE_REPORTS_ENABLED:
                    print(
                        "Proceeding despite low space (confirmed via STACKCOPY_ASSUME_YES)."
                    )
                _confirmed_filesystems.add(dev_id)
                continue

            if _LOW_SPACE_REPORTS_ENABLED:
                _emit_low_space_report(report)
                if not dry_run:
                    _abort_low_space_without_confirmation(quiet=True)

            header = "DRY RUN WARNING" if dry_run else "WARNING"
            print(
                f"\n{header}: Low disk space detected on destination device for '{sample_path}'"
            )
            print(f"  Destination filesystem: {check_path}")
            print(f"  Current free space:     {format_bytes(free_bytes)}")
            print(f"  Required ({count} files):   {format_bytes(req_bytes)}")

            if estimated_free < 0:
                print(
                    f"  Est. free after ops:    {format_bytes(estimated_free)} (OVERFLOW by {format_bytes(-estimated_free)})"
                )
            else:
                print(f"  Est. free after ops:    {format_bytes(estimated_free)}")

            print(f"  Reserve threshold:      {format_bytes(reserve_bytes)}")

            if dry_run:
                # A preview performs no writes and never needs confirmation.
                continue

            if not sys.stdin.isatty():
                _abort_low_space_without_confirmation()

            try:
                response = input("  Proceed anyway? [y/N] ").strip().lower()
            except EOFError:
                print()
                _abort_low_space_without_confirmation()
            if response not in ("y", "yes"):
                print("Aborted by user.")
                sys.exit(1)

            _confirmed_filesystems.add(dev_id)


def is_cross_device(src_path, dest_path):
    """Check if source and destination are on different devices."""
    try:
        return os.stat(src_path).st_dev != os.stat(dest_path).st_dev
    except OSError:
        return True  # Assume cross-device if we can't tell


def format_action_message(
    operation_mode, filename, dest_filename, dest_dir, success, dry_run, used_prefix
):
    """Generate consistent action messages for all operations."""
    if (
        operation_mode == "rename"
        or operation_mode == "lightroom"
        or operation_mode == "lightroomimport"
    ):
        if dry_run:
            action = "Would rename"
        else:
            action = "Renamed" if success else "Failed to rename"
        return f"{action} '{filename}' to '{dest_filename}'"
    else:  # copy or stackcopy
        if operation_mode == "stackcopy" or used_prefix:
            if dry_run:
                action = "Would copy and rename"
            else:
                action = (
                    "Copied and renamed" if success else "Failed to copy and rename"
                )
        else:
            if dry_run:
                action = "Would copy"
            else:
                action = "Copied" if success else "Failed to copy"
        return (
            f"{action} '{filename}' to '{dest_filename}' in '{display_path(dest_dir)}'"
        )


# ---------------------------------------------------------------------------
# ExifTool capability
# ---------------------------------------------------------------------------
# ExifTool stays optional: Stackcopy's heuristic finds in-camera stacks well
# whenever the JPG still has its ORF source frames beside it.  What ExifTool
# adds is the camera's own word for it - the OM SYSTEM StackedImage MakerNote
# written into the finished JPG - which is the only thing that can recognise a
# stack whose RAW frames were never copied, were already deleted, or were
# never shot at all because the camera was set to JPEG only.
#
# "OM SYSTEM" MakerNotes arrived in ExifTool 12.41.  Older builds parse the
# older "OLYMPUS" signature only, so an OM-1 file reads as an unrecognised
# MakerNote block and the tag never appears.  That is a real capability floor,
# not a preference, so it is checked once and reported in plain language
# rather than silently degrading.

# ExifTool 12.41 (2022-03-01) added OM SYSTEM MakerNote support; an OM-1's
# StackedImage tag is unreadable below this.
EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION = (12, 41)
EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION_TEXT = "12.41"
# The version Stackcopy 1.6.5 is tested against.  Newer is fine; this is a
# known-good floor for "recommended", never a requirement, and Stackcopy never
# checks the internet for it.  The Windows app's bundled copy is pinned
# separately, in packaging/fetch_exiftool.py.
EXIFTOOL_RECOMMENDED_VERSION_TEXT = "13.59"
EXIFTOOL_DOWNLOAD_URL = "https://exiftool.org/"


class ExifToolStatus(Enum):
    """What ExifTool can do for this run, in one machine-readable word."""

    # Present and new enough to read OM SYSTEM MakerNotes.
    OM_SYSTEM_SUPPORTED = "om_system_supported"
    # Present, but predates OM SYSTEM MakerNote support (< 12.41).
    TOO_OLD = "too_old"
    # An executable was found but could not be asked for its version.
    UNUSABLE = "unusable"
    # No ExifTool anywhere.
    MISSING = "missing"


class ExifToolSource(Enum):
    """Where the ExifTool in use came from."""

    OVERRIDE = "override"  # STACKCOPY_EXIFTOOL
    BUNDLED = "bundled"  # shipped inside a packaged build
    PATH = "path"  # found on PATH
    NONE = "none"


@dataclass(frozen=True)
class ExifToolInfo:
    """One process-wide answer about ExifTool, shared by the CLI and the GUI."""

    executable: str | None
    version: str | None
    version_tuple: tuple[int, int] | None
    source: ExifToolSource
    error: str | None = None
    # When the ``exiftool`` script and the ``Image::ExifTool`` library it
    # loads disagree, ``exiftool -ver`` prints a "Library version is X.YY"
    # warning.  The library is what actually parses MakerNotes, so it, not the
    # script's own version, is the real capability floor.
    library_version: str | None = None
    library_version_tuple: tuple[int, int] | None = None

    @property
    def available(self) -> bool:
        """True when ExifTool can actually be run and reported a version."""
        return self.executable is not None and self.version_tuple is not None

    @property
    def effective_om_system_version(self) -> tuple[int, int] | None:
        """The version that governs OM SYSTEM MakerNote support.

        That is the loaded ``Image::ExifTool`` library's version when ExifTool
        warned it differs from the script's, otherwise the reported version.
        """
        if self.library_version_tuple is not None:
            return self.library_version_tuple
        return self.version_tuple

    @property
    def has_library_mismatch(self) -> bool:
        """True when a "Library version is X.YY" warning was seen and the loaded
        ``Image::ExifTool`` library version differs from the ``exiftool`` script
        version reporting it."""
        return (
            self.library_version_tuple is not None
            and self.version_tuple is not None
            and self.library_version_tuple != self.version_tuple
        )

    @property
    def supports_om_system_makernotes(self) -> bool:
        """True when this build can read an OM-1's StackedImage tag."""
        effective = self.effective_om_system_version
        return (
            effective is not None
            and effective >= EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION
        )

    @property
    def status(self) -> ExifToolStatus:
        if self.available:
            if self.supports_om_system_makernotes:
                return ExifToolStatus.OM_SYSTEM_SUPPORTED
            return ExifToolStatus.TOO_OLD
        # An executable that was found, or one that was explicitly asked for
        # and could not be found, is a broken installation rather than an
        # absent one - and saying so is what lets the user fix it.
        if self.executable is not None or self.error is not None:
            return ExifToolStatus.UNUSABLE
        return ExifToolStatus.MISSING

    @property
    def is_bundled(self) -> bool:
        return self.source is ExifToolSource.BUNDLED


def parse_exiftool_version(text: str | None) -> tuple[int, int] | None:
    """Parse what ``exiftool -ver`` prints, or None when it makes no sense.

    ExifTool's version is a two-decimal number - 12.41, 13.59 - so a lone
    digit after the point is a dropped trailing zero (12.4 is 12.40), not a
    version between 12.03 and 12.04.
    """
    if not text:
        return None
    match = re.match(r"\s*(\d+)(?:\.(\d+))?", text)
    if not match:
        return None
    major = int(match.group(1))
    minor_text = match.group(2)
    if not minor_text:
        return (major, 0)
    if len(minor_text) == 1:
        minor_text += "0"
    return (major, int(minor_text))


_EXIFTOOL_LIBRARY_WARNING_RE = re.compile(
    r"Library version is\s+(\d+(?:\.\d+)?)", re.IGNORECASE
)


def parse_exiftool_library_version(text: str | None) -> tuple[int, int] | None:
    """Pull the version out of ExifTool's "Library version is X.YY" warning.

    ExifTool prints this when the ``Image::ExifTool`` module it loads is not
    the one the ``exiftool`` script shipped with - a stale system-wide install
    shadowing a newer one, most often.  Returns None when there is no such
    warning in ``text``.
    """
    if not text:
        return None
    match = _EXIFTOOL_LIBRARY_WARNING_RE.search(text)
    if not match:
        return None
    return parse_exiftool_version(match.group(1))


def format_exiftool_version(version_tuple: tuple[int, int]) -> str:
    """Render a parsed version back as ExifTool's two-decimal string."""
    return f"{version_tuple[0]}.{version_tuple[1]:02d}"


def exiftool_version_label(info: "ExifToolInfo") -> str | None:
    """The reported version, annotated when a stale library shadows it."""
    if info.version is None:
        return None
    if info.has_library_mismatch:
        return f"{info.version} [Warning: Library version is {info.library_version}]"
    return info.version


def _bundled_exiftool_path() -> str | None:
    """Find the ExifTool shipped inside a packaged build, if there is one.

    Packaged GUI builds place it in an ``exiftool`` directory beside the
    application's own files; the official Windows distribution needs its
    ``exiftool_files`` support directory to stay next to the executable, so
    the whole directory is bundled rather than the one binary.
    """
    roots: list[str] = []
    bundle_dir = getattr(sys, "_MEIPASS", None)
    if bundle_dir:
        roots.append(bundle_dir)
    if getattr(sys, "frozen", False):
        roots.append(os.path.dirname(os.path.abspath(sys.executable)))
        # One-folder PyInstaller builds keep data files in _internal/.
        roots.append(
            os.path.join(os.path.dirname(os.path.abspath(sys.executable)), "_internal")
        )
    names = ("exiftool.exe",) if IS_WINDOWS else ("exiftool",)
    for root in roots:
        for name in names:
            candidate = os.path.join(root, "exiftool", name)
            if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
                return candidate
    return None


def _fallback_exiftool_paths() -> tuple[str, ...]:
    """Fixed install locations to check alongside ``PATH``.

    A macOS app launched from Finder (including a packaged Stackcopy.app)
    inherits launchd's minimal PATH, not the shell's - so a Homebrew or
    MacPorts ``exiftool`` is invisible even though it runs fine from
    Terminal.  Apple Silicon Homebrew installs to /opt/homebrew/bin; Intel
    Homebrew and the official exiftool.org installer both use
    /usr/local/bin; MacPorts uses /opt/local/bin.

    Windows and Linux are not covered here on purpose. Every common install
    method there already lands on PATH: apt/dnf/pacman use /usr/bin,
    Chocolatey and Scoop add their own shims to PATH, and ExifTool's own
    Windows instructions say to drop exiftool.exe into C:\\Windows, which is
    always on PATH. A packaged Windows build also ships its own bundled
    ExifTool (see packaging/fetch_exiftool.py), so PATH gaps do not matter
    there either.
    """
    if not IS_MACOS:
        return ()
    return (
        "/opt/homebrew/bin/exiftool",
        "/usr/local/bin/exiftool",
        "/opt/local/bin/exiftool",
    )


def _candidate_exiftool_executables() -> tuple[str, ...]:
    """Every unbundled ExifTool worth asking about, PATH first, deduplicated."""
    seen: set[str] = set()
    candidates: list[str] = []
    on_path = shutil.which("exiftool")
    if on_path and on_path not in seen:
        candidates.append(on_path)
        seen.add(on_path)
    for candidate in _fallback_exiftool_paths():
        if candidate in seen:
            continue
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            candidates.append(candidate)
            seen.add(candidate)
    return tuple(candidates)


def _query_exiftool_version(
    executable: str,
) -> tuple[str | None, str | None, str | None]:
    """Run ``exiftool -ver`` once.

    Returns (version_text, error_text, notice_text) - notice_text carries any
    warnings ExifTool printed alongside a valid version, such as the "Library
    version is X.YY" mismatch warning.
    """
    try:
        completed = subprocess.run(
            [executable, "-ver"],
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
    except subprocess.TimeoutExpired:
        return None, "it did not answer -ver within 30 seconds", None
    except (OSError, subprocess.SubprocessError) as run_error:
        return None, f"it could not be run ({run_error})", None
    if completed.returncode != 0:
        detail = (completed.stderr or "").strip().splitlines()
        reason = detail[0] if detail else f"exit code {completed.returncode}"
        return None, f"-ver failed ({reason})", None
    reported = (completed.stdout or "").strip()
    notice = (completed.stderr or "").strip() or None
    if not reported:
        return None, "-ver printed nothing", notice
    return reported, None, notice


def _build_exiftool_info(executable: str, source: ExifToolSource) -> ExifToolInfo:
    """Run ``exiftool -ver`` on one candidate and build its ExifToolInfo."""
    reported, error, notice = _query_exiftool_version(executable)
    parsed = parse_exiftool_version(reported)
    if parsed is None and error is None:
        error = f"-ver printed '{reported}', which is not a version number"
    # A stale Image::ExifTool library shadowing the script prints a "Library
    # version is X.YY" warning - on stdout in some builds, stderr in others -
    # rather than failing.  The library is what parses MakerNotes, so its
    # version, not the script's, is the real capability floor.
    combined_output = f"{reported or ''}\n{notice or ''}"
    library_tuple = parse_exiftool_library_version(combined_output)
    library_text = (
        format_exiftool_version(library_tuple) if library_tuple is not None else None
    )
    # Keep the canonical "X.YY" as the stored version so a warning ExifTool
    # appended to its own stdout is not carried around (or shown twice).
    version_text = format_exiftool_version(parsed) if parsed is not None else reported
    return ExifToolInfo(
        executable, version_text, parsed, source, error, library_text, library_tuple
    )


def _best_exiftool_info(infos: list[ExifToolInfo]) -> ExifToolInfo:
    """Pick the most capable candidate; when none work, explain the first one.

    "Most capable" is the effective OM SYSTEM version, so a newer install
    (say, a fresh Homebrew ExifTool) beats an older one found earlier (an
    ancient one left on PATH from years ago) - but any working ExifTool beats
    a broken one regardless of where it was found.
    """
    working = [(index, info) for index, info in enumerate(infos) if info.available]
    if not working:
        return infos[0]
    _, best = max(
        working,
        key=lambda pair: (pair[1].effective_om_system_version or (0, 0), -pair[0]),
    )
    return best


def _discover_exiftool() -> ExifToolInfo:
    """Locate ExifTool and ask it, once, what version it is."""
    override = (os.environ.get("STACKCOPY_EXIFTOOL") or "").strip()
    if override:
        executable = shutil.which(override) or (
            override if os.path.isfile(override) else None
        )
        if executable is None:
            return ExifToolInfo(
                None,
                None,
                None,
                ExifToolSource.OVERRIDE,
                f"STACKCOPY_EXIFTOOL points at '{override}', which is not an "
                "executable",
            )
        return _build_exiftool_info(executable, ExifToolSource.OVERRIDE)

    # A packaged build prefers the ExifTool it shipped with, which is a
    # known-good version, over whatever happens to be on PATH.
    bundled = _bundled_exiftool_path()
    if bundled is not None:
        return _build_exiftool_info(bundled, ExifToolSource.BUNDLED)

    candidates = _candidate_exiftool_executables()
    if not candidates:
        return ExifToolInfo(None, None, None, ExifToolSource.NONE)
    infos = [_build_exiftool_info(path, ExifToolSource.PATH) for path in candidates]
    return _best_exiftool_info(infos)


# Resolved on first use and reused for the rest of the process: ExifTool is
# asked for its version exactly once per run, never per file or per batch.
_exiftool_info: ExifToolInfo | None = None


def exiftool_info() -> ExifToolInfo:
    """The shared ExifTool answer for this process."""
    global _exiftool_info
    if _exiftool_info is None:
        _exiftool_info = _discover_exiftool()
    return _exiftool_info


def reset_exiftool_info() -> None:
    """Forget the cached answer (tests, and a GUI re-check)."""
    global _exiftool_info
    _exiftool_info = None


def exiftool_status_lines(info: ExifToolInfo | None = None) -> list[str]:
    """The human explanation of what ExifTool is or is not doing for this run.

    The wording leads with what actually gets worse without a suitable
    ExifTool - stacks whose ORF files are not present alongside them - because
    that is the failure a photographer would otherwise not understand.
    """
    if info is None:
        info = exiftool_info()
    status = info.status
    version_label = exiftool_version_label(info)
    if status is ExifToolStatus.OM_SYSTEM_SUPPORTED:
        where = " (bundled)" if info.is_bundled else ""
        return [f"ExifTool {version_label}{where} - OM System stack metadata enabled"]
    if status is ExifToolStatus.TOO_OLD:
        return [
            f"ExifTool {version_label} is too old for OM System MakerNotes.",
            "Using fallback detection; stacks without matching ORF files may "
            "be missed. Update ExifTool "
            f"({EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION_TEXT} or newer, "
            f"{EXIFTOOL_RECOMMENDED_VERSION_TEXT} recommended).",
        ]
    if status is ExifToolStatus.UNUSABLE:
        where = f" at '{display_path(info.executable)}'" if info.executable else ""
        return [
            f"ExifTool{where} could not be used: {info.error}.",
            "Using fallback stack detection; stacks may be missed if their ORF "
            "files are absent.",
        ]
    return [
        "ExifTool not found - using fallback stack detection.",
        "Stacks may be missed if their ORF files are absent.",
        f"Install ExifTool {EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION_TEXT} or newer "
        "for OM System camera metadata.",
    ]


_exiftool_status_reported = False


def report_exiftool_status(info: ExifToolInfo | None = None) -> None:
    """Say once, at the start of a run that uses it, what ExifTool can do.

    Only called when stack detection is actually on: with
    --no-stack-detection ExifTool is irrelevant to the run and nagging about
    it would be noise.
    """
    global _exiftool_status_reported
    if _exiftool_status_reported:
        return
    _exiftool_status_reported = True
    for line in exiftool_status_lines(info):
        print(line)


def exiftool_plan_status(info: ExifToolInfo | None = None) -> dict[str, Any]:
    """The machine-readable ExifTool status for --plan-json.

    The GUI reads this instead of parsing human sentences out of stderr.
    """
    if info is None:
        info = exiftool_info()
    return {
        "exiftool_status": info.status.value,
        "exiftool_version": info.version,
        "exiftool_version_label": exiftool_version_label(info),
        "exiftool_library_version": info.library_version,
        "exiftool_source": info.source.value,
        "exiftool_supports_om_system": info.supports_om_system_makernotes,
        "exiftool_minimum_version": EXIFTOOL_MINIMUM_OM_SYSTEM_VERSION_TEXT,
        "exiftool_recommended_version": EXIFTOOL_RECOMMENDED_VERSION_TEXT,
        "exiftool_download_url": EXIFTOOL_DOWNLOAD_URL,
    }


def parse_stacked_image_value(value: Any) -> StackMetadata:
    """Interpret ExifTool's Olympus StackedImage value conservatively."""
    raw_value = None if value is None else str(value)
    numbers: list[int] | None = None
    if isinstance(value, (list, tuple)) and len(value) == 2:
        try:
            numbers = [int(value[0]), int(value[1])]
        except (TypeError, ValueError):
            numbers = None
    elif isinstance(value, str):
        match = re.fullmatch(r"\s*(\d+)\s+(\d+)\s*", value)
        if match:
            numbers = [int(match.group(1)), int(match.group(2))]
        else:
            focus_match = re.fullmatch(
                r"\s*Focus-stacked\s*\(\s*(\d+)\s+images?\s*\)\s*",
                value,
                flags=re.IGNORECASE,
            )
            if focus_match:
                count = int(focus_match.group(1))
                if count > 0:
                    return StackMetadata(
                        StackMetadataState.FOCUS_STACK, count, raw_value
                    )
            if value.strip().casefold() == "no":
                return StackMetadata(
                    StackMetadataState.NOT_FOCUS_STACK, None, raw_value
                )

    if numbers is None:
        return StackMetadata(StackMetadataState.UNKNOWN, None, raw_value)
    mode, count = numbers
    if mode == 9 and count > 0:
        return StackMetadata(StackMetadataState.FOCUS_STACK, count, raw_value)
    known_non_focus_modes = {1, 3, 4, 5, 6, 8, 11, 13}
    if (mode, count) == (0, 0) or mode in known_non_focus_modes:
        return StackMetadata(StackMetadataState.NOT_FOCUS_STACK, None, raw_value)
    # Preserve fallback behavior for future/unrecognized numeric modes.
    return StackMetadata(StackMetadataState.UNKNOWN, None, raw_value)


# ExifTool spends ~15 ms of Perl CPU time per JPEG, so a full card is CPU
# bound in a single process.  Batches therefore run in parallel, sized so each
# worker gets several of them (smoother progress, better load balancing) while
# still amortizing ExifTool's start-up cost.
EXIFTOOL_BATCH_MAX_FILES = 250
EXIFTOOL_BATCH_MIN_FILES = 25
EXIFTOOL_MAX_WORKERS = 8

# When set, STACKCOPY_METADATA_CACHE names a JSON file that remembers the
# StackedImage answer for each JPEG, keyed by path, size and mtime.  The GUI
# sets it so the run started by "Move files" reuses what its preview scan
# already read instead of asking ExifTool about every JPEG a second time.
METADATA_CACHE_ENV = "STACKCOPY_METADATA_CACHE"
METADATA_CACHE_VERSION = 1


def _metadata_file_identity(path: str) -> list[int] | None:
    try:
        stat_result = os.stat(path)
    except OSError:
        return None
    return [stat_result.st_size, stat_result.st_mtime_ns]


def _metadata_cache_exiftool_key(info: "ExifToolInfo") -> str:
    # A different ExifTool may read tags the cached one could not (an upgrade
    # past 12.41 learns OM SYSTEM MakerNotes), so its answers are not reused.
    return f"{info.executable}|{info.version}|{info.library_version}"


def _load_metadata_cache(cache_path: str, exiftool_key: str) -> dict[str, Any]:
    try:
        with open(cache_path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return {}
    if (
        not isinstance(payload, dict)
        or payload.get("version") != METADATA_CACHE_VERSION
        or payload.get("exiftool") != exiftool_key
        or not isinstance(payload.get("files"), dict)
    ):
        return {}
    return payload["files"]


def _save_metadata_cache(
    cache_path: str, exiftool_key: str, entries: dict[str, Any]
) -> None:
    """Replace the cache atomically; a cache that cannot be written is skipped."""
    payload = {
        "version": METADATA_CACHE_VERSION,
        "exiftool": exiftool_key,
        "files": entries,
    }
    temp_path = f"{cache_path}.{os.getpid()}.tmp"
    try:
        os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
        with open(temp_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
        os.replace(temp_path, cache_path)
    except (OSError, TypeError, ValueError):
        try:
            os.remove(temp_path)
        except OSError:
            pass


def _exiftool_batches(paths: list[str], workers: int) -> list[list[str]]:
    per_batch = -(-len(paths) // (workers * 4)) if paths else 0
    limit = max(EXIFTOOL_BATCH_MIN_FILES, min(EXIFTOOL_BATCH_MAX_FILES, per_batch))
    # Stay comfortably below Windows' command-line limit while avoiding the
    # pathological one-process-per-JPEG pattern.
    batches: list[list[str]] = []
    batch: list[str] = []
    batch_characters = 0
    for path in paths:
        path_characters = len(path) + 3
        if batch and (len(batch) >= limit or batch_characters + path_characters > 24000):
            batches.append(batch)
            batch = []
            batch_characters = 0
        batch.append(path)
        batch_characters += path_characters
    if batch:
        batches.append(batch)
    return batches


def read_stacked_image_metadata(jpeg_paths: list[str]) -> dict[str, StackMetadata]:
    """Read Olympus StackedImage MakerNotes in parallel, bounded ExifTool batches.

    ExifTool is optional.  Missing executables, unsupported MakerNotes, absent
    tags, malformed output, and subprocess failures all produce UNKNOWN by
    omission so callers retain the heuristic fallback.

    An ExifTool older than 12.41 is still worth running: it reads Olympus
    MakerNotes correctly and only the newer OM SYSTEM signature is beyond it,
    so it is asked anyway and simply returns no tag for OM-1 files.  A stale
    ``Image::ExifTool`` library is treated as a real ExifTool of that older
    version - same reasoning, same behaviour.  What the capability check
    changes is what the user is told, not whether ExifTool runs.
    """
    results = {path: StackMetadata(StackMetadataState.UNKNOWN) for path in jpeg_paths}
    info = exiftool_info()
    exiftool = info.executable if info.available else None
    if not exiftool or not jpeg_paths:
        return results

    def cache_key(path: str) -> str:
        return os.path.normcase(os.path.abspath(path))

    normalized_to_path = {cache_key(path): path for path in jpeg_paths}

    # Answers that are still valid for an unchanged file need no ExifTool run.
    # Only answers ExifTool actually gave are cached; files it failed on are
    # asked again next time.
    cache_path = (os.environ.get(METADATA_CACHE_ENV) or "").strip() or None
    exiftool_key = _metadata_cache_exiftool_key(info)
    cached = _load_metadata_cache(cache_path, exiftool_key) if cache_path else {}
    identities: dict[str, list[int] | None] = {}
    fresh_cache: dict[str, Any] = {}
    to_read: list[str] = []
    for path in jpeg_paths:
        key = cache_key(path)
        identity = _metadata_file_identity(path) if cache_path else None
        identities[path] = identity
        entry = cached.get(key)
        if (
            identity is not None
            and isinstance(entry, dict)
            and entry.get("identity") == identity
        ):
            fresh_cache[key] = entry
            if "tag" in entry:
                results[path] = parse_stacked_image_value(entry["tag"])
        else:
            to_read.append(path)

    done = len(jpeg_paths) - len(to_read)
    total = len(jpeg_paths)
    _emit_progress(phase="metadata", done=done, total=total)

    workers = max(1, min(EXIFTOOL_MAX_WORKERS, os.cpu_count() or 1))
    batches = _exiftool_batches(to_read, workers)

    # Reasons this invocation could not read every file, reported once at the
    # end rather than per batch or per file.  Absence of the tag on a healthy
    # file is normal and never lands here.
    degraded_reasons: list[str] = []
    degraded_files = 0

    def note_degraded(reason: str, file_count: int) -> None:
        nonlocal degraded_files
        if reason not in degraded_reasons:
            degraded_reasons.append(reason)
        degraded_files += file_count

    def run_batch(batch: list[str]):
        return subprocess.run(
            [
                exiftool,
                "-json",
                "-n",
                "-Olympus:StackedImage",
                *batch,
            ],
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            encoding="utf-8",
            errors="replace",
            timeout=120,
        )

    def absorb_batch(batch: list[str], completed) -> None:
        # A nonzero exit usually means *one* file in the batch failed, while
        # valid JSON was still emitted for the rest.  Discarding the whole
        # batch would drop hundreds of good results, so parse regardless and
        # let per-entry errors decide which files stay UNKNOWN.
        try:
            payload = json.loads(completed.stdout)
        except (json.JSONDecodeError, TypeError, ValueError):
            payload = None
        if not isinstance(payload, list):
            note_degraded("ExifTool output could not be parsed", len(batch))
            return
        reported_paths: set[str] = set()

        for item in payload:
            if not isinstance(item, dict):
                continue
            source_file = item.get("SourceFile")
            if not isinstance(source_file, str):
                continue
            original_path = normalized_to_path.get(cache_key(source_file))
            if original_path is None:
                continue
            reported_paths.add(original_path)
            if item.get("Error"):
                # This one file is unreadable; it stays UNKNOWN so the
                # heuristic still gets its chance.
                note_degraded("ExifTool reported an error for some files", 1)
                continue
            # -G options may qualify keys, so accept a final component match.
            tag_value = None
            tag_found = False
            for key, candidate_value in item.items():
                if key.rsplit(":", 1)[-1] == "StackedImage":
                    tag_value = candidate_value
                    tag_found = True
                    break
            if tag_found:
                results[original_path] = parse_stacked_image_value(tag_value)
            identity = identities.get(original_path)
            if identity is not None:
                entry: dict[str, Any] = {"identity": identity}
                if tag_found:
                    entry["tag"] = tag_value
                fresh_cache[cache_key(original_path)] = entry

        # Files ExifTool never reported on at all lost their chance at
        # metadata; absence of the tag on a reported file has not.  This is
        # checked whatever the exit status: ExifTool can exit 0 and still name
        # a file differently from how it was asked (on Windows a non-ASCII
        # folder name comes back with '?' in it), and that file must not lose
        # its metadata silently.
        unreported = sum(1 for path in batch if path not in reported_paths)
        if unreported:
            note_degraded(
                "ExifTool reported an error for some files"
                if completed.returncode != 0
                else "ExifTool did not report on some files",
                unreported,
            )

    if batches:
        with ThreadPoolExecutor(max_workers=min(workers, len(batches))) as pool:
            futures = {pool.submit(run_batch, batch): batch for batch in batches}
            for future in as_completed(futures):
                batch = futures[future]
                try:
                    completed = future.result()
                except subprocess.TimeoutExpired:
                    note_degraded("a batch timed out", len(batch))
                except (OSError, subprocess.SubprocessError):
                    note_degraded("ExifTool could not be run", len(batch))
                else:
                    absorb_batch(batch, completed)
                done += len(batch)
                _emit_progress(phase="metadata", done=done, total=total)

    if cache_path and to_read:
        _save_metadata_cache(cache_path, exiftool_key, fresh_cache)

    if degraded_files:
        detail = "; ".join(degraded_reasons) if degraded_reasons else "some files"
        print(
            f"Warning: camera stack metadata could not be read for "
            f"{degraded_files} file(s) ({detail}). Those files fall back to "
            "heuristic stack detection."
        )

    return results


def main():
    """Main program entry point."""
    _use_utf8_output_for_gui()
    # Set up argument parser
    parser = argparse.ArgumentParser(
        description=(
            f"Stackcopy {STACKCOPY_VERSION} - process JPG files without "
            "corresponding raw files"
        )
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"Stackcopy {STACKCOPY_VERSION}",
    )

    # Create a mutually exclusive group for the three operation modes
    mode_group = parser.add_mutually_exclusive_group()

    # Copy mode - requires source and destination
    mode_group.add_argument(
        "--copy",
        nargs=2,
        metavar=("SRC_DIR", "DEST_DIR"),
        help="Copy JPG files without matching raw files from source to destination. Can be used with --prefix.",
    )

    # Rename mode - optional directory argument (renames files in-place)
    mode_group.add_argument(
        "--rename",
        "-r",
        nargs="?",
        const=os.getcwd(),
        metavar="DIR",
        help="Rename JPG files without matching raw files in-place by adding ' stacked' (defaults to current directory)",
    )

    # Stack copy mode - optional directory argument (copies to 'stacked' subdirectory)
    mode_group.add_argument(
        "--stackcopy",
        nargs="?",
        const=os.getcwd(),
        metavar="DIR",
        help="Copy JPG files without matching raw files to a 'stacked' subdirectory with ' stacked' added to filenames",
    )

    # Lightroom mode - optional directory argument
    mode_group.add_argument(
        "--lightroom",
        nargs="?",
        const=os.getcwd(),
        metavar="DIR",
        help="Move stack input files (JPG, RAW, and ORI) to a dated directory structure and rename the stacked JPG in place.",
    )

    # Lightroom import mode - optional directory argument
    mode_group.add_argument(
        "--lightroomimport",
        nargs="?",
        const=os.getcwd(),
        metavar="DIR",
        help=(
            "Same as --lightroom, but scans recursively and moves remaining photos and videos to a dated directory structure "
            f"under the user's Pictures directory (default: {os.path.join(_default_pictures_dir(), 'Lightroom')}/YEAR/DATE/). "
            "The destination can be overridden via the STACKCOPY_LIGHTROOM_IMPORT_DIR environment variable."
        ),
    )

    # Add date filtering options
    date_group = parser.add_argument_group("Date Filtering (optional)")
    date_group.add_argument(
        "--today",
        action="store_true",
        help="Only process media whose file modification date is today.",
    )
    date_group.add_argument(
        "--yesterday",
        action="store_true",
        help="Only process media whose file modification date is yesterday.",
    )
    date_group.add_argument(
        "--date",
        metavar="YYYY-MM-DD",
        help="Only process media with the specified file modification date.",
    )

    # Add prefix option
    parser.add_argument(
        "--prefix",
        metavar="PREFIX",
        help=(
            "Add custom text before ' stacked' in output filenames for --copy, "
            "--rename, --stackcopy, --lightroom, and --lightroomimport."
        ),
    )

    # Add dry-run option
    parser.add_argument(
        "--dry",
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help="Show what would happen without making any actual changes",
    )

    # Add verbose flag
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Show detailed information about processed files",
    )

    # Add overwrite protection option
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing files without prompting",
    )

    # Add debug flag for stack detection
    parser.add_argument(
        "--debug-stacks",
        "--debugstacks",
        dest="debug_stacks",
        action="store_true",
        help="Enable detailed diagnostic output for stack detection",
    )

    parser.add_argument(
        "--no-stack-detection",
        action="store_true",
        help="Skip automatic stack detection in --lightroom and --lightroomimport.",
    )

    parser.add_argument(
        "-i",
        "--interactive",
        action="store_true",
        help="Show a summary and ask for confirmation before moving files (--lightroomimport only)",
    )

    parser.add_argument(
        "--leave-on-card",
        action="store_true",
        help="Copy files during --lightroomimport instead of moving them, leaving source files on the card.",
    )

    parser.add_argument(
        "--plan-json",
        action="store_true",
        help=(
            "Scan and plan --lightroomimport without changing files, then emit "
            "one machine-readable JSON object."
        ),
    )

    parser.add_argument(
        "-j",
        "--jobs",
        type=int,
        default=1,
        metavar="N",
        help=(
            "Parallel workers for --copy/--stackcopy (default: 1). "
            "--lightroom auto-selects up to 4; --lightroomimport is sequential. "
            "Values are capped at 2x CPU count."
        ),
    )

    # Parse arguments
    # --- 0. Execution Tracking & Summary Statistics ---
    processed_count = 0
    skipped_count = 0
    failed_count = 0
    primary_failure_count = 0
    recovered_count = 0
    moved_input_count = 0
    moved_output_count = 0
    moved_stack_groups: set[str] = set()
    stack_group_of_stem: dict[str, str] = {}
    stack_outputs_seen = 0
    remaining_moved_count = 0
    inputs_not_all_raw_backed_skipped = 0
    total_bytes_moved = 0
    exec_start_time = None
    exec_elapsed_time = 0
    partial_failures_found = False
    execution_results: dict[str, dict] = {}
    interrupted = False
    interrupted_remaining = 0
    # Stack-output candidates --lightroom did not finish processing (the one
    # interrupted mid-rename plus those never reached).  Reported separately
    # because only some candidates become real operations.
    unprocessed_output_candidates = 0
    name_exhausted_count = 0
    ambiguous_file_count = 0
    # Destructive and degraded outcomes, tracked separately from ordinary
    # successes so the summary can never round them away.
    forced_overwrite_paths.clear()
    source_remains_paths.clear()
    global _exiftool_status_reported
    _exiftool_status_reported = False
    recovered_source_remains_count = 0
    recovery_dest_dirs: set[str] = set()
    # Legacy --lightroom input moves whose destination was written but whose
    # source could not be removed.  Tracked separately so they are never
    # counted as moved.
    lightroom_source_remains_count = 0

    args = parser.parse_args()

    # Say which Stackcopy this is without being asked.  On stderr, because
    # stdout has to stay usable for pipes and is exactly one JSON object under
    # --plan-json; --version still works and exits during parse_args() above,
    # so it never prints twice.
    print(f"Stackcopy {STACKCOPY_VERSION}", file=sys.stderr)

    # A plan request reuses the real planner with dry-run filesystem semantics.
    # Route incidental diagnostics to stderr so stdout remains exactly one JSON
    # object for callers. The original stream is restored when the payload is
    # emitted below.
    plan_json_stdout = None
    if args.plan_json:
        if args.lightroomimport is None:
            parser.error("--plan-json can only be used with --lightroomimport.")
        args.dry_run = True
        plan_json_stdout = sys.stdout
        sys.stdout = sys.stderr

    if args.debug_stacks:
        print(f"Running Stackcopy from: {os.path.abspath(__file__)}")

    if args.jobs < 1:
        parser.error("--jobs must be at least 1.")

    # Clamp number of jobs to a reasonable limit
    cpu_count = os.cpu_count() or 1
    if args.jobs > cpu_count * 2:
        if args.verbose:
            print(
                f"Warning: --jobs reduced from {args.jobs} to {cpu_count * 2} (2x CPU cores) to avoid resource exhaustion."
            )
        args.jobs = cpu_count * 2

    if args.lightroom and not args.dry_run and args.jobs == 1:
        # When the effective count is still one, pick something sensible.
        # 4 workers max, but don't exceed 2x CPU cores
        auto_jobs = min(4, cpu_count * 2)
        if args.verbose:
            print(f"Auto-selecting {auto_jobs} worker jobs for Lightroom mode.")
        args.jobs = auto_jobs

    # lightroomimport always runs sequentially so files move in oldest-first order
    if args.lightroomimport is not None:
        args.jobs = 1

    created_dirs = set()

    prefix_error = prefix_validation_error(args.prefix)
    if prefix_error:
        print(f"Error: {prefix_error}")
        sys.exit(1)

    # Determine the target date for filtering
    target_date = None
    if args.today:
        target_date = date.today()
    elif args.yesterday:
        target_date = date.today() - timedelta(days=1)
    elif args.date:
        try:
            target_date = datetime.strptime(args.date, "%Y-%m-%d").date()
        except ValueError:
            print(
                f"Error: Date format for --date must be YYYY-MM-DD. You provided '{args.date}'."
            )
            sys.exit(1)

    # If no operation mode is specified, show help and exit
    if (
        not args.copy
        and args.rename is None
        and args.stackcopy is None
        and args.lightroom is None
        and args.lightroomimport is None
    ):
        parser.print_help()
        sys.exit(1)

    if args.leave_on_card and args.lightroomimport is None:
        parser.error("--leave-on-card can only be used with --lightroomimport.")

    if (
        args.no_stack_detection
        and args.lightroom is None
        and args.lightroomimport is None
    ):
        parser.error(
            "--no-stack-detection can only be used with --lightroom or --lightroomimport."
        )

    # Say what ExifTool can do before the scan starts, so the answer arrives
    # before the waiting does.  Only for runs that actually consult it:
    # --no-stack-detection makes ExifTool irrelevant, and being nagged about
    # an irrelevant dependency is how people learn to ignore warnings.
    if (
        args.lightroom is not None or args.lightroomimport is not None
    ) and not args.no_stack_detection:
        report_exiftool_status()

    # Determine operation mode and set directories
    if args.copy:
        operation_mode = "copy"
        src_dir = normalize_path(args.copy[0])
        dest_dir = normalize_path(args.copy[1])

        # Verify that the source directory exists
        if not os.path.isdir(src_dir):
            print(
                f"Error: Source directory '{src_dir}' does not exist or is not a directory."
            )
            sys.exit(1)

        # Check if source and destination are the same
        if paths_are_same(src_dir, dest_dir):
            print("Error: Source and destination directories cannot be the same.")
            sys.exit(1)

        # Ensure the destination directory exists, create if necessary (but not in dry run)
        try:
            ensure_directory_once(dest_dir, created_dirs, args.dry_run)
        except OSError as e:
            print(f"Error creating destination directory '{dest_dir}': {e}")
            sys.exit(1)
    elif args.rename is not None:  # --rename mode
        operation_mode = "rename"
        work_dir = normalize_path(args.rename)

        # Verify that the specified directory exists
        if not os.path.isdir(work_dir):
            print(
                f"Error: Directory '{work_dir}' does not exist or is not a directory."
            )
            sys.exit(1)

        # For rename mode, source and working directory are the same
        src_dir = work_dir
        dest_dir = work_dir  # We're renaming in-place
    elif (
        args.lightroom is not None or args.lightroomimport is not None
    ):  # --lightroom mode
        operation_mode = (
            "lightroom" if args.lightroom is not None else "lightroomimport"
        )
        work_dir = normalize_path(
            args.lightroom if args.lightroom is not None else args.lightroomimport
        )

        # Verify that the specified directory exists
        if not os.path.isdir(work_dir):
            print(
                f"Error: Directory '{work_dir}' does not exist or is not a directory."
            )
            sys.exit(1)

        # For lightroom mode, source and working directory are the same
        src_dir = work_dir
        dest_dir = work_dir  # We're renaming in-place

        # Importing *out of* a destination tree would re-sort files Stackcopy
        # has already filed, renaming and re-dating them.  The recursive scan
        # already refuses to descend into its own destinations; this is the
        # inverse case, and it has to be caught before anything is scanned or
        # moved.  Real paths are compared so a symlink or an alternative
        # spelling cannot slip past.
        if operation_mode == "lightroomimport":
            import_destination_error = lightroom_import_source_conflict(
                src_dir, _lightroom_import_base_dir(), STACK_INPUT_DIR
            )
            if import_destination_error:
                print(import_destination_error)
                sys.exit(1)

        # Lightroom Import creates dated destinations during execution so a
        # per-operation mkdir failure can be reported without losing its plan
        # and final summary.  Lightroom's legacy flow still needs its base now.
        if operation_mode == "lightroom":
            try:
                ensure_directory_once(STACK_INPUT_DIR, created_dirs, args.dry_run)
            except OSError as e:
                print(f"Error creating stack input directory '{STACK_INPUT_DIR}': {e}")
                sys.exit(1)
    else:  # --stackcopy mode
        operation_mode = "stackcopy"
        work_dir = normalize_path(args.stackcopy)

        # Verify that the specified directory exists
        if not os.path.isdir(work_dir):
            print(
                f"Error: Directory '{work_dir}' does not exist or is not a directory."
            )
            sys.exit(1)

        # For stackcopy mode, source is the working directory
        src_dir = work_dir
        # Create a 'stacked' subdirectory for the copies
        dest_dir = os.path.join(work_dir, "stacked")
        try:
            ensure_directory_once(dest_dir, created_dirs, args.dry_run)
        except OSError as e:
            print(f"Error creating stacked directory '{dest_dir}': {e}")
            sys.exit(1)

    # WSL performance warning - fires once if any involved path crosses the 9P bridge
    wsl_check_paths = [src_dir, dest_dir]
    if operation_mode in ("lightroom", "lightroomimport"):
        wsl_check_paths.append(STACK_INPUT_DIR)
        if operation_mode == "lightroomimport":
            # For lightroomimport, also check the base import directory
            wsl_check_paths.append(_lightroom_import_base_dir())

    _warn_wsl_performance(wsl_check_paths, operation_mode)

    # Define a list of common media extensions
    RAW_EXTENSIONS = {
        ".orf",
        ".cr2",
        ".nef",
        ".arw",
        ".dng",
        ".pef",
        ".rw2",
        ".raf",
        ".raw",
        ".sr2",
    }
    ORI_EXTENSIONS = {".ori"}
    JPG_EXTENSIONS = {".jpg", ".jpeg"}
    VIDEO_EXTENSIONS = {
        ".mov",
        ".mp4",
        ".m4v",
        ".avi",
        ".mts",
        ".m2ts",
        ".mpg",
        ".mpeg",
        ".wmv",
    }
    REMAINING_FILE_TYPES = ("jpg", "raw", "ori", "video")
    FILE_TYPE_LABELS = {
        "raw": "RAW",
        "ori": "ORI",
        "jpg": "JPG",
        "video": "video",
    }

    # --- 1. Scan directory and build file database ---
    # file_db stores metadata for each unique file stem found in the source directory.
    # Structure:
    # {
    #   "filename_stem": {
    #     "files": {
    #       "raw": {"path": "...", "mtime": datetime_obj, "date": date_obj},
    #       "jpg": {"path": "...", "mtime": datetime_obj, "date": date_obj},
    #       "video": {"path": "...", "mtime": datetime_obj, "date": date_obj}
    #     },
    #     "has_raw": bool,   # ordinary RAW only (ORF/CR2/NEF/ARW/...)
    #     "has_ori": bool,   # Olympus/OM .ORI companion (never sets has_raw)
    #     "has_jpg": bool,
    #     "has_video": bool,
    #     "numeric": {
    #       "prefix": "alpha_prefix",
    #       "num": int_sequence_number,
    #       "width": digit_width
    #     }
    #   },
    #   ...
    # }
    if operation_mode == "lightroomimport":
        _emit_progress(phase="scan", done=0, total=0)
    scan_recursively = operation_mode == "lightroomimport"
    scan_exclude_dirs = ()
    if scan_recursively:
        # Don't descend into our own destination dirs when they live under
        # src_dir (e.g. running with no argument from ~/Pictures), which would
        # otherwise re-import already-sorted files on every run.
        scan_exclude_dirs = tuple(
            os.path.realpath(p) for p in (_lightroom_import_base_dir(), STACK_INPUT_DIR)
        )
    file_db = {}
    record_key_by_stem: dict[tuple[str, str], str] = {}
    unrecognized_extensions: dict[str, int] = defaultdict(int)
    other_source_files: list[dict[str, Any]] = []
    scanned_source_subdirs: set[str] = set()
    try:
        for entry in iter_source_file_entries(
            src_dir, recursive=scan_recursively, exclude_dirs=scan_exclude_dirs
        ):
            stem, ext = os.path.splitext(entry.name)
            ext_lower = ext.lower()
            appledouble = is_appledouble_file(entry.name)
            if appledouble:
                # Metadata only, whatever its extension says; left on the card.
                scanned_file_type = None
            elif ext_lower in RAW_EXTENSIONS:
                scanned_file_type = "raw"
            elif ext_lower in ORI_EXTENSIONS:
                scanned_file_type = "ori"
            elif ext_lower in JPG_EXTENSIONS:
                scanned_file_type = "jpg"
            elif ext_lower in VIDEO_EXTENSIONS:
                scanned_file_type = "video"
            else:
                scanned_file_type = None
            if scanned_file_type is None:
                if appledouble:
                    extension_label = APPLEDOUBLE_LABEL
                else:
                    extension_label = ext.upper() if ext else "(no extension)"
                unrecognized_extensions[extension_label] += 1
                try:
                    other_size = entry.stat(follow_symlinks=False).st_size
                    other_size_known = True
                except OSError:
                    # The size can't be read.  Fail closed: treat the file as
                    # data worth preserving rather than tiny/disposable.
                    other_size = 0
                    other_size_known = False
                other_source_files.append(
                    {
                        "name": entry.name,
                        "reldir": os.path.relpath(
                            os.path.dirname(entry.path), src_dir
                        ),
                        "ext": ext_lower,
                        "label": extension_label,
                        "size": other_size,
                        "kind": (
                            # Card housekeeping whatever its size: it is
                            # only meaningful beside the file it describes.
                            "trivial"
                            if appledouble
                            else classify_other_source_file(
                                entry.name, ext_lower, other_size
                            )
                            if other_size_known
                            else "data"
                        ),
                    }
                )
                continue

            relative_dir = os.path.relpath(os.path.dirname(entry.path), src_dir)
            if relative_dir != ".":
                scanned_source_subdirs.add(relative_dir)
            # Stems pair case-insensitively, so IMG_1234.JPG and img_1234.orf
            # are one photo.  The first spelling seen names the record (it
            # appears in messages and sorting); every file keeps its own
            # basename for its destination.  Two files of one type that differ
            # only in case (P1.JPG + p1.jpg on a case-sensitive disk) become
            # an ambiguous stem below and are left in place.  Folders are not
            # folded: on a case-sensitive disk they really are different.
            stem_lookup = (relative_dir, stem.casefold())
            record_key = record_key_by_stem.get(stem_lookup)
            if record_key is None:
                record_key = (
                    stem
                    if not scan_recursively or relative_dir == "."
                    else os.path.join(relative_dir, stem)
                )
                record_key_by_stem[stem_lookup] = record_key

            record = file_db.setdefault(
                record_key,
                {
                    "files": {},
                    "has_raw": False,
                    "has_ori": False,
                    "has_jpg": False,
                    "has_video": False,
                    "relative_dir": relative_dir,
                },
            )
            file_meta = {
                "path": entry.path,
                "basename": entry.name,
                "entry": entry,
                "mtime": None,
                "date": None,
            }  # Store entry object and basename

            if "numeric" not in record:
                numeric_match = NUMERIC_STEM_REGEX.fullmatch(stem)
                if numeric_match:
                    prefix, num_str = numeric_match.groups()
                    record["numeric"] = {
                        "prefix": prefix,
                        "num": int(num_str),
                        "width": len(num_str),
                    }

            # One stem holds at most one file of each logical type.  Two files
            # that map to the same type (P8081868.ORF + P8081868.DNG, or
            # X.JPG + X.JPEG) cannot both be represented, and silently keeping
            # one would leave the other on the card while the run still
            # reported success.  Record every physical file involved instead
            # and mark the stem unprocessable.
            existing = record["files"].get(scanned_file_type)
            if existing is not None:
                duplicates = record.setdefault("duplicate_types", {})
                paths = duplicates.setdefault(scanned_file_type, [existing["path"]])
                paths.append(entry.path)
                continue

            record["files"][scanned_file_type] = file_meta
            if scanned_file_type == "raw":
                record["has_raw"] = True
            elif scanned_file_type == "ori":
                # ORI is an Olympus/OM original companion (High Res Shot and
                # friends).  It is preserved as a first-class file and keeps its
                # own slot, but it is NOT ordinary RAW backing: only has_ori is
                # set, so files["raw"] and has_raw stay in sync.
                record["has_ori"] = True
            elif scanned_file_type == "jpg":
                record["has_jpg"] = True
            elif scanned_file_type == "video":
                record["has_video"] = True

    except OSError as e:
        print(f"Error scanning source directory '{src_dir}': {e}")
        sys.exit(1)

    if operation_mode == "lightroomimport":
        _emit_progress(
            phase="scanned",
            files=sum(len(record["files"]) for record in file_db.values()),
            other=len(other_source_files),
        )

    # --- 1a. Stems that cannot be represented unambiguously ---
    # These are excluded from metadata reads, stack detection and planning, and
    # every one of their files is left exactly where it is.  The run fails so
    # the ambiguity cannot be mistaken for a clean import.
    ambiguous_stems = {
        stem for stem, record in file_db.items() if record.get("duplicate_types")
    }
    if ambiguous_stems:
        for stem in sorted(ambiguous_stems):
            ambiguous_record = file_db[stem]
            duplicate_types = ambiguous_record["duplicate_types"]
            for file_type, paths in sorted(duplicate_types.items()):
                ambiguous_file_count += len(paths)
                print(
                    f"Error: multiple {FILE_TYPE_LABELS.get(file_type, file_type)} "
                    f"files share stem '{os.path.basename(stem)}':"
                )
                for path in paths:
                    # Relative to the scan root, so a card with several camera
                    # folders still says which one is affected.
                    print(f"  {os.path.relpath(path, src_dir)}")
            # The whole stem stays on the card, not just the duplicated type,
            # so every other recognized file belonging to it counts too - a
            # JPG + ORF + DNG stem leaves three files behind, not two.  The
            # first path of each duplicate list is the one still occupying
            # that type's slot in record["files"], so those slots are skipped
            # here rather than counted twice.
            ambiguous_file_count += sum(
                1
                for file_type in ambiguous_record["files"]
                if file_type not in duplicate_types
            )
            print("Leaving this stem untouched.")

    stack_metadata_by_path: dict[str, StackMetadata] = {}
    if (
        operation_mode in ("lightroomimport", "lightroom")
        and not args.no_stack_detection
    ):
        jpeg_paths = [
            record["files"]["jpg"]["path"]
            for stem, record in file_db.items()
            if stem not in ambiguous_stems
            and record.get("has_jpg")
            and record["files"].get("jpg")
        ]
        stack_metadata_by_path = read_stacked_image_metadata(jpeg_paths)

    known_relative_dirs_by_key = {
        _relative_dir_lookup_key(record.get("relative_dir", ".")): record.get(
            "relative_dir", "."
        )
        for record in file_db.values()
    }

    sequences_by_prefix = {}
    for stem, record in file_db.items():
        if stem in ambiguous_stems:
            # An ambiguous stem must not anchor or extend a stack sequence:
            # a gap that stops the backward walk is the safe outcome.
            continue
        numeric_info = record.get("numeric")
        if numeric_info and (has_raw_like_companion(record) or record.get("has_jpg")):
            # Prefixes compare case-insensitively, like the stems they come
            # from: p8080001.JPG paired with P8080001.ORF names its record
            # with whichever spelling was scanned first.
            sequence_key = (
                record.get("relative_dir", "."),
                numeric_info["prefix"].casefold(),
            )
            sequences_by_prefix.setdefault(sequence_key, []).append(
                (numeric_info["num"], stem)
            )
    for prefix in sequences_by_prefix:
        sequences_by_prefix[prefix].sort()

    def get_stack_sequence(output_record, prefix):
        """Build the numeric sequence a stack output may draw its inputs from.

        A stack can legitimately straddle two adjacent camera folders, but the
        previous folder must only ever *extend* the sequence past the folder
        boundary.  It must never supply a number that belongs inside the
        current folder's own range: if the current folder's copy of that frame
        was deleted, an unrelated older photo carrying the same number would
        otherwise be adopted as a stack component and filed away as one.

        The rule is therefore: borrow from the previous folder only when its
        numbers all sit strictly below the current folder's lowest number.  Any
        overlap means the camera's numbering reset or the folders interleave,
        and nothing is borrowed at all.

        A DCF counter rollover (...9999 in one folder, 0001 in the next) is
        deliberately not special-cased, because it cannot produce a usable
        sequence here anyway.  NUMERIC_STEM_REGEX puts the whole trailing digit
        run into the number, and an Olympus/OM stem is P + month + day + frame
        ("P8081868" parses as prefix "P", number 8081868), so a same-day
        rollover reads as 8089999 followed by 8080001 - a decrease, which this
        rule rejects - and a rollover across midnight reads as 8089999 followed
        by 8090001, which this rule already allows.  Either way scan_stack_inputs
        walks strictly by ``number - 1``, so no stack can span the boundary
        regardless of what is merged here.  Loosening the range rule would only
        widen the window for adopting an unrelated frame.
        """
        relative_dir = output_record.get("relative_dir", ".")
        prefix = prefix.casefold()
        current_sequence = list(sequences_by_prefix.get((relative_dir, prefix), ()))

        previous_dir = None
        if scan_recursively:
            previous_dir = previous_adjacent_camera_dir(
                relative_dir, known_relative_dirs_by_key
            )
        previous_sequence = (
            list(sequences_by_prefix.get((previous_dir, prefix), ()))
            if previous_dir
            else []
        )

        if not previous_sequence:
            return current_sequence, [relative_dir] if current_sequence else []
        if not current_sequence:
            # Nothing in this folder to extend across the boundary.
            return [], []

        current_min = min(num for num, _ in current_sequence)
        previous_max = max(num for num, _ in previous_sequence)
        if previous_max >= current_min:
            if args.debug_stacks:
                print(
                    f"  - Adjacent folder '{previous_dir}' overlaps this folder's "
                    f"numbering (previous max {previous_max} >= current min "
                    f"{current_min}); it will not be used for stack inputs."
                )
            return current_sequence, [relative_dir]

        # Disjoint and strictly lower: a real boundary crossing.  Numbers
        # cannot collide, so no de-duplication is needed.
        sequence = sorted(previous_sequence + current_sequence)
        return sequence, [previous_dir, relative_dir]

    def stack_detection_group_key(record):
        """Group files for stack detection by folder and numeric filename
        prefix, ignoring the prefix's case."""
        numeric_info = record.get("numeric")
        prefix = numeric_info["prefix"].casefold() if numeric_info else None
        return (record.get("relative_dir", "."), prefix)

    # Warnings name a group by a prefix as it is spelled on the card.
    stack_group_prefix_spelling = {}
    for record in file_db.values():
        numeric_info = record.get("numeric")
        if numeric_info:
            stack_group_prefix_spelling.setdefault(
                stack_detection_group_key(record), numeric_info["prefix"]
            )

    # Reliable stack detection needs RAW+JPG pairing; in groups (folder +
    # numeric filename prefix) that have JPGs but no RAW at all, disable it.
    # Only the Lightroom modes consume this, so skip the scan otherwise.
    jpg_only_stack_groups = set()
    metadata_positive_stack_groups = set()
    if operation_mode in ("lightroomimport", "lightroom"):
        groups_with_jpg = set()
        groups_with_raw = set()
        for stem, record in file_db.items():
            if stem in ambiguous_stems:
                continue
            has_jpg = record.get("has_jpg")
            # An .ORI companion still means the folder carries original files,
            # so it keeps the "JPG-only import" guard from firing spuriously.
            has_raw = has_raw_like_companion(record)
            if not (has_jpg or has_raw):
                continue
            group = stack_detection_group_key(record)
            if has_jpg:
                groups_with_jpg.add(group)
                jpg_record = record["files"].get("jpg")
                metadata = (
                    stack_metadata_by_path.get(jpg_record["path"])
                    if jpg_record
                    else None
                )
                if metadata and metadata.state == StackMetadataState.FOCUS_STACK:
                    metadata_positive_stack_groups.add(group)
            if has_raw:
                groups_with_raw.add(group)
        for group in groups_with_jpg - groups_with_raw:
            relative_dir, prefix = group
            previous_dir = (
                previous_adjacent_camera_dir(relative_dir, known_relative_dirs_by_key)
                if scan_recursively
                else None
            )
            if previous_dir and (previous_dir, prefix) in groups_with_raw:
                continue
            jpg_only_stack_groups.add(group)
    warned_jpg_only_stack_groups = set()

    def describe_stack_detection_group(group):
        relative_dir, prefix = group
        prefix = stack_group_prefix_spelling.get(group, prefix)
        folder = src_dir if relative_dir == "." else os.path.join(src_dir, relative_dir)
        if prefix is None:
            return display_path(folder)
        return f"{display_path(folder)} (filename prefix '{prefix}')"

    def warn_jpg_only_stack_group(group):
        if group in warned_jpg_only_stack_groups:
            return
        warned_jpg_only_stack_groups.add(group)
        print(
            f"Warning: JPG-only import detected in {describe_stack_detection_group(group)}: "
            "no RAW files were found, so Stackcopy cannot reliably distinguish "
            "in-camera stack outputs from normal JPGs or focus-bracketing bursts. "
            "Stack detection has been disabled for this folder. All JPGs will be "
            "imported normally. For automatic stack sorting, enable RAW+JPG in "
            "the camera."
        )

    warned_inputs_not_all_raw_backed_dirs = set()

    def describe_stack_detection_folder(record):
        relative_dir = record.get("relative_dir", ".")
        folder = src_dir if relative_dir == "." else os.path.join(src_dir, relative_dir)
        return display_path(folder)

    def warn_inputs_not_all_raw_backed(record, input_stems):
        relative_dir = record.get("relative_dir", ".")
        if relative_dir in warned_inputs_not_all_raw_backed_dirs:
            return
        raw_backed_count = sum(
            has_standard_raw(file_db[input_stem]) for input_stem in input_stems
        )
        if raw_backed_count == 0:
            # Only the folder-level advice is once-per-folder.  A mixed set
            # says nothing about RAW+JPG being off, so it must not consume
            # the warning a later all-JPG stack in the same folder needs.
            warned_inputs_not_all_raw_backed_dirs.add(relative_dir)
            print(
                "Stack detection skipped in "
                f"{describe_stack_detection_folder(record)}: none of the inferred "
                "input frames are RAW-backed. Enable RAW+JPG for automatic stack "
                "sorting."
            )
        elif args.debug_stacks:
            print(
                "Stack detection skipped: inferred inputs are a mixed set "
                f"({raw_backed_count} RAW-backed of {len(input_stems)})."
            )

    def inferred_inputs_are_raw_backed(input_stems):
        """Heuristic stacks require *ordinary* RAW backing on every input.

        ``.ORI`` companions are excluded on purpose: an ORI-only sequence must
        not become more likely to be classified as a focus stack.
        """
        return bool(input_stems) and all(
            has_standard_raw(file_db[input_stem]) for input_stem in input_stems
        )

    def stack_metadata_for_record(record) -> StackMetadata:
        jpg_record = record["files"].get("jpg")
        if not jpg_record:
            return StackMetadata(StackMetadataState.UNKNOWN)
        return stack_metadata_by_path.get(
            jpg_record["path"], StackMetadata(StackMetadataState.UNKNOWN)
        )

    def find_stack_output_candidates():
        """Return metadata-confirmed or heuristic stack-output candidates."""
        if args.no_stack_detection:
            if args.debug_stacks:
                print("Stack detection disabled by --no-stack-detection.")
            return set()

        stacked_outputs = set()
        for stem, data in file_db.items():
            if stem in ambiguous_stems:
                continue
            if not data.get("has_jpg"):
                continue

            jpg_record = data["files"].get("jpg")
            if not jpg_record:
                continue

            metadata = stack_metadata_for_record(data)
            if metadata.state == StackMetadataState.NOT_FOCUS_STACK:
                continue
            if target_date:
                file_date = get_file_date(jpg_record, args.verbose)
                if file_date is None:
                    # A confirmed but undatable output still has to reach the
                    # planner so its identifiable inputs can be held back with
                    # it. Heuristic candidates have no equally strong grouping
                    # evidence and retain the ordinary date-filter behavior.
                    if metadata.state == StackMetadataState.FOCUS_STACK:
                        stacked_outputs.add(stem)
                    continue
                if file_date != target_date:
                    continue
            if metadata.state == StackMetadataState.FOCUS_STACK:
                stacked_outputs.add(stem)
                continue

            # Unknown metadata retains the established JPG-without-RAW
            # heuristic, including its JPG-only group safety guard.  Any
            # RAW-like companion (RAW or ORI) disqualifies the JPG as an
            # unpaired in-camera output.
            if has_raw_like_companion(data):
                continue
            group = stack_detection_group_key(data)
            if group in jpg_only_stack_groups:
                # An interrupted import that already moved every RAW frame
                # leaves a folder that only *looks* JPG-only.  A strict match
                # in the stack-input folder proves those RAWs existed; a
                # genuinely JPG-only card has no such evidence.
                if operation_mode == "lightroomimport" and (
                    resumable_stack_output(data)
                ):
                    stacked_outputs.add(stem)
                    continue
                if group not in metadata_positive_stack_groups:
                    warn_jpg_only_stack_group(group)
                continue

            stacked_outputs.add(stem)
        return stacked_outputs

    def report_inputs_not_all_raw_backed(output_data, potential_inputs):
        nonlocal inputs_not_all_raw_backed_skipped
        inputs_not_all_raw_backed_skipped += 1
        warn_inputs_not_all_raw_backed(output_data, potential_inputs)
        if args.debug_stacks:
            print(
                "  - Stack REJECTED: inferred input frames are not all RAW-backed; automatic stack detection requires RAW-backed input frames."
            )

    def scan_stack_inputs(
        sequence,
        idx,
        output_num,
        output_mtime,
        output_data,
        claimed_input_stems,
        report_raw_backing=True,
    ):
        """Backward-scan from a stacked-output candidate to collect its inputs.

        Walks the numeric sequence backwards from ``idx`` collecting contiguous,
        time-adjacent, RAW-backed frames as stack inputs, applies the burst-safety
        guard, and reports whether the inferred inputs are all RAW-backed. Shared
        by the --lightroomimport and --lightroom stack-detection passes.

        ``output_mtime`` must be non-None. Returns
        ``(potential_inputs, too_many_in_burst, inputs_not_all_raw_backed)``.
        With ``report_raw_backing`` false the caller reports a RAW-backing
        rejection itself (see report_inputs_not_all_raw_backed).
        """

        potential_inputs = []
        expected_num = output_num - 1
        current_index = idx - 1
        hit_input_cap = False
        stop_reason = "None"

        if args.debug_stacks:
            print("  - Scanning for Input frames (backward from output number):")

        prev_mtime = output_mtime
        allowed_gap = MAX_OUTPUT_LAG_SECONDS
        gap_type = "output_lag"

        while current_index >= 0 and len(potential_inputs) < MAX_STACK_INPUT_FRAMES:
            candidate_num, candidate_stem = sequence[current_index]
            candidate_record = file_db[candidate_stem]

            if candidate_num != expected_num:
                stop_reason = (
                    f"Number mismatch (expected {expected_num}, found {candidate_num})"
                )
                if args.debug_stacks:
                    print(f"    - Input '{candidate_stem}': REJECTED ({stop_reason})")
                break

            if candidate_stem in claimed_input_stems:
                stop_reason = "Already claimed by another stack"
                if args.debug_stacks:
                    print(f"    - Input '{candidate_stem}': REJECTED ({stop_reason})")
                break

            if not (
                has_raw_like_companion(candidate_record)
                or candidate_record.get("has_jpg")
            ):
                stop_reason = "No corresponding RAW or JPG file found"
                if args.debug_stacks:
                    print(f"    - Input '{candidate_stem}': REJECTED ({stop_reason})")
                break

            if (
                not has_standard_raw(candidate_record)
                and len(potential_inputs) >= MIN_STACK_INPUT_FRAMES
            ):
                stop_reason = "Non-RAW-backed boundary after sufficient inputs"
                if args.debug_stacks:
                    print(f"    - Input '{candidate_stem}': STOPPED ({stop_reason})")
                break

            input_mtime = get_stem_mtime(candidate_record, args.verbose)

            has_valid_raw_mtime = False
            raw_file_record = candidate_record["files"].get("raw")
            if raw_file_record:
                raw_mtime_val = get_file_mtime(raw_file_record, False)
                if raw_mtime_val:
                    has_valid_raw_mtime = True

            mtime_source = "RAW" if has_valid_raw_mtime else "JPG"

            if not input_mtime or not prev_mtime:
                time_gap = float("inf")
            else:
                time_gap = abs((prev_mtime - input_mtime).total_seconds())

            if time_gap > allowed_gap:
                stop_reason = f"Time gap too large ({time_gap:.2f}s > {allowed_gap}s, type: {gap_type})"
                if args.debug_stacks:
                    print(f"    - Input '{candidate_stem}': REJECTED ({stop_reason})")
                break

            if args.debug_stacks:
                print(
                    f"    - Input '{candidate_stem}': ACCEPTED (mtime source: {mtime_source}, {gap_type} gap={time_gap:.2f}s <= {allowed_gap}s)"
                )

            prev_mtime = input_mtime
            allowed_gap = MAX_INPUT_GAP_SECONDS
            gap_type = "input_gap"

            potential_inputs.append(candidate_stem)
            expected_num -= 1
            current_index -= 1

        if len(potential_inputs) == MAX_STACK_INPUT_FRAMES:
            hit_input_cap = True
            if args.debug_stacks:
                print(f"  - Note: Reached {MAX_STACK_INPUT_FRAMES}-frame input cap.")

        # A JPEG-only output plus consecutive RAW-backed preceding frames is
        # the primary stack evidence. Following photos are not part of this
        # candidate and are deliberately ignored. Only probe farther backward
        # after hitting the camera's maximum input count, to catch an apparent
        # continuous sequence extending beyond that supported stack size.
        too_many_in_burst = False
        if potential_inputs and hit_input_cap:
            burst_probe_stems = collect_consecutive_probe_stems(
                sequence,
                start_index=current_index,
                expected_num=expected_num,
                direction=-1,
                required_count=BURST_EXTRA_FRAMES_REQUIRED,
            )

            if len(burst_probe_stems) >= BURST_EXTRA_FRAMES_REQUIRED:
                first_input_stem = potential_inputs[-1]
                first_input_mtime = get_stem_mtime(
                    file_db[first_input_stem], args.verbose
                )

                all_in_burst_gap = True
                for probe_stem in burst_probe_stems:
                    probe_mtime = get_stem_mtime(file_db[probe_stem], args.verbose)
                    if not first_input_mtime or not probe_mtime:
                        all_in_burst_gap = False
                        break
                    gap = abs((first_input_mtime - probe_mtime).total_seconds())
                    if gap > MAX_BURST_GAP_SECONDS:
                        all_in_burst_gap = False
                        break

                if all_in_burst_gap:
                    too_many_in_burst = True
                    if args.debug_stacks:
                        print(
                            f"  - Burst Safety Check: TRIGGERED. Found {len(burst_probe_stems)} extra frames within {MAX_BURST_GAP_SECONDS}s of start."
                        )

        input_frames_are_raw_backed = inferred_inputs_are_raw_backed(potential_inputs)
        inputs_not_all_raw_backed = bool(potential_inputs) and not (
            input_frames_are_raw_backed
        )
        if inputs_not_all_raw_backed and report_raw_backing:
            report_inputs_not_all_raw_backed(output_data, potential_inputs)

        return potential_inputs, too_many_in_burst, inputs_not_all_raw_backed

    # --- Resuming an interrupted --lightroomimport (see
    # scan_resumed_stack_inputs).  Everything here only *reads* the
    # destination trees; anything missing, unreadable or ambiguous is simply
    # not evidence, which leaves the ordinary card-only decision in place.
    dated_folder_listing_cache: dict[str, dict[str, list[str]]] = {}
    source_numbers_cache: dict[tuple[str, str], set[int]] = {}

    def dated_folder_listing(folder: str) -> dict[str, list[str]]:
        """Map casefolded stem -> photo file paths in one dated destination.

        Folded the same way the source scan pairs stems, so a RAW that an
        earlier run moved as ``p8080001.orf`` still answers for P8080001.
        """
        cached = dated_folder_listing_cache.get(folder)
        if cached is not None:
            return cached
        listing: dict[str, list[str]] = defaultdict(list)
        photo_extensions = RAW_EXTENSIONS | ORI_EXTENSIONS | JPG_EXTENSIONS
        try:
            with os.scandir(folder) as entries:
                for entry in entries:
                    stem, ext = os.path.splitext(entry.name)
                    if ext.lower() in photo_extensions and entry.is_file(
                        follow_symlinks=False
                    ):
                        listing[stem.casefold()].append(entry.path)
        except OSError:
            listing = defaultdict(list)
        dated_folder_listing_cache[folder] = listing
        return listing

    def imported_frame_mtime(roots, stem: str, newer_mtime, allowed_gap, *, raw_only):
        """mtime of a frame an earlier import already moved, or None.

        Looks only at an exact stem in the dated folder for the frame's own
        date under each of ``roots``.  The frame's mtime is taken like
        get_stem_mtime (RAW, then ORI, then JPG); with ``raw_only`` a frame
        without an ordinary RAW file is not evidence.  Moves and copies keep
        mtime, so a moved frame keeps its capture timing.  Returns None when
        nothing is found, when two different places hold the stem, or when
        the frame is more than ``allowed_gap`` seconds from ``newer_mtime``.
        """
        days = sorted(
            {
                newer_mtime.date(),
                (newer_mtime - timedelta(seconds=allowed_gap)).date(),
            }
        )
        found = None
        for root in dict.fromkeys(roots):
            for day in days:
                folder = os.path.join(root, str(day.year), day.strftime("%Y-%m-%d"))
                paths = dated_folder_listing(folder).get(stem.casefold())
                if not paths:
                    continue
                by_kind = {}
                for path in paths:
                    ext = os.path.splitext(path)[1].lower()
                    kind = (
                        "raw"
                        if ext in RAW_EXTENSIONS
                        else "ori" if ext in ORI_EXTENSIONS else "jpg"
                    )
                    by_kind.setdefault(kind, path)
                chosen = next(
                    (by_kind[k] for k in ("raw", "ori", "jpg") if k in by_kind), None
                )
                if raw_only and "raw" not in by_kind:
                    continue
                try:
                    mtime = datetime.fromtimestamp(os.stat(chosen).st_mtime)
                except (OSError, ValueError, OverflowError, TypeError):
                    return None
                if mtime.date() != day:
                    continue  # not where an import would have put this frame
                if found is not None:
                    return None  # the stem is in two places: ambiguous
                found = mtime
        if found is None:
            return None
        if abs((newer_mtime - found).total_seconds()) > allowed_gap:
            return None
        return found

    def card_has_excluded_frame(sequence_dirs, prefix, number, card_by_num) -> bool:
        """True when the card holds this frame number but stack detection
        deliberately left it out of the sequence (for example a stem with
        both an ORF and a DNG).  That is a boundary, not a missing frame."""
        if number in card_by_num:
            return False
        prefix = prefix.casefold()
        for relative_dir in sequence_dirs:
            key = (relative_dir, prefix)
            numbers = source_numbers_cache.get(key)
            if numbers is None:
                numbers = {
                    record["numeric"]["num"]
                    for record in file_db.values()
                    if record.get("numeric")
                    and record["numeric"]["prefix"].casefold() == prefix
                    and record.get("relative_dir", ".") == relative_dir
                }
                source_numbers_cache[key] = numbers
            if number in numbers:
                return True
        return False

    def scan_resumed_stack_inputs(
        numeric_info, output_mtime, sequence, sequence_dirs, claimed_stems
    ):
        """Re-assemble a heuristic stack that an interrupted import split.

        Imports move files oldest first, so a card that dropped out partway
        through a stack leaves its *earliest* frames already in the
        stack-input folder and the rest on the card.  Seen from the card alone
        the stack can then look too short, and filing the remainder as
        ordinary photos would split it across destinations.

        Walks backward from the output exactly as ``scan_stack_inputs`` does,
        taking each consecutive frame from the card when it is there and
        otherwise from the stack-input folder.  At the frame cap it repeats
        the burst-safety probe, looking for the preceding frames on the card
        or wherever the earlier run would have put them.  Returns
        ``(card_inputs, destination_backed, moved_raw_dates)`` only when at least one frame's
        RAW came from an earlier import and the combined stack passes the usual
        checks; otherwise None, leaving the card-only decision unchanged.
        """
        if output_mtime is None:
            return None
        prefix = numeric_info["prefix"]
        width = numeric_info["width"]
        dirs = sequence_dirs or ["."]
        card_by_num = {num: stem for num, stem in sequence}

        def stem_name(number):
            return f"{prefix}{number:0{width}d}"

        card_inputs: list[str] = []
        # Card frames whose RAW already moved: the RAW's date, which an
        # uninterrupted import would have filed the whole frame under.
        moved_raw_dates: dict[str, date] = {}
        imported_count = 0
        # Frames whose RAW is in the stack-input folder, whether the whole
        # frame moved or only its RAW did: the evidence of an earlier run.
        destination_backed = 0
        prev_mtime = output_mtime
        allowed_gap = MAX_OUTPUT_LAG_SECONDS
        number = numeric_info["num"] - 1
        while number >= 0 and len(card_inputs) + imported_count < (
            MAX_STACK_INPUT_FRAMES
        ):
            if card_has_excluded_frame(dirs, prefix, number, card_by_num):
                break
            card_stem = card_by_num.get(number)
            if card_stem is not None:
                record = file_db[card_stem]
                if card_stem in claimed_stems:
                    break
                if has_standard_raw(record):
                    frame_mtime = get_stem_mtime(record, args.verbose)
                else:
                    # The frame's RAW may already have moved while its JPG
                    # stayed behind; that RAW is then this frame's backing.
                    frame_mtime = imported_frame_mtime(
                        (STACK_INPUT_DIR,),
                        stem_name(number),
                        prev_mtime,
                        allowed_gap,
                        raw_only=True,
                    )
                    if frame_mtime is not None:
                        destination_backed += 1
                        moved_raw_dates[card_stem] = frame_mtime.date()
                if frame_mtime is None or (
                    abs((prev_mtime - frame_mtime).total_seconds()) > allowed_gap
                ):
                    break
                card_inputs.append(card_stem)
            else:
                frame_mtime = imported_frame_mtime(
                    (STACK_INPUT_DIR,),
                    stem_name(number),
                    prev_mtime,
                    allowed_gap,
                    raw_only=True,
                )
                if frame_mtime is None:
                    break
                imported_count += 1
                destination_backed += 1
            prev_mtime = frame_mtime
            allowed_gap = MAX_INPUT_GAP_SECONDS
            number -= 1

        total = len(card_inputs) + imported_count
        if not destination_backed or not (
            MIN_STACK_INPUT_FRAMES <= total <= MAX_STACK_INPUT_FRAMES
        ):
            return None

        if total == MAX_STACK_INPUT_FRAMES:
            # Burst safety, as in scan_stack_inputs: a full-size "stack" whose
            # preceding frames continue within MAX_BURST_GAP_SECONDS of its
            # first frame is more likely a burst or focus bracket.  Those
            # older frames were imported before the stack, so look for them
            # on the card and in both destination trees.
            first_frame_mtime = prev_mtime
            probe_roots = (STACK_INPUT_DIR, _lightroom_import_base_dir())
            probes_in_burst = 0
            for _ in range(BURST_EXTRA_FRAMES_REQUIRED):
                if number < 0 or card_has_excluded_frame(
                    dirs, prefix, number, card_by_num
                ):
                    break
                card_stem = card_by_num.get(number)
                if card_stem is not None:
                    probe_mtime = get_stem_mtime(file_db[card_stem], args.verbose)
                    if probe_mtime is None or (
                        abs((first_frame_mtime - probe_mtime).total_seconds())
                        > MAX_BURST_GAP_SECONDS
                    ):
                        break
                elif (
                    imported_frame_mtime(
                        probe_roots,
                        stem_name(number),
                        first_frame_mtime,
                        MAX_BURST_GAP_SECONDS,
                        raw_only=False,
                    )
                    is None
                ):
                    break
                probes_in_burst += 1
                number -= 1
            if probes_in_burst >= BURST_EXTRA_FRAMES_REQUIRED:
                if args.debug_stacks:
                    print(
                        "  - Resumed stack REJECTED: burst safety check "
                        "triggered by frames preceding the stack."
                    )
                return None

        return card_inputs, destination_backed, moved_raw_dates

    def resumable_stack_output(output_data) -> bool:
        """True when an earlier import's stack-input files continue this JPG."""
        numeric_info = output_data.get("numeric")
        jpg_record = output_data["files"].get("jpg")
        if not numeric_info or not jpg_record:
            return False
        sequence, sequence_dirs = get_stack_sequence(
            output_data, numeric_info["prefix"]
        )
        return (
            scan_resumed_stack_inputs(
                numeric_info,
                get_file_mtime(jpg_record, args.verbose),
                sequence,
                sequence_dirs,
                frozenset(),
            )
            is not None
        )

    def scan_metadata_stack_inputs(
        sequence,
        idx,
        output_num,
        expected_count,
        output_mtime,
        claimed_input_stems,
        output_relative_dir=".",
    ):
        """Locate exactly N preceding components for a confirmed stack output.

        Camera metadata proves the output category. Numeric order localizes the
        available components; timestamps are diagnostics only and never revoke
        the camera's positive signal.
        """
        potential_inputs = []
        expected_num = output_num - 1
        current_index = idx - 1
        previous_mtime = output_mtime

        while current_index >= 0 and len(potential_inputs) < expected_count:
            candidate_num, candidate_stem = sequence[current_index]
            if candidate_num != expected_num or candidate_stem in claimed_input_stems:
                break
            candidate_record = file_db[candidate_stem]
            # Metadata is authoritative: a JPG+ORI component is a valid stack
            # input even though it has no ordinary RAW backing.
            if not (
                has_raw_like_companion(candidate_record)
                or candidate_record.get("has_jpg")
            ):
                break
            if (
                candidate_record.get("has_jpg")
                and stack_metadata_for_record(candidate_record).state
                == StackMetadataState.FOCUS_STACK
            ):
                break

            candidate_mtime = get_stem_mtime(candidate_record, args.verbose)
            candidate_dir = candidate_record.get("relative_dir", ".")
            if candidate_dir != output_relative_dir:
                # Folder provenance already limits which neighbouring frames
                # can be reached at all (see get_stack_sequence).  This is the
                # secondary sanity boundary: metadata proves this JPG is an
                # N-frame stack, but it proves nothing about a frame sitting in
                # a different folder, so an implausible capture gap - or an
                # unreadable timestamp on either side - disqualifies it.
                gap = None
                if previous_mtime and candidate_mtime:
                    gap = abs((previous_mtime - candidate_mtime).total_seconds())
                if gap is None or gap > MAX_CROSS_FOLDER_INPUT_GAP_SECONDS:
                    described_gap = (
                        f"{gap:.2f}s apart"
                        if gap is not None
                        else "no usable timestamp"
                    )
                    print(
                        f"Warning: not treating '{candidate_stem}' from the adjacent "
                        f"camera folder as a stack input ({described_gap}); it will be "
                        "imported as an ordinary photo."
                    )
                    break
                if args.debug_stacks:
                    print(
                        f"    - Metadata input '{candidate_stem}': accepted across the "
                        f"folder boundary ({gap:.2f}s gap)."
                    )
            elif args.debug_stacks and previous_mtime and candidate_mtime:
                gap = abs((previous_mtime - candidate_mtime).total_seconds())
                if gap > (
                    MAX_OUTPUT_LAG_SECONDS
                    if not potential_inputs
                    else MAX_INPUT_GAP_SECONDS
                ):
                    print(
                        f"    - Metadata input '{candidate_stem}': timestamp gap "
                        f"{gap:.2f}s is unusual; retained because StackedImage confirms the stack."
                    )
            potential_inputs.append(candidate_stem)
            previous_mtime = candidate_mtime or previous_mtime
            expected_num -= 1
            current_index -= 1

        missing_count = expected_count - len(potential_inputs)
        return potential_inputs, missing_count

    # --- 2. Process files based on operation mode ---

    if operation_mode == "lightroomimport":
        # ================================================================
        # --- Lightroom Import: Plan-Then-Execute Flow ---
        # ================================================================
        # Phase A: Detection and planning
        # Phase B: Disk space preflight
        # Phase C: Sort by mtime ascending
        # Phase D: Print summary
        # Phase E: Interactive confirmation (if requested)
        # Phase F: Execute moves sequentially
        # ================================================================

        collision_notified = set()
        reserved_dest_paths: set[str] = set()
        lightroom_import_base_dir = _lightroom_import_base_dir()

        # --- Phase A: Detection and Planning ---

        # A1. Find stacked output candidates (JPG without RAW)
        stacked_outputs = find_stack_output_candidates()

        # A2. Stack detection (same reverse-sorted walk as before)
        claimed_input_stems = set()
        processed_files_for_remaining: set[tuple[str, str]] = set()
        stack_output_names: dict[str, str] = {}

        planned_moves: list[PlannedMove] = []
        destination_checks: dict[tuple[str, str], DestinationCheck] = {}
        accepted_stacks = 0
        rejected_no_numeric_stem = 0
        rejected_no_sequence = 0
        rejected_first_in_sequence = 0
        rejected_no_mtime = 0
        rejected_too_few_inputs = 0
        rejected_burst_safety = 0
        skipped_claimed_as_input = 0
        skipped_missing_date = 0
        skipped_missing_at_plan = 0

        for output_stem in sorted(stacked_outputs, reverse=True):
            if output_stem in claimed_input_stems:
                # An earlier stack already took this frame as one of its
                # inputs; planning it as an output too would queue two moves
                # for the same source file.
                skipped_claimed_as_input += 1
                continue

            output_data = file_db[output_stem]
            jpg_record = output_data["files"].get("jpg")
            if not jpg_record:
                continue

            stack_outputs_seen += 1

            orig_jpg_path = jpg_record["path"]
            output_mtime = get_file_mtime(jpg_record, args.verbose)
            output_filename = os.path.basename(orig_jpg_path)

            if args.debug_stacks:
                print(f"\n--- Debugging Stack for Output: {output_filename} ---")
                print(f"  - Output JPG: '{output_filename}' (mtime: {output_mtime})")

            metadata = stack_metadata_for_record(output_data)
            metadata_confirmed = metadata.state == StackMetadataState.FOCUS_STACK
            numeric_info = output_data.get("numeric")
            moved_raw_dates = {}
            sequence = []
            sequence_dirs = []
            potential_inputs = []
            too_many_in_burst = False
            inputs_not_all_raw_backed = False
            missing_metadata_inputs = 0

            if metadata_confirmed:
                expected_count = metadata.frame_count or 0
                if numeric_info:
                    prefix = numeric_info["prefix"]
                    output_num = numeric_info["num"]
                    sequence, sequence_dirs = get_stack_sequence(output_data, prefix)
                    idx = bisect_left(sequence, (output_num, ""))
                    potential_inputs, missing_metadata_inputs = (
                        scan_metadata_stack_inputs(
                            sequence,
                            idx,
                            output_num,
                            expected_count,
                            output_mtime,
                            claimed_input_stems,
                            output_data.get("relative_dir", "."),
                        )
                    )
                else:
                    missing_metadata_inputs = expected_count
                is_valid_stack = True
                if args.debug_stacks:
                    print(
                        f"  - Olympus StackedImage confirms a {expected_count}-frame focus stack."
                    )
                if missing_metadata_inputs:
                    print(
                        f"Warning: camera metadata confirms '{output_filename}' is a "
                        f"{expected_count}-frame focus stack, but "
                        f"{missing_metadata_inputs} expected source frame(s) are unavailable. "
                        "The confirmed output and available consecutive inputs will still be sorted."
                    )
            else:
                if not numeric_info:
                    if args.debug_stacks:
                        print("  - Stack REJECTED: Output JPG has no numeric stem.")
                    rejected_no_numeric_stem += 1
                    continue

                prefix = numeric_info["prefix"]
                output_num = numeric_info["num"]
                sequence, sequence_dirs = get_stack_sequence(output_data, prefix)
                if not sequence:
                    if args.debug_stacks:
                        print("  - Stack REJECTED: No sequence found for this prefix.")
                    rejected_no_sequence += 1
                    continue
                idx = bisect_left(sequence, (output_num, ""))
                # Frames an interrupted earlier import already moved into the
                # stack-input folder (see scan_resumed_stack_inputs).
                resumed = None
                if idx == 0:
                    # Every earlier frame may already have been imported.
                    resumed = scan_resumed_stack_inputs(
                        numeric_info,
                        output_mtime,
                        sequence,
                        sequence_dirs,
                        claimed_input_stems,
                    )
                    if resumed is None:
                        if args.debug_stacks:
                            print(
                                "  - Stack REJECTED: Output is the first in its "
                                "sequence."
                            )
                        rejected_first_in_sequence += 1
                        continue
                if output_mtime is None:
                    if args.debug_stacks:
                        print("  - Stack REJECTED: Output mtime is missing.")
                    rejected_no_mtime += 1
                    continue
                if resumed is None:
                    potential_inputs, too_many_in_burst, inputs_not_all_raw_backed = (
                        scan_stack_inputs(
                            sequence,
                            idx,
                            output_num,
                            output_mtime,
                            output_data,
                            claimed_input_stems,
                            report_raw_backing=False,
                        )
                    )
                    # The resume scan only answers when an earlier import's
                    # files are in the stack-input folder, so a fresh import
                    # is decided by the card scan alone.  It walks the same
                    # card frames with the same checks and then continues
                    # into frames (or RAWs of frames) that already moved, so
                    # when it answers, its stack contains the card scan's.
                    # That covers a stack that looks too short, one whose
                    # frame lost only its RAW (and so looks JPG-only), and
                    # one the card scan accepted but cut short at such a
                    # frame.
                    if (
                        not too_many_in_burst
                        and len(potential_inputs) < MAX_STACK_INPUT_FRAMES
                    ):
                        resumed = scan_resumed_stack_inputs(
                            numeric_info,
                            output_mtime,
                            sequence,
                            sequence_dirs,
                            claimed_input_stems,
                        )
                    if inputs_not_all_raw_backed and resumed is None:
                        report_inputs_not_all_raw_backed(
                            output_data, potential_inputs
                        )
                else:
                    too_many_in_burst = inputs_not_all_raw_backed = False
                if resumed is not None:
                    potential_inputs, imported_frames, moved_raw_dates = resumed
                    too_many_in_burst = inputs_not_all_raw_backed = False
                    print(
                        f"Note: '{output_filename}' continues a stack from an "
                        f"earlier, interrupted import: {imported_frames} of its "
                        "frames are already in the stack-input folder (at least "
                        "their RAW files), so the rest of the stack is kept "
                        "with them."
                    )
                is_valid_stack = resumed is not None or (
                    MIN_STACK_INPUT_FRAMES
                    <= len(potential_inputs)
                    <= MAX_STACK_INPUT_FRAMES
                    and not too_many_in_burst
                    and not inputs_not_all_raw_backed
                )

            file_date = (
                get_file_date(jpg_record, args.verbose) if is_valid_stack else None
            )
            undatable_stack = is_valid_stack and file_date is None
            if undatable_stack:
                is_valid_stack = False

            if args.debug_stacks and numeric_info:
                print(f"  - Numeric Stem Info: prefix='{prefix}', number={output_num}")
                if len(sequence_dirs) > 1:
                    print(
                        "  - Sequence includes adjacent camera folders: "
                        + ", ".join(sequence_dirs)
                    )

            if args.debug_stacks:
                print(
                    f"  - Final Decision: {'ACCEPTED' if is_valid_stack else 'REJECTED'}"
                )
                if not metadata_confirmed and not (
                    MIN_STACK_INPUT_FRAMES
                    <= len(potential_inputs)
                    <= MAX_STACK_INPUT_FRAMES
                ):
                    print(
                        f"    - Reason: Found {len(potential_inputs)} inputs, but requires "
                        f"{MIN_STACK_INPUT_FRAMES}-{MAX_STACK_INPUT_FRAMES}."
                    )
                if not metadata_confirmed and too_many_in_burst:
                    print(
                        "    - Reason: Burst safety check failed (likely a focus bracket)."
                    )
                if not metadata_confirmed and inputs_not_all_raw_backed:
                    print("    - Reason: Inferred input frames are not all RAW-backed.")
                if undatable_stack:
                    print("    - Reason: Output JPG has no usable date.")
                print("--- End Debugging Stack ---")

            if not is_valid_stack:
                if (
                    not metadata_confirmed
                    and not inputs_not_all_raw_backed
                    and not (
                        MIN_STACK_INPUT_FRAMES
                        <= len(potential_inputs)
                        <= MAX_STACK_INPUT_FRAMES
                    )
                ):
                    rejected_too_few_inputs += 1
                if too_many_in_burst:
                    rejected_burst_safety += 1
                if undatable_stack:
                    skipped_missing_date += 1
                    print(
                        f"Warning: Could not determine date for stacked output "
                        f"'{output_filename}'. The whole stack will be left on "
                        "the source so it stays together."
                    )
                    for output_file_type in REMAINING_FILE_TYPES:
                        processed_files_for_remaining.add(
                            (output_stem, output_file_type)
                        )
                    for input_stem in potential_inputs:
                        claimed_input_stems.add(input_stem)
                        for input_file_type in REMAINING_FILE_TYPES:
                            processed_files_for_remaining.add(
                                (input_stem, input_file_type)
                            )
                continue

            # --- Stack accepted: plan moves ---
            accepted_stacks += 1
            stack_group_of_stem[output_stem] = output_stem
            for input_stem in potential_inputs:
                claimed_input_stems.add(input_stem)
                stack_group_of_stem[input_stem] = output_stem

            # Plan the stacked output move: source -> ~/Pictures/Lightroom/YEAR/DATE/
            # with "stacked" suffix applied to the destination filename
            file_date = get_file_date(jpg_record, args.verbose)
            if file_date:
                dest_dir_import = os.path.join(
                    lightroom_import_base_dir,
                    str(file_date.year),
                    file_date.strftime("%Y-%m-%d"),
                )

                # Build the destination filename with "stacked" suffix
                if not is_already_processed(output_filename):
                    stem_only, ext = os.path.splitext(output_filename)
                    dest_basename = create_new_filename(stem_only, ext, args.prefix)
                else:
                    dest_basename = output_filename

                # Collision-safe naming against the final destination
                out_files = {"jpg": {"basename": dest_basename, "path": orig_jpg_path}}
                try:
                    counter, chosen = pick_unique_basenames_for_stem(
                        dest_dir_import,
                        out_files,
                        args.force,
                        args.dry_run,
                        reserved_paths=reserved_dest_paths,
                        destination_checks=destination_checks,
                    )
                except DestinationNameExhausted as exhausted:
                    name_exhausted_count += 1
                    print(
                        f"Error: cannot import stacked output '{output_filename}' "
                        f"(stem '{output_stem}'): {exhausted}."
                    )
                    print(
                        "  The whole stack is left on the source so it stays "
                        "together; nothing was overwritten."
                    )
                    # Keep the stack intact on the card: skip its output *and*
                    # its inputs rather than importing half of it.
                    processed_files_for_remaining.add((output_stem, "jpg"))
                    for input_stem in potential_inputs:
                        for input_file_type in REMAINING_FILE_TYPES:
                            processed_files_for_remaining.add(
                                (input_stem, input_file_type)
                            )
                    continue
                chosen_name = chosen.get("jpg", dest_basename)
                if counter > 1:
                    key = (dest_dir_import, output_filename)
                    if key not in collision_notified:
                        collision_notified.add(key)
                        print_collision_rename_notice(
                            dest_dir_import,
                            output_filename,
                            [(dest_basename, chosen_name)],
                            args.dry_run,
                        )

                dest_path = os.path.join(dest_dir_import, chosen_name)
                reserved_dest_paths.add(reservation_key(dest_path))
                planned_moves.append(
                    PlannedMove(
                        src_path=orig_jpg_path,
                        dest_path=dest_path,
                        category="stack_output",
                        stem=output_stem,
                        file_type="jpg",
                        mtime=output_mtime,
                        basename_orig=output_filename,
                        basename_dest=chosen_name,
                        dest_dir=dest_dir_import,
                        dest_date=file_date,
                        stack_output_name=chosen_name,
                        destination_check=destination_checks.get(
                            (orig_jpg_path, dest_path)
                        ),
                    )
                )
                stack_output_names[output_stem] = chosen_name
                processed_files_for_remaining.add((output_stem, "jpg"))
            else:
                skipped_missing_date += 1
                if args.verbose:
                    print(
                        f"Warning: Could not determine date for stacked output '{output_filename}', skipping."
                    )

            # Plan input file moves
            for input_stem in potential_inputs:
                raw_record = file_db[input_stem]["files"].get("raw")
                date_record = (
                    raw_record
                    or file_db[input_stem]["files"].get("ori")
                    or file_db[input_stem]["files"].get("jpg")
                )
                if not date_record:
                    continue

                # A frame whose RAW an interrupted earlier import already
                # moved joins that RAW's dated folder, as it would have on
                # an uninterrupted run (RAW wins the stem's date).
                input_file_date = moved_raw_dates.get(input_stem) or get_file_date(
                    date_record, args.verbose
                )
                if not input_file_date:
                    skipped_missing_date += 1
                    if args.verbose:
                        print(
                            f"Warning: Could not determine date for '{input_stem}', skipping move."
                        )
                    continue

                lightroom_dest_dir = os.path.join(
                    STACK_INPUT_DIR,
                    str(input_file_date.year),
                    input_file_date.strftime("%Y-%m-%d"),
                )

                # Collision-safe naming for the stem's files
                stem_files = {
                    "jpg": file_db[input_stem]["files"].get("jpg"),
                    "raw": file_db[input_stem]["files"].get("raw"),
                    "ori": file_db[input_stem]["files"].get("ori"),
                }
                stem_files = {k: v for k, v in stem_files.items() if v}
                try:
                    counter, chosen = pick_unique_basenames_for_stem(
                        lightroom_dest_dir,
                        stem_files,
                        args.force,
                        args.dry_run,
                        reserved_paths=reserved_dest_paths,
                        destination_checks=destination_checks,
                    )
                except DestinationNameExhausted as exhausted:
                    name_exhausted_count += len(stem_files)
                    print(
                        f"Error: cannot move stack input '{input_stem}': "
                        f"{exhausted}. Its files are left on the source; "
                        "nothing was overwritten."
                    )
                    for input_file_type in REMAINING_FILE_TYPES:
                        processed_files_for_remaining.add((input_stem, input_file_type))
                    continue
                if counter > 1:
                    changes = []
                    for ft, fi in stem_files.items():
                        old = fi["basename"]
                        new = chosen.get(ft, old)
                        if new != old:
                            changes.append((old, new))

                    key = (lightroom_dest_dir, input_stem)
                    if key not in collision_notified:
                        collision_notified.add(key)
                        print_collision_rename_notice(
                            lightroom_dest_dir,
                            input_stem,
                            changes,
                            args.dry_run,
                        )

                for file_type in ["jpg", "raw", "ori"]:
                    file_info = file_db[input_stem]["files"].get(file_type)
                    if not file_info:
                        continue
                    src_path = file_info["path"]
                    if not os.path.exists(src_path):
                        skipped_missing_at_plan += 1
                        if args.verbose:
                            print(
                                f"Warning: File '{src_path}' missing at plan time, skipping."
                            )
                        continue

                    input_mtime_val = get_file_mtime(file_info, args.verbose)
                    chosen_basename = chosen.get(file_type, file_info["basename"])
                    dest_path = os.path.join(lightroom_dest_dir, chosen_basename)
                    reserved_dest_paths.add(reservation_key(dest_path))
                    planned_moves.append(
                        PlannedMove(
                            src_path=src_path,
                            dest_path=dest_path,
                            category="stack_input",
                            stem=input_stem,
                            file_type=file_type,
                            mtime=input_mtime_val,
                            basename_orig=file_info["basename"],
                            basename_dest=chosen_basename,
                            dest_dir=lightroom_dest_dir,
                            dest_date=input_file_date,
                            stack_output_name=stack_output_names.get(output_stem),
                            destination_check=destination_checks.get(
                                (src_path, dest_path)
                            ),
                        )
                    )
                    processed_files_for_remaining.add((input_stem, file_type))

        # A3. Plan remaining files
        for stem, record in file_db.items():
            if stem in ambiguous_stems:
                continue
            files_by_dest: dict[str, list[tuple[str, dict]]] = defaultdict(list)
            date_by_dest: dict[str, date] = {}

            # One date for the whole stem's photo companions.  Their
            # filesystem mtimes can differ by a fraction of a second, and if
            # that straddles midnight the JPG, RAW and ORI of a single frame
            # would land in two adjacent date folders.  RAW wins, then ORI,
            # then JPG - the same order of authority get_stem_mtime and the
            # stack-input planner already use.  Videos are independent
            # recordings and keep their own date.
            companion_date = None
            for date_source_type in ("raw", "ori", "jpg"):
                if (stem, date_source_type) in processed_files_for_remaining:
                    continue
                date_source = record["files"].get(date_source_type)
                if not date_source or not os.path.exists(date_source["path"]):
                    continue
                companion_date = get_file_date(date_source, args.verbose)
                if companion_date is not None:
                    break

            for file_type in REMAINING_FILE_TYPES:
                if (stem, file_type) in processed_files_for_remaining:
                    continue

                file_info = record["files"].get(file_type)
                if not file_info:
                    continue

                src_path = file_info["path"]
                if not os.path.exists(src_path):
                    skipped_missing_at_plan += 1
                    continue

                if file_type == "video":
                    file_date = get_file_date(file_info, args.verbose)
                else:
                    file_date = companion_date
                if file_date is None:
                    skipped_missing_date += 1
                    if args.verbose:
                        print(
                            f"Warning: Could not determine date for '{src_path}', skipping import move."
                        )
                    continue
                if target_date and file_date != target_date:
                    continue

                dest_dir_import = os.path.join(
                    lightroom_import_base_dir,
                    str(file_date.year),
                    file_date.strftime("%Y-%m-%d"),
                )
                files_by_dest[dest_dir_import].append((file_type, file_info))
                date_by_dest[dest_dir_import] = file_date

            for dest_dir_import, files in files_by_dest.items():
                dest_date_import = date_by_dest[dest_dir_import]
                stem_files_for_dest = dict(files)
                try:
                    counter, chosen = pick_unique_basenames_for_stem(
                        dest_dir_import,
                        stem_files_for_dest,
                        args.force,
                        args.dry_run,
                        reserved_paths=reserved_dest_paths,
                        destination_checks=destination_checks,
                    )
                except DestinationNameExhausted as exhausted:
                    name_exhausted_count += len(stem_files_for_dest)
                    print(
                        f"Error: cannot import '{stem}': {exhausted}. "
                        "Its files are left on the source; nothing was overwritten."
                    )
                    continue
                if counter > 1:
                    changes = []
                    for ft, fi in stem_files_for_dest.items():
                        old = fi["basename"]
                        new = chosen.get(ft, old)
                        if new != old:
                            changes.append((old, new))

                    key = (dest_dir_import, stem)
                    if key not in collision_notified:
                        collision_notified.add(key)
                        print_collision_rename_notice(
                            dest_dir_import, stem, changes, args.dry_run
                        )

                for ft, file_info in files:
                    file_mtime_val = get_file_mtime(file_info, args.verbose)
                    chosen_basename = chosen.get(ft, file_info["basename"])
                    dest_path = os.path.join(dest_dir_import, chosen_basename)
                    reserved_dest_paths.add(reservation_key(dest_path))
                    planned_moves.append(
                        PlannedMove(
                            src_path=file_info["path"],
                            dest_path=dest_path,
                            category="remaining",
                            stem=stem,
                            file_type=ft,
                            mtime=file_mtime_val,
                            basename_orig=file_info["basename"],
                            basename_dest=chosen_basename,
                            dest_dir=dest_dir_import,
                            dest_date=dest_date_import,
                            destination_check=destination_checks.get(
                                (file_info["path"], dest_path)
                            ),
                        )
                    )

        file_operation = "copy" if args.leave_on_card else "move"
        operation_label = "copying" if args.leave_on_card else "moving"
        planned_action_noun = "copies" if args.leave_on_card else "moves"
        past_tense_verb = "Copied" if args.leave_on_card else "Moved"
        # "Would copy"/"Will copy" for the plan summary, "Would copy"/"Copied"
        # for per-file execution lines (and likewise for moves).
        planned_verb = (
            f"Would {file_operation}" if args.dry_run else f"Will {file_operation}"
        )
        done_verb = f"Would {file_operation}" if args.dry_run else past_tense_verb

        # --- Phase C: Sort by mtime ascending ---
        planned_moves.sort(
            key=lambda m: (m.mtime or datetime.min, m.basename_orig, m.src_path)
        )

        # --- Phase D: Print summary ---
        planned_output_count = sum(
            1 for m in planned_moves if m.category == "stack_output"
        )
        planned_input_count = sum(
            1 for m in planned_moves if m.category == "stack_input"
        )
        planned_remaining_count = sum(
            1 for m in planned_moves if m.category == "remaining"
        )
        total_rejected = stack_outputs_seen - accepted_stacks
        all_dest_dirs = sorted(set(display_path(m.dest_dir) for m in planned_moves))

        if args.plan_json:
            planned_bytes = 0
            for move in planned_moves:
                try:
                    planned_bytes += os.path.getsize(move.src_path)
                except OSError:
                    pass
            mtimes = [move.mtime for move in planned_moves if move.mtime is not None]
            newest = max(mtimes).date() if mtimes else None
            if newest is not None:
                newest_text = newest.isoformat()
                dated_lightroom = os.path.join(
                    lightroom_import_base_dir,
                    str(newest.year),
                    newest_text,
                )
                dated_stack_input = os.path.join(
                    STACK_INPUT_DIR,
                    str(newest.year),
                    newest_text,
                )
            else:
                newest_text = None
                dated_lightroom = lightroom_import_base_dir
                dated_stack_input = STACK_INPUT_DIR

            other_videos = sum(
                1
                for move in planned_moves
                if move.category == "remaining" and move.file_type == "video"
            )
            data_others = [f for f in other_source_files if f["kind"] == "data"]
            trivial_others = [
                f for f in other_source_files if f["kind"] == "trivial"
            ]
            other_kind_counts: dict[str, int] = defaultdict(int)
            for other in data_others:
                other_kind_counts[other["label"]] += 1
            other_files_payload = {
                "other_files": len(data_others),
                "other_files_bytes": sum(f["size"] for f in data_others),
                "other_files_trivial": len(trivial_others),
                "other_file_kinds": dict(
                    sorted(other_kind_counts.items(), key=lambda kv: (-kv[1], kv[0]))
                ),
                "other_file_examples": [f["name"] for f in data_others[:6]],
            }

            # The dated folder for the newest date is the headline destination,
            # but a card spanning several days lands in one folder per day.
            # Hand the GUI every folder and every date so it can say so rather
            # than showing the newest one as if it were the only one.
            planned_dates = sorted(
                {move.dest_date.isoformat() for move in planned_moves}
            )
            planned_sources = [move.src_path for move in planned_moves]
            would_be_empty = card_would_be_empty_after(src_dir, planned_sources)
            if args.leave_on_card and planned_sources:
                would_be_empty = False
            payload = {
                "stackcopy_version": STACKCOPY_VERSION,
                "total": len(planned_moves),
                "bytes": planned_bytes,
                "stacks": accepted_stacks,
                "stacked_outputs": planned_output_count,
                "stack_inputs": planned_input_count,
                "others": planned_remaining_count,
                "other_photos": planned_remaining_count - other_videos,
                "other_videos": other_videos,
                "newest_date": newest_text,
                "dest_lightroom": dated_lightroom,
                "dest_stack_input": dated_stack_input,
                "source_subdirs_scanned": sorted(scanned_source_subdirs),
                "dest_dirs": all_dest_dirs,
                "dest_dates": planned_dates,
                "dest_lightroom_dates": sorted({
                    move.dest_date.isoformat() for move in planned_moves
                    if move.category != "stack_input"
                }),
                "dest_stack_input_dates": sorted({
                    move.dest_date.isoformat() for move in planned_moves
                    if move.category == "stack_input"
                }),
                "source_is_removable": source_is_removable(src_dir),
                "source_would_be_empty_after": would_be_empty,
            }
            payload.update(other_files_payload)
            if not args.no_stack_detection:
                payload.update(exiftool_plan_status())
            output_example = next(
                (
                    move.basename_dest
                    for move in planned_moves
                    if move.category == "stack_output"
                ),
                None,
            )
            if output_example is not None:
                payload["stacked_output_example"] = output_example
            assert plan_json_stdout is not None
            sys.stdout = plan_json_stdout
            print(json.dumps(payload, separators=(",", ":"), sort_keys=True))
            return

        verb = planned_verb
        dry_prefix = "DRY RUN: " if args.dry_run else ""

        _emit_progress(phase="prepare", done=0, total=len(planned_moves))

        print(f"\n{dry_prefix}Planned Lightroom import for '{src_dir}':")
        print(f"  Stacked JPG candidates found:  {len(stacked_outputs)}")
        if skipped_claimed_as_input:
            print(f"  Skipped (claimed as input):    {skipped_claimed_as_input}")
        print(f"  Evaluated as potential stacks:  {stack_outputs_seen}")
        print(f"  Accepted stacks:               {accepted_stacks}")
        print(f"  Rejected stack candidates:     {total_rejected}")
        print(
            f"  Input sequences not all RAW-backed skipped: {inputs_not_all_raw_backed_skipped}"
        )

        if args.debug_stacks and total_rejected > 0:
            print("    Rejection breakdown:")
            if rejected_no_numeric_stem:
                print(f"      No numeric stem:           {rejected_no_numeric_stem}")
            if rejected_no_sequence:
                print(f"      No sequence found:         {rejected_no_sequence}")
            if rejected_first_in_sequence:
                print(f"      First in sequence:         {rejected_first_in_sequence}")
            if rejected_no_mtime:
                print(f"      Missing mtime:             {rejected_no_mtime}")
            if rejected_too_few_inputs:
                print(f"      Too few inputs:            {rejected_too_few_inputs}")
            if rejected_burst_safety:
                print(f"      Burst safety:              {rejected_burst_safety}")
            if inputs_not_all_raw_backed_skipped:
                print(
                    f"      Inputs not all RAW-backed: {inputs_not_all_raw_backed_skipped}"
                )

        print(f"  {verb} {planned_output_count} stacked output files")
        print(f"  {verb} {planned_input_count} stack input files")
        print(f"  {verb} {planned_remaining_count} remaining files")
        print(f"  Total planned {planned_action_noun}:           {len(planned_moves)}")

        if skipped_missing_date or skipped_missing_at_plan:
            print()
            if skipped_missing_date:
                print(f"  Skipped (no date available):   {skipped_missing_date}")
            if skipped_missing_at_plan:
                print(f"  Skipped (file missing):        {skipped_missing_at_plan}")

        if planned_moves:
            mtimes = [m.mtime for m in planned_moves if m.mtime is not None]
            if mtimes:
                earliest = min(mtimes)
                latest = max(mtimes)
                print("\n  Time range:")
                print(f"    Earliest: {earliest.strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"    Latest:   {latest.strftime('%Y-%m-%d %H:%M:%S')}")

            if all_dest_dirs:
                print("\n  Destinations:")
                for d in all_dest_dirs:
                    print(f"    {d}")

        print()

        # Disk-space warnings follow the plan so users know what they are
        # being asked to approve. Dry runs report low space but never prompt.
        if planned_moves:
            ops_for_check = [
                (m.src_path, m.dest_path, file_operation)
                for m in planned_moves
                if not (
                    m.destination_check
                    and m.destination_check.state == DestinationState.IDENTICAL
                )
            ]
            if ops_for_check:
                confirm_if_low_space(ops_for_check, args.dry_run)

        # --- Phase E: Interactive confirmation ---
        if args.interactive and not args.dry_run:
            if not sys.stdin.isatty():
                print("Error: --interactive requires a terminal (TTY) for input.")
                sys.exit(1)
            while True:
                try:
                    response = input("Continue? Type y or n: ").strip().lower()
                except EOFError:
                    # Ctrl-D at the prompt: nothing has moved yet, so treat
                    # it as "no" rather than crashing with a traceback.
                    response = "n"
                    print()
                if response == "y":
                    break
                elif response == "n":
                    print("Aborted.")
                    sys.exit(0)
                else:
                    print("Please type y or n.")

        # --- Phase F: Execute file operations sequentially ---
        # Snapshot sizes before a move can remove the source. Use the planner's
        # fingerprints when available; incomplete size data falls back to the
        # GUI's file-count estimate rather than understating the remaining work.
        progress_sizes: list[int] = []
        if _PROGRESS_ENABLED:
            for move in planned_moves:
                fingerprint = (
                    move.destination_check.source_fingerprint
                    if move.destination_check
                    else None
                )
                try:
                    progress_sizes.append(
                        fingerprint.size
                        if fingerprint
                        else os.path.getsize(move.src_path)
                    )
                except OSError:
                    break
        progress_bytes_total = (
            sum(progress_sizes) if len(progress_sizes) == len(planned_moves) else None
        )
        byte_progress = (
            {"bytes_total": progress_bytes_total, "bytes_done": 0}
            if progress_bytes_total is not None
            else {}
        )
        exec_start_time = time.perf_counter()
        # This run's own per-role totals.  A GUI that continues an interrupted
        # import still holds the plan of the full card, which would otherwise
        # make every counter look unfinished.
        _emit_progress(
            phase="start",
            done=0,
            total=len(planned_moves),
            stacks=accepted_stacks,
            stacked_outputs=planned_output_count,
            stack_inputs=planned_input_count,
            others=planned_remaining_count,
            **byte_progress,
        )
        # execution_results already initialized at top of main
        for move in planned_moves:
            if move.stem not in execution_results:
                execution_results[move.stem] = {
                    "expected": 0,
                    "succeeded": 0,
                    "failed": 0,
                    "stack_expected": 0,
                    "stack_succeeded": 0,
                    "moves": [],
                }
            execution_results[move.stem]["expected"] += 1
            if move.category != "remaining":
                execution_results[move.stem]["stack_expected"] += 1

        _total_planned = len(planned_moves)
        attempted_count = 0
        try:
            for _move_index, move in enumerate(planned_moves):
                if stop_requested():
                    raise StopRequested
                progress_role = (
                    "other" if move.category == "remaining" else move.category
                )
                progress_fields: dict[str, Any] = {
                    "phase": file_operation,
                    "done": _move_index,
                    "total": _total_planned,
                    "role": progress_role,
                }
                progress_fields.update(byte_progress)
                if move.stack_output_name:
                    progress_fields["stack_output_name"] = quote(
                        move.stack_output_name, safe=""
                    )
                _emit_progress(
                    file=os.path.basename(move.src_path),
                    **progress_fields,
                )
                try:
                    ensure_directory_once(move.dest_dir, created_dirs, args.dry_run)
                except OSError as directory_error:
                    print(
                        f"Error creating destination directory '{move.dest_dir}' for "
                        f"'{move.basename_orig}': {directory_error}"
                    )
                    success, bytes_moved = False, 0
                else:
                    success, bytes_moved = safe_file_operation(
                        file_operation,
                        move.src_path,
                        move.dest_path,
                        f"{operation_label} {move.category.replace('_', ' ')} file",
                        args.force,
                        args.dry_run,
                        move.destination_check,
                    )

                attempted_count += 1
                if progress_bytes_total is not None:
                    byte_progress["bytes_done"] += progress_sizes[_move_index]
                outcome = operation_outcome_of(success)
                res = execution_results[move.stem]
                if not args.dry_run:
                    if success:
                        # A copy whose source could not be removed still put
                        # the file at its destination, so it counts as placed:
                        # recovery must not run and produce a duplicate.
                        res["succeeded"] += 1
                        if move.category != "remaining":
                            res["stack_succeeded"] += 1
                    else:
                        res["failed"] += 1
                        primary_failure_count += 1
                res["moves"].append(
                    {
                        "move": move,
                        "success": bool(success),
                        "outcome": outcome,
                        "recovered": False,
                    }
                )

                if success:
                    total_bytes_moved += bytes_moved
                    # A file whose source could not be removed is placed but
                    # not moved.  It is reported on its own line rather than
                    # inflating the per-category move counts.
                    if outcome is not OperationOutcome.COPIED_SOURCE_REMAINS:
                        if move.category == "stack_output":
                            moved_output_count += 1
                            processed_count += 1
                            moved_stack_groups.add(
                                stack_group_of_stem.get(move.stem, move.stem)
                            )
                        elif move.category == "stack_input":
                            moved_input_count += 1
                            moved_stack_groups.add(
                                stack_group_of_stem.get(move.stem, move.stem)
                            )
                        elif move.category == "remaining":
                            remaining_moved_count += 1

                    if args.verbose or args.dry_run:
                        verb = done_verb
                        dest_short = display_path(move.dest_dir)
                        if move.basename_dest != move.basename_orig:
                            print(
                                f"{verb} {move.category.replace('_', ' ')} '{move.basename_orig}' as '{move.basename_dest}' -> '{dest_short}'"
                            )
                        else:
                            print(
                                f"{verb} {move.category.replace('_', ' ')} '{move.basename_orig}' -> '{dest_short}'"
                            )
        except (KeyboardInterrupt, StopRequested) as stop:
            interrupted = True
            interrupted_remaining = _total_planned - attempted_count
            report_stop(stop)

        # --- Phase G: Recovery Pass & Partial Failure Reporting ---
        # 1. Detect stems that failed COMPLETELY and still need to be "recovered"
        # 2. Detect and report "Partial Failures" (some moved, some didn't)
        recovery_stems: set[str] = set()
        partial_failures_found = False

        for stem, res in execution_results.items():
            expected = res["expected"]
            succeeded = res["succeeded"]
            failed = res["failed"]
            stack_expected = res["stack_expected"]
            stack_succeeded = res["stack_succeeded"]

            if not args.dry_run and failed > 0:
                # RECOVERY LOGIC: If it has stack-planned files and they ALL failed, recover the stem.
                if stack_expected > 0 and stack_succeeded == 0:
                    recovery_stems.add(stem)
                elif succeeded > 0:
                    # Generic partial failure reporting (some succeeded, some failed)
                    partial_failures_found = True
                    print(f"\n*** PARTIAL FAILURE WARNING for stem '{stem}' ***")
                    print(f"  Only {succeeded} of {expected} planned moves succeeded.")
                    for m_res in res["moves"]:
                        move = m_res["move"]
                        if (
                            m_res.get("outcome")
                            is OperationOutcome.COPIED_SOURCE_REMAINS
                        ):
                            status = "COPIED, SOURCE REMAINS"
                        else:
                            status = "SUCCESS" if m_res["success"] else "FAILED"
                        print(f"  [{status}] {move.basename_orig} -> {move.dest_path}")
                    print("*********************************************\n")

        if recovery_stems and not interrupted:
            recovery_reserved_paths = {
                reservation_key(move_result["move"].dest_path)
                for result in execution_results.values()
                for move_result in result["moves"]
                if move_result["success"]
            }
            if args.verbose:
                print(
                    f"\nRecovering {len(recovery_stems)} stem(s) whose planned moves all failed..."
                )
            # A stop requested during recovery is honored the same way as
            # in the main loop: the file in progress finishes, nothing new
            # starts, and whatever was not recovered stays on the card.
            try:
                for stem in recovery_stems:
                    files_by_dest: dict[str, list[dict[str, Any]]] = defaultdict(list)
                    for move_result in execution_results[stem]["moves"]:
                        if move_result["success"]:
                            continue
                        move = move_result["move"]
                        if not os.path.exists(move.src_path):
                            continue
                        # The planner's date, not this file's own mtime: a frame's
                        # JPG and RAW can straddle midnight, and the planner
                        # already chose one date for both (see PlannedMove).
                        file_date = move.dest_date
                        dest_dir_import = os.path.join(
                            lightroom_import_base_dir,
                            str(file_date.year),
                            file_date.strftime("%Y-%m-%d"),
                        )
                        files_by_dest[dest_dir_import].append(move_result)

                    for dest_dir_import, move_results in files_by_dest.items():
                        try:
                            ensure_directory_once(
                                dest_dir_import, created_dirs, args.dry_run
                            )
                        except OSError as directory_error:
                            print(
                                f"Error creating recovery directory '{dest_dir_import}' "
                                f"for stem '{stem}': {directory_error}"
                            )
                            continue
                        stem_files_for_dest = {}
                        for move_result in move_results:
                            move = move_result["move"]
                            recovery_basename = move.basename_dest
                            stem_files_for_dest[move.file_type] = {
                                "basename": recovery_basename,
                                "path": move.src_path,
                            }
                        try:
                            counter, chosen = pick_unique_basenames_for_stem(
                                dest_dir_import,
                                stem_files_for_dest,
                                args.force,
                                args.dry_run,
                                reserved_paths=recovery_reserved_paths,
                            )
                        except DestinationNameExhausted as exhausted:
                            name_exhausted_count += len(stem_files_for_dest)
                            print(
                                f"Error: cannot recover stem '{stem}': {exhausted}. "
                                "Its files are left on the source; nothing was overwritten."
                            )
                            continue
                        if counter > 1:
                            changes = []
                            for ft, fi in stem_files_for_dest.items():
                                old = fi["basename"]
                                new = chosen.get(ft, old)
                                if new != old:
                                    changes.append((old, new))
                            print_collision_rename_notice(
                                dest_dir_import, stem, changes, args.dry_run
                            )

                        for move_result in move_results:
                            move = move_result["move"]
                            file_info = stem_files_for_dest[move.file_type]
                            file_dest_basename = chosen.get(
                                move.file_type, file_info["basename"]
                            )
                            dest_path = os.path.join(dest_dir_import, file_dest_basename)
                            if stop_requested():
                                raise StopRequested
                            recovery_reserved_paths.add(reservation_key(dest_path))

                            success, bytes_moved = safe_file_operation(
                                file_operation,
                                move.src_path,
                                dest_path,
                                f"{operation_label} recovered {move.category.replace('_', ' ')} file",
                                args.force,
                                args.dry_run,
                            )
                            if success:
                                move_result["recovered"] = True
                                recovered_count += 1
                                if (
                                    operation_outcome_of(success)
                                    is OperationOutcome.COPIED_SOURCE_REMAINS
                                ):
                                    recovered_source_remains_count += 1
                                recovery_dest_dirs.add(display_path(dest_dir_import))
                                total_bytes_moved += bytes_moved
                                if move.category != "remaining":
                                    moved_stack_groups.add(
                                        stack_group_of_stem.get(move.stem, move.stem)
                                    )
                                if args.verbose or args.dry_run:
                                    verb = done_verb
                                    dest_short = display_path(dest_dir_import)
                                    print(
                                        f"{verb} recovered {move.category.replace('_', ' ')} '{move.basename_orig}' as '{file_dest_basename}' -> '{dest_short}'"
                                        if file_dest_basename != move.basename_orig
                                        else f"{verb} recovered {move.category.replace('_', ' ')} '{move.basename_orig}' -> '{dest_short}'"
                                    )
            except (KeyboardInterrupt, StopRequested) as stop:
                interrupted = True
                report_stop(stop)

        if not args.dry_run:
            failed_count = sum(
                1
                for result in execution_results.values()
                for move_result in result["moves"]
                if not move_result["success"] and not move_result["recovered"]
            )

        if exec_start_time is not None:
            exec_elapsed_time = time.perf_counter() - exec_start_time

        _emit_progress(
            phase="interrupted" if interrupted else "done",
            done=attempted_count,
            total=len(planned_moves),
            **byte_progress,
            # Tells the GUI the import finished but not as planned, so it
            # never shows a plain "Import complete".
            degraded=1 if (recovered_count or source_remains_paths) else 0,
        )

    elif args.lightroom is not None:
        # ================================================================
        # --- Lightroom Mode (non-import): existing behavior unchanged ---
        # ================================================================
        input_dest_dirs = set()
        collision_notified = set()
        stacked_outputs = find_stack_output_candidates()

        claimed_input_stems = set()
        processed_stems_for_remaining = set()

        move_operations = []
        expected_moves_per_stem = defaultdict(int)
        successful_moves_per_stem = defaultdict(int)
        lightroom_moves_attempted = 0

        stack_output_order = sorted(stacked_outputs, reverse=True)
        for output_index, output_stem in enumerate(stack_output_order):
            if output_stem in claimed_input_stems:
                # An earlier stack already took this frame as one of its
                # inputs; treating it as an output too would rename a file
                # that is already queued to move somewhere else.
                continue

            output_data = file_db[output_stem]
            jpg_record = output_data["files"].get("jpg")
            if not jpg_record:
                continue

            stack_outputs_seen += 1

            orig_jpg_path = jpg_record["path"]
            output_mtime = get_file_mtime(jpg_record, args.verbose)
            output_filename = os.path.basename(orig_jpg_path)

            if args.debug_stacks:
                print(f"\n--- Debugging Stack for Output: {output_filename} ---")
                print(f"  - Output JPG: '{output_filename}' (mtime: {output_mtime})")

            metadata = stack_metadata_for_record(output_data)
            metadata_confirmed = metadata.state == StackMetadataState.FOCUS_STACK
            numeric_info = output_data.get("numeric")
            potential_inputs = []
            too_many_in_burst = False
            inputs_not_all_raw_backed = False

            if metadata_confirmed:
                expected_count = metadata.frame_count or 0
                if numeric_info:
                    prefix = numeric_info["prefix"]
                    output_num = numeric_info["num"]
                    sequence, sequence_dirs = get_stack_sequence(output_data, prefix)
                    idx = bisect_left(sequence, (output_num, ""))
                    potential_inputs, missing_metadata_inputs = (
                        scan_metadata_stack_inputs(
                            sequence,
                            idx,
                            output_num,
                            expected_count,
                            output_mtime,
                            claimed_input_stems,
                            output_data.get("relative_dir", "."),
                        )
                    )
                else:
                    missing_metadata_inputs = expected_count
                is_valid_stack = True
                if missing_metadata_inputs:
                    print(
                        f"Warning: camera metadata confirms '{output_filename}' is a "
                        f"{expected_count}-frame focus stack, but "
                        f"{missing_metadata_inputs} expected source frame(s) are unavailable. "
                        "The confirmed output and available consecutive inputs will still be sorted."
                    )
            else:
                if not numeric_info:
                    if args.debug_stacks:
                        print("  - Stack REJECTED: Output JPG has no numeric stem.")
                    continue
                prefix = numeric_info["prefix"]
                output_num = numeric_info["num"]
                sequence, sequence_dirs = get_stack_sequence(output_data, prefix)
                if not sequence:
                    continue
                idx = bisect_left(sequence, (output_num, ""))
                if idx == 0 or output_mtime is None:
                    continue
                potential_inputs, too_many_in_burst, inputs_not_all_raw_backed = (
                    scan_stack_inputs(
                        sequence,
                        idx,
                        output_num,
                        output_mtime,
                        output_data,
                        claimed_input_stems,
                    )
                )
                is_valid_stack = (
                    MIN_STACK_INPUT_FRAMES
                    <= len(potential_inputs)
                    <= MAX_STACK_INPUT_FRAMES
                    and not too_many_in_burst
                    and not inputs_not_all_raw_backed
                )

            if args.debug_stacks and numeric_info:
                print(f"  - Numeric Stem Info: prefix='{prefix}', number={output_num}")
                if len(sequence_dirs) > 1:
                    print(
                        "  - Sequence includes adjacent camera folders: "
                        + ", ".join(sequence_dirs)
                    )

            if args.debug_stacks:
                print(
                    f"  - Final Decision: {'ACCEPTED' if is_valid_stack else 'REJECTED'}"
                )
                if not metadata_confirmed and not (
                    MIN_STACK_INPUT_FRAMES
                    <= len(potential_inputs)
                    <= MAX_STACK_INPUT_FRAMES
                ):
                    print(
                        f"    - Reason: Found {len(potential_inputs)} inputs, but requires "
                        f"{MIN_STACK_INPUT_FRAMES}-{MAX_STACK_INPUT_FRAMES}."
                    )
                if not metadata_confirmed and too_many_in_burst:
                    print(
                        "    - Reason: Burst safety check failed (likely a focus bracket)."
                    )
                if not metadata_confirmed and inputs_not_all_raw_backed:
                    print("    - Reason: Inferred input frames are not all RAW-backed.")
                print("--- End Debugging Stack ---")

            if is_valid_stack:
                for input_stem in potential_inputs:
                    claimed_input_stems.add(input_stem)

                output_move_success = False

                if not is_already_processed(output_filename):
                    stem_only, ext = os.path.splitext(output_filename)
                    new_filename = create_new_filename(stem_only, ext, args.prefix)
                    out_files = {
                        "jpg": {"basename": new_filename, "path": orig_jpg_path}
                    }
                    try:
                        counter, chosen = pick_unique_basenames_for_stem(
                            dest_dir, out_files, args.force, args.dry_run
                        )
                    except DestinationNameExhausted as exhausted:
                        name_exhausted_count += 1
                        failed_count += 1
                        print(
                            f"Error: cannot rename stacked output "
                            f"'{output_filename}': {exhausted}. It is left in "
                            "place; nothing was overwritten."
                        )
                        continue
                    chosen_name = chosen.get("jpg", new_filename)
                    dest_path = os.path.join(dest_dir, chosen_name)
                    if counter > 1:
                        key = (dest_dir, output_filename)
                        if key not in collision_notified:
                            collision_notified.add(key)
                            print_collision_rename_notice(
                                dest_dir,
                                output_filename,
                                [(new_filename, chosen_name)],
                                args.dry_run,
                            )

                    try:
                        success, _ = safe_file_operation(
                            "move",
                            orig_jpg_path,
                            dest_path,
                            "renaming",
                            args.force,
                            args.dry_run,
                        )
                    except KeyboardInterrupt:
                        interrupted = True
                        # Queued input moves are never started once we break
                        # out.  The remaining candidates are reported separately
                        # because only some of them would become operations.
                        interrupted_remaining = len(move_operations)
                        unprocessed_output_candidates = (
                            len(stack_output_order) - output_index
                        )
                        print(
                            "\nInterrupted by user. No new operations will be "
                            "started; completed renames and moves were left in "
                            "place and Stackcopy can be safely run again."
                        )
                        break
                    if success:
                        # Note: we do not mutate jpg_record["basename"] in-place here (per global rule)
                        processed_count += 1
                        if args.verbose or args.dry_run:
                            print(
                                format_action_message(
                                    operation_mode,
                                    output_filename,
                                    os.path.basename(dest_path),
                                    dest_dir,
                                    True,
                                    args.dry_run,
                                    bool(args.prefix),
                                )
                            )
                        output_move_success = True
                    else:
                        failed_count += 1
                        print(
                            f"Error: Failed to rename output file '{output_filename}'"
                        )
                else:
                    output_move_success = True

                if output_move_success:
                    processed_stems_for_remaining.add(output_stem)

                if output_move_success:
                    for input_stem in potential_inputs:
                        raw_record = file_db[input_stem]["files"].get("raw")
                        date_record = (
                            raw_record
                            or file_db[input_stem]["files"].get("ori")
                            or file_db[input_stem]["files"].get("jpg")
                        )
                        if not date_record:
                            continue

                        file_date = get_file_date(date_record, args.verbose)
                        if not file_date:
                            if args.verbose:
                                print(
                                    f"Warning: Could not determine date for '{input_stem}', skipping move."
                                )
                            continue

                        lightroom_dest_dir = os.path.join(
                            STACK_INPUT_DIR,
                            str(file_date.year),
                            file_date.strftime("%Y-%m-%d"),
                        )
                        stem_files = {
                            "jpg": file_db[input_stem]["files"].get("jpg"),
                            "raw": file_db[input_stem]["files"].get("raw"),
                            "ori": file_db[input_stem]["files"].get("ori"),
                        }
                        stem_files = {k: v for k, v in stem_files.items() if v}

                        try:
                            ensure_directory_once(
                                lightroom_dest_dir, created_dirs, args.dry_run
                            )
                        except OSError as directory_error:
                            failed_count += len(stem_files)
                            print(
                                f"Error creating destination directory "
                                f"'{lightroom_dest_dir}' for input stem "
                                f"'{input_stem}': {directory_error}"
                            )
                            print(
                                f"  {len(stem_files)} file(s) for '{input_stem}' "
                                "were left on the source."
                            )
                            continue

                        try:
                            counter, chosen = pick_unique_basenames_for_stem(
                                lightroom_dest_dir, stem_files, args.force, args.dry_run
                            )
                        except DestinationNameExhausted as exhausted:
                            name_exhausted_count += len(stem_files)
                            failed_count += len(stem_files)
                            print(
                                f"Error: cannot move input stem '{input_stem}': "
                                f"{exhausted}. Its files are left on the source; "
                                "nothing was overwritten."
                            )
                            continue
                        if counter > 1:
                            changes = []
                            for ft, fi in stem_files.items():
                                old = fi["basename"]
                                new = chosen.get(ft, old)
                                if new != old:
                                    changes.append((old, new))
                            key = (lightroom_dest_dir, input_stem)
                            if key not in collision_notified:
                                collision_notified.add(key)
                                print_collision_rename_notice(
                                    lightroom_dest_dir,
                                    input_stem,
                                    changes,
                                    args.dry_run,
                                )

                        for file_type in ["jpg", "raw", "ori"]:
                            file_info = file_db[input_stem]["files"].get(file_type)
                            if file_info:
                                src_path = file_info["path"]
                                if not os.path.exists(src_path):
                                    if args.verbose:
                                        print(
                                            f"Warning: File '{src_path}' missing at queue time, skipping."
                                        )
                                    continue

                                chosen_input_basename = chosen.get(
                                    file_type, file_info["basename"]
                                )
                                dest_path = os.path.join(
                                    lightroom_dest_dir, chosen_input_basename
                                )
                                move_operations.append(
                                    (
                                        src_path,
                                        dest_path,
                                        "moving input file",
                                        file_info["basename"],
                                        lightroom_dest_dir,
                                        input_stem,
                                    )
                                )
                                expected_moves_per_stem[input_stem] += 1

        # Execute collected moves for lightroom-only mode.  Skipped entirely if
        # Ctrl-C already stopped the detection/rename pass: no new operations
        # are started once the user has interrupted.
        if move_operations and not interrupted:
            ops_for_check = [(op[0], op[1], "move") for op in move_operations]
            confirm_if_low_space(ops_for_check, args.dry_run)

            if args.jobs > 1 and not args.dry_run:
                with ThreadPoolExecutor(max_workers=args.jobs) as executor:
                    future_to_op = {
                        executor.submit(
                            safe_file_operation,
                            "move",
                            src,
                            dst,
                            desc,
                            args.force,
                            args.dry_run,
                        ): (orig_name, ldest, inp_stem)
                        for src, dst, desc, orig_name, ldest, inp_stem in move_operations
                    }
                    accounted_futures: set = set()

                    def record_completed_move(future) -> None:
                        """Fold one finished future into the run counters."""
                        nonlocal total_bytes_moved, moved_input_count
                        nonlocal failed_count, lightroom_moves_attempted
                        nonlocal lightroom_source_remains_count
                        orig_name, ldest, inp_stem = future_to_op[future]
                        accounted_futures.add(future)
                        lightroom_moves_attempted += 1
                        try:
                            success, bytes_moved = future.result()
                        except Exception as e:
                            print(f"Error moving file '{orig_name}': {e}")
                            failed_count += 1
                            return
                        if success:
                            total_bytes_moved += bytes_moved
                            # The file is at its destination either way, so the
                            # stem still counts as fully placed; but a source
                            # still on the card was not moved, and must not be
                            # summarized as one.
                            if (
                                operation_outcome_of(success)
                                is OperationOutcome.COPIED_SOURCE_REMAINS
                            ):
                                lightroom_source_remains_count += 1
                            else:
                                moved_input_count += 1
                            input_dest_dirs.add(ldest)
                            successful_moves_per_stem[inp_stem] += 1
                            if args.verbose:
                                print(
                                    f"Moved input file '{orig_name}' to '{display_path(ldest)}'"
                                )
                        else:
                            failed_count += 1

                    try:
                        for future in as_completed(future_to_op):
                            record_completed_move(future)
                    except KeyboardInterrupt:
                        interrupted = True
                        # Drop queued work; already-running moves are atomic and
                        # are allowed to finish.
                        executor.shutdown(wait=True, cancel_futures=True)
                        # Ctrl-C can land between a worker finishing its move and
                        # the main thread consuming that future, and shutdown()
                        # lets in-flight moves finish.  Fold in every operation
                        # that actually completed so the partial summary counts
                        # it as done instead of "not started".
                        for pending_future in future_to_op:
                            if (
                                pending_future in accounted_futures
                                or pending_future.cancelled()
                                or not pending_future.done()
                            ):
                                continue
                            try:
                                record_completed_move(pending_future)
                            except KeyboardInterrupt:
                                # A worker that was itself interrupted never
                                # completed its move; it stays counted as
                                # started-but-unfinished.
                                pass
            else:
                try:
                    for (
                        src_path,
                        dest_path,
                        desc,
                        orig_name,
                        ldest,
                        inp_stem,
                    ) in move_operations:
                        lightroom_moves_attempted += 1
                        success, _ = safe_file_operation(
                            "move", src_path, dest_path, desc, args.force, args.dry_run
                        )
                        if success:
                            if (
                                operation_outcome_of(success)
                                is OperationOutcome.COPIED_SOURCE_REMAINS
                            ):
                                lightroom_source_remains_count += 1
                            else:
                                moved_input_count += 1
                            input_dest_dirs.add(ldest)
                            successful_moves_per_stem[inp_stem] += 1
                            if args.verbose or args.dry_run:
                                print(
                                    f"{'Would move' if args.dry_run else 'Moved'} input file '{orig_name}' to '{display_path(ldest)}'"
                                )
                        else:
                            failed_count += 1
                except KeyboardInterrupt:
                    interrupted = True

            if interrupted:
                interrupted_remaining = max(
                    0, len(move_operations) - lightroom_moves_attempted
                )
                print(
                    "\nInterrupted by user. No new operations will be started; "
                    "completed moves were left in place and Stackcopy can be "
                    "safely run again."
                )

        for stem, expected_count in expected_moves_per_stem.items():
            if successful_moves_per_stem[stem] == expected_count:
                processed_stems_for_remaining.add(stem)
            elif args.verbose:
                print(
                    f"Warning: Stem '{stem}' had partial move failure, leaving for 'remaining files' logic."
                )

    else:
        # --- Pre-flight disk check for Copy/Stackcopy ---
        # Skip for 'rename' mode as it is in-place (same filesystem).
        if operation_mode != "rename":
            ops_check_list = []

            for stem, data in file_db.items():
                if stem in ambiguous_stems:
                    continue
                if data.get("has_jpg") and not has_raw_like_companion(data):
                    jpg_record = data["files"].get("jpg")
                    if not jpg_record:
                        continue

                    filename = jpg_record["basename"]
                    if is_already_processed(filename):
                        continue

                    if target_date:
                        file_date = get_file_date(jpg_record, args.verbose)
                        if file_date is None or file_date != target_date:
                            continue

                    # Calculate actual destination path
                    dest_filename = filename
                    if operation_mode == "stackcopy" or args.prefix:
                        name_stem, ext = os.path.splitext(filename)
                        dest_filename = create_new_filename(name_stem, ext, args.prefix)

                    dest_path = os.path.join(dest_dir, dest_filename)

                    ops_check_list.append((jpg_record["path"], dest_path, "copy"))

            confirm_if_low_space(ops_check_list, args.dry_run)
        # --- End pre-flight check ---

        use_parallel_copy = (
            operation_mode in {"copy", "stackcopy"}
            and args.jobs > 1
            and not args.dry_run
        )

        if use_parallel_copy:
            with ThreadPoolExecutor(max_workers=args.jobs) as copy_executor:
                pending_copy_jobs = []
                for stem, data in file_db.items():
                    if stem in ambiguous_stems:
                        continue
                    # ... (logic to submit jobs)
                    if data.get("has_jpg") and not has_raw_like_companion(data):
                        # (The inner logic for submitting jobs remains the same)
                        jpg_record = data["files"].get("jpg")
                        if not jpg_record:
                            continue
                        jpg_path = jpg_record["path"]
                        filename = jpg_record["basename"]
                        name_stem, ext = os.path.splitext(filename)

                        if is_already_processed(filename):
                            if args.verbose:
                                print(
                                    f"Skipping '{filename}' because it already contains 'stacked'."
                                )
                            skipped_count += 1
                            continue

                        if target_date:
                            file_date = get_file_date(jpg_record, args.verbose)
                            if file_date is None or file_date != target_date:
                                continue

                        used_prefix = False

                        if operation_mode == "stackcopy":
                            new_filename = create_new_filename(
                                name_stem, ext, args.prefix
                            )
                            dest_path = os.path.join(dest_dir, new_filename)
                            used_prefix = True
                            future = copy_executor.submit(
                                safe_file_operation,
                                "copy",
                                jpg_path,
                                dest_path,
                                "copying",
                                args.force,
                                args.dry_run,
                            )
                            pending_copy_jobs.append(
                                {
                                    "future": future,
                                    "filename": filename,
                                    "dest_filename": new_filename,
                                    "dest_dir": dest_dir,
                                    "used_prefix": used_prefix,
                                }
                            )
                        elif operation_mode == "copy":
                            if args.prefix:
                                new_filename = create_new_filename(
                                    name_stem, ext, args.prefix
                                )
                                dest_path = os.path.join(dest_dir, new_filename)
                                used_prefix = True
                            else:
                                new_filename = filename
                                dest_path = os.path.join(dest_dir, filename)
                            future = copy_executor.submit(
                                safe_file_operation,
                                "copy",
                                jpg_path,
                                dest_path,
                                "copying",
                                args.force,
                                args.dry_run,
                            )
                            pending_copy_jobs.append(
                                {
                                    "future": future,
                                    "filename": filename,
                                    "dest_filename": new_filename,
                                    "dest_dir": dest_dir,
                                    "used_prefix": used_prefix,
                                }
                            )

                for job in pending_copy_jobs:
                    success = False
                    try:
                        success, bytes_copied = job["future"].result()
                        if success:
                            total_bytes_moved += bytes_copied
                            processed_count += 1
                        else:
                            failed_count += 1
                    except Exception as e:
                        print(f"Error processing '{job['filename']}': {e}")
                        failed_count += 1

                    if args.verbose or args.dry_run:
                        message = format_action_message(
                            operation_mode,
                            job["filename"],
                            job["dest_filename"],
                            job["dest_dir"],
                            success,
                            args.dry_run,
                            job["used_prefix"],
                        )
                        print(message)

        else:
            # Sequential processing logic (no ThreadPoolExecutor)
            for stem, data in file_db.items():
                if stem in ambiguous_stems:
                    continue
                if data.get("has_jpg") and not has_raw_like_companion(data):
                    jpg_record = data["files"].get("jpg")
                    if not jpg_record:
                        continue
                    jpg_path = jpg_record["path"]
                    filename = jpg_record["basename"]
                    name_stem, ext = os.path.splitext(filename)

                    if is_already_processed(filename):
                        if args.verbose:
                            print(
                                f"Skipping '{filename}' because it already contains 'stacked'."
                            )
                        skipped_count += 1
                        continue

                    if target_date:
                        file_date = get_file_date(jpg_record, args.verbose)
                        if file_date is None or file_date != target_date:
                            continue

                    used_prefix = False
                    success = None
                    dest_path = ""
                    new_filename = ""

                    if operation_mode == "rename":
                        new_filename = create_new_filename(name_stem, ext, args.prefix)
                        dest_path = os.path.join(dest_dir, new_filename)
                        used_prefix = bool(args.prefix)
                        success, _ = safe_file_operation(
                            "move",
                            jpg_path,
                            dest_path,
                            "renaming",
                            args.force,
                            args.dry_run,
                        )
                    elif operation_mode == "stackcopy":
                        new_filename = create_new_filename(name_stem, ext, args.prefix)
                        dest_path = os.path.join(dest_dir, new_filename)
                        used_prefix = True
                        success, _ = safe_file_operation(
                            "copy",
                            jpg_path,
                            dest_path,
                            "copying",
                            args.force,
                            args.dry_run,
                        )
                    elif operation_mode == "copy":
                        if args.prefix:
                            new_filename = create_new_filename(
                                name_stem, ext, args.prefix
                            )
                            dest_path = os.path.join(dest_dir, new_filename)
                            used_prefix = True
                        else:
                            new_filename = filename
                            dest_path = os.path.join(dest_dir, filename)
                        success, _ = safe_file_operation(
                            "copy",
                            jpg_path,
                            dest_path,
                            "copying",
                            args.force,
                            args.dry_run,
                        )

                    if success is not None:
                        if success:
                            processed_count += 1
                        else:
                            failed_count += 1

                        if args.verbose or args.dry_run:
                            message = format_action_message(
                                operation_mode,
                                filename,
                                os.path.basename(dest_path),
                                dest_dir,
                                success,
                                args.dry_run,
                                used_prefix,
                            )
                            print(message)

    # Print summary
    date_info = f" from {target_date}" if target_date else ""
    prefix_info = f" with prefix '{args.prefix}'" if args.prefix else ""

    if operation_mode == "lightroomimport":
        # Four mutually exclusive outcomes.  Every recognized file that was
        # acted on lands in exactly one of them:
        #
        #   normal    - placed where planned, and the source was removed
        #   recovered - placed at a fallback destination, source removed
        #   remains   - placed, but its source could not be removed
        #   failed    - never placed anywhere
        #
        # The per-category move counts already exclude source-remains files;
        # recovered_count does not, so that overlap is subtracted here.
        normal_placement_count = (
            moved_output_count + moved_input_count + remaining_moved_count
        )
        recovered_placement_count = recovered_count - recovered_source_remains_count
        source_remains_count = len(source_remains_paths)
        placed_count = (
            normal_placement_count + recovered_placement_count + source_remains_count
        )
        # "Imported" means the photo reached a destination *and* left the card.
        # A file whose source is still on the card is deliberately excluded and
        # reported on its own line below.
        imported_count = normal_placement_count + recovered_placement_count
        if interrupted:
            print(
                f"Import interrupted. Completed: {imported_count}; failed: {failed_count}; "
                f"remaining: {interrupted_remaining}."
            )
        elif args.dry_run:
            print(
                f"DRY RUN complete. {imported_count} files would be {past_tense_verb.lower()}."
            )
        else:
            throughput_info = ""
            if total_bytes_moved > 0:
                total_gb = total_bytes_moved / (1000**3)
                mbps = 0
                if exec_elapsed_time > 0:
                    mbps = (total_bytes_moved / (1000**2)) / exec_elapsed_time
                throughput_info = (
                    f"Data: {total_gb:.1f} GB at {mbps:.1f} MB/s average. "
                )

            import_action = "Copied" if args.leave_on_card else "Imported"
            source_note = "Sources left in place. " if args.leave_on_card else ""
            recovery_breakdown = (
                f", {recovered_placement_count} recovered to the Lightroom hierarchy"
                if recovered_placement_count
                else ""
            )
            # The breakdown sums to imported_count exactly: stacked outputs,
            # stack inputs and remaining files are the normal placements, plus
            # the recoveries whose sources were removed.
            print(
                f"Done. {import_action} {imported_count} files in {exec_elapsed_time:.1f}s. "
                f"{source_note}"
                f"Breakdown: {len(moved_stack_groups)} {'stack' if len(moved_stack_groups) == 1 else 'stacks'} "
                f"({moved_output_count} stacked outputs, {moved_input_count} input files), "
                f"{remaining_moved_count} remaining{recovery_breakdown}. "
                f"{throughput_info}Failures: {failed_count}."
            )
            if source_remains_count or recovered_count or failed_count:
                print(
                    f"\nFiles safely placed: {placed_count}"
                    f"\n  Imported normally: {normal_placement_count}"
                    f"\n  Recovered to fallback destination: "
                    f"{recovered_placement_count}"
                    f"\n  Copied successfully but source could not be removed: "
                    f"{source_remains_count}"
                    f"\nFailures: {failed_count}"
                )
            if primary_failure_count:
                print(
                    f"Recovery: {primary_failure_count} primary placement failures; "
                    f"{recovered_count} recovered; {failed_count} unrecovered."
                )
            if recovered_count:
                print(
                    f"\nImport completed with recovery.\n"
                    f"{recovered_count} file(s) could not be placed as planned "
                    "and were recovered to:"
                )
                for recovery_dir in sorted(recovery_dest_dirs):
                    print(f"  {recovery_dir}")
                print("No data was lost, but manual review is recommended.")

    elif operation_mode == "lightroom" and interrupted:
        # Partial summary: never claim the run completed.
        print(
            f"\nLightroom processing interrupted. Renamed {processed_count} stacked "
            f"output(s) and moved {moved_input_count} input file(s); "
            f"failed: {failed_count}; queued moves not started: "
            f"{interrupted_remaining}."
        )
        if lightroom_source_remains_count:
            print(
                f"{lightroom_source_remains_count} input file(s) reached the "
                "destination but their sources could not be removed; they are "
                "listed below and are not counted as moved."
            )
        if unprocessed_output_candidates:
            print(
                f"{unprocessed_output_candidates} stacked-output candidate(s) were "
                "left unprocessed."
            )
        print(
            "Completed operations were left in place and unstarted files were "
            "left untouched. Re-running Stackcopy is safe."
        )
        if input_dest_dirs:
            print("Input files moved to:")
            for d in sorted(input_dest_dirs):
                print(f"  - {d}")
    elif args.dry_run:
        # Custom summary for dry-run
        if operation_mode == "rename":
            print(
                f"\nDRY RUN: Would rename {processed_count} JPG files{prefix_info} without corresponding raw files in '{dest_dir}'."
            )
        elif operation_mode == "lightroom":
            print(
                f"\nDRY RUN: Would process {stack_outputs_seen} stacked JPG files"
                f"{prefix_info} in '{src_dir}' (renaming {processed_count} of them)."
            )
            print(
                f"Input sequences not all RAW-backed skipped: {inputs_not_all_raw_backed_skipped}"
            )
            print(
                f"DRY RUN: Would move {moved_input_count} input files (JPG, RAW, and ORI) to:"
            )
            for d in sorted(input_dest_dirs):
                print(f"  - {d}")
        elif operation_mode == "stackcopy":
            print(
                f"\nDRY RUN: Would copy and rename {processed_count} JPG files{prefix_info} without corresponding raw files to the '{dest_dir}' directory."
            )
        else:  # copy mode
            action_desc = "copy and rename" if args.prefix else "copy"
            print(
                f"\nDRY RUN: Would {action_desc} {processed_count} JPG files{prefix_info}{date_info} without corresponding raw files to '{dest_dir}'."
            )
    else:
        # Normal summary
        if operation_mode == "rename":
            print(
                f"\nDone. Renamed {processed_count} JPG files{prefix_info} without corresponding raw files in '{dest_dir}'."
            )
        elif operation_mode == "lightroom":
            print(
                f"\nDone. Processed {stack_outputs_seen} stacked JPG files"
                f"{prefix_info} in '{src_dir}' (renamed {processed_count})."
            )
            print(
                f"Input sequences not all RAW-backed skipped: {inputs_not_all_raw_backed_skipped}"
            )
            print(f"Moved {moved_input_count} input files (JPG, RAW, and ORI) to:")
            for d in sorted(input_dest_dirs):
                print(f"  - {d}")
            if lightroom_source_remains_count:
                print(
                    f"{lightroom_source_remains_count} input file(s) reached the "
                    "destination but their sources could not be removed; they are "
                    "listed below and are not counted as moved."
                )
        elif operation_mode == "stackcopy":
            print(
                f"\nDone. Copied and renamed {processed_count} JPG files{prefix_info} without corresponding raw files to the '{dest_dir}' directory."
            )
        else:  # copy mode
            action_desc = "Copied and renamed" if args.prefix else "Copied"
            print(
                f"\nDone. {action_desc} {processed_count} JPG files{prefix_info}{date_info} without corresponding raw files to '{dest_dir}'."
            )

    if source_remains_paths:
        print(
            f"\nSources still in place after a successful copy: "
            f"{len(source_remains_paths)}"
        )
        print(
            "These files are safely at their destination, but their originals "
            "were not removed:"
        )
        for remaining_source in source_remains_paths:
            print(f"  {remaining_source}")
        print(
            "Re-running is safe: the matching destination files are recognized "
            "and not duplicated."
        )

    if forced_overwrite_paths:
        label = (
            "Existing files that would be overwritten by --force"
            if args.dry_run
            else "Existing files overwritten by --force"
        )
        print(f"\n{label}: {len(forced_overwrite_paths)}")

    if skipped_count > 0:
        print(f"Skipped {skipped_count} files that were already processed.")

    if ambiguous_file_count:
        print(
            f"\nAmbiguous stems left untouched: {len(ambiguous_stems)} "
            f"({ambiguous_file_count} files). Rename or separate the files "
            "listed above, then run Stackcopy again."
        )

    if unrecognized_extensions:
        unrecognized_count = sum(unrecognized_extensions.values())
        print(f"Unrecognized files left on source: {unrecognized_count}")
        for extension, count in sorted(unrecognized_extensions.items()):
            print(f"  {extension}: {count}")

    if failed_count > 0:
        print(f"Failed to process {failed_count} files.")

    if name_exhausted_count > 0:
        outcome = "would remain on" if args.dry_run else "were left on"
        print(
            f"No collision-free destination name could be found for "
            f"{name_exhausted_count} file(s); they {outcome} the source. "
            "Free up the conflicting destination names and run again."
        )

    if interrupted:
        sys.exit(130)

    # Return non-zero status if any execution failures occurred (excluding
    # dry-run), and also for outcomes that are not failures but are not an
    # ordinary success either.  Exhausted destination names and ambiguous
    # stems always fail the run, dry runs included: the import cannot be
    # completed as planned and must not report success.
    #
    # "Degraded" means the files are safe but the run did not do what it set
    # out to do - something was recovered to a fallback destination, or a copy
    # succeeded while its source stayed on the card.  Reporting either as a
    # plain exit 0 would tell the user their card is ready to format.
    degraded = bool(recovered_count) or bool(source_remains_paths)
    if (
        name_exhausted_count > 0
        or ambiguous_file_count > 0
        or degraded
        or (not args.dry_run and failed_count > 0)
    ):
        if args.lightroomimport is not None and partial_failures_found:
            print(
                "\nWARNING: Some stems partially failed. Check logs above for details."
            )
        sys.exit(1)


if __name__ == "__main__":
    main()
