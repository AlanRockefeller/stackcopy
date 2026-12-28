"""Copies off a card must use large reads, and stay safe when a read fails.

On Linux, shutil.copyfile() uses sendfile() between filesystems, which limits
each request to the device's readahead window (128 KiB by default).  On an SD
reader that costs about a third of the speed.  Nothing here needs a real card
or a second filesystem: device numbers and the platform are mocked.
"""

import errno
import io
import os
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import stackcopy  # noqa: E402

from test_final_reliability_pass import files_under, write_file  # noqa: E402

# The largest request common SD hosts accept.  Smaller reads waste the bus.
LARGEST_CARD_REQUEST = 512 * 1024


class LargeReadCopyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.src = root / "card" / "PC277552.ORF"
        self.dest = root / "dest" / "PC277552.ORF"
        write_file(self.src, b"irreplaceable", datetime(2026, 12, 27, 12))
        self.dest.parent.mkdir(parents=True)

    def environment(self, *, platform="linux", same_device=False):
        """Pretend to be on ``platform`` with the card on its own device."""
        real_stat = os.stat
        card = str(self.src.parent)

        def fake_stat(path, *args, **kwargs):
            result = real_stat(path, *args, **kwargs)
            if args or kwargs or not isinstance(path, (str, os.PathLike)):
                return result
            on_card = os.fspath(path).startswith(card)
            fields = {n: getattr(result, n) for n in dir(result) if n[:3] == "st_"}
            fields["st_dev"] = 1 if same_device or on_card else 2
            return SimpleNamespace(**fields)

        return (
            mock.patch.object(stackcopy.sys, "platform", platform),
            mock.patch.object(stackcopy.os, "stat", side_effect=fake_stat),
        )

    def copy(self, **environment):
        """Run the copy; return how often shutil.copyfile() did the work."""
        platform, stat = self.environment(**environment)
        with (
            platform,
            stat,
            mock.patch.object(
                stackcopy.shutil, "copyfile", wraps=stackcopy.shutil.copyfile
            ) as copyfile,
        ):
            stackcopy._copy_file_contents(str(self.src), str(self.dest))
        return copyfile.call_count

    def test_card_reads_are_large_enough_to_fill_a_request(self):
        self.src.write_bytes(os.urandom(3 * LARGEST_CARD_REQUEST))
        read_sizes = []

        class RecordingFile(io.FileIO):
            def readinto(self, buffer):
                read_sizes.append(len(buffer))
                return super().readinto(buffer)

        def recording_open(path, mode="r", *args, **kwargs):
            if mode == "rb":
                return RecordingFile(path, mode)
            return open(path, mode, *args, **kwargs)

        with mock.patch.object(
            stackcopy, "open", create=True, side_effect=recording_open
        ):
            self.assertEqual(self.copy(), 0)

        self.assertTrue(read_sizes)
        self.assertGreaterEqual(min(read_sizes), LARGEST_CARD_REQUEST)
        self.assertEqual(self.dest.read_bytes(), self.src.read_bytes())

    def test_contents_survive_around_the_buffer_boundary(self):
        size = stackcopy._COPY_BUFFER_SIZE
        for length in (0, 1, size - 1, size, size + 1, 2 * size + 7):
            with self.subTest(length=length):
                data = os.urandom(length)
                self.src.write_bytes(data)
                self.assertEqual(self.copy(), 0)
                self.assertEqual(self.dest.read_bytes(), data)

    def test_same_filesystem_copies_can_still_be_cloned(self):
        self.assertEqual(self.copy(same_device=True), 1)
        self.assertEqual(self.dest.read_bytes(), b"irreplaceable")

    def test_other_platforms_keep_their_native_copy(self):
        for platform in ("darwin", "win32"):
            with self.subTest(platform=platform):
                self.assertEqual(self.copy(platform=platform), 1)
                self.assertEqual(self.dest.read_bytes(), b"irreplaceable")

    @unittest.skipUnless(hasattr(os, "mkfifo"), "needs named pipes")
    def test_a_named_pipe_is_refused_instead_of_blocking(self):
        self.src.unlink()
        os.mkfifo(self.src)
        # If the check is lost, fail here rather than hang on opening the pipe.
        with mock.patch.object(
            stackcopy, "open", create=True, side_effect=AssertionError("opened a pipe")
        ), self.assertRaises(stackcopy.shutil.SpecialFileError):
            self.copy()
        self.assertFalse(self.dest.exists())

    def test_a_card_that_fails_mid_file_keeps_the_source_and_leaves_nothing(self):
        self.src.write_bytes(os.urandom(2 * stackcopy._COPY_BUFFER_SIZE))
        original = self.src.read_bytes()

        class FailingFile(io.FileIO):
            reads = 0

            def readinto(self, buffer):
                self.reads += 1
                if self.reads > 1:
                    raise OSError(errno.EIO, "Input/output error")
                return super().readinto(buffer)

        def failing_open(path, mode="r", *args, **kwargs):
            if mode == "rb" and os.fspath(path) == str(self.src):
                return FailingFile(path, mode)
            return open(path, mode, *args, **kwargs)

        platform, stat = self.environment()
        with (
            platform,
            stat,
            mock.patch.object(stackcopy, "open", create=True, side_effect=failing_open),
            self.assertRaises(OSError) as raised,
        ):
            stackcopy._atomic_copy2(str(self.src), str(self.dest), durable=True)

        self.assertEqual(raised.exception.errno, errno.EIO)
        self.assertEqual(self.src.read_bytes(), original)
        self.assertEqual(files_under(self.dest.parent), {})


if __name__ == "__main__":
    unittest.main()
