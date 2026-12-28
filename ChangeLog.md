# Change Log

## **1.6.5 - 2026-12-28**

- **Imports from a card are faster on Linux.** Stackcopy now reads the card in
  larger blocks, which suits SD card readers better.
- **Tiny text on high-resolution Linux screens is explained.** Some Python
  installations, including the ones uv downloads, come with a version of Tk
  that can only draw small, fixed-size text. Stackcopy now says so at startup
  and draws its buttons in a way that still works. The README explains which
  Python to use, and how to set the size with `STACKCOPY_UI_SCALE`.
- **Outlined buttons are readable in light mode.** Their labels were
  almost white on a light background.
- **Clearer help when CustomTkinter is missing.** Many Linux distributions and
  Homebrew don't allow installing Python packages system-wide. Stackcopy now
  shows the commands for a virtual environment instead of a `pip` command that
  would be refused.
- **Stackcopy has its own window name on Linux,** so a dock or taskbar can show
  its icon instead of a generic one.
- **The Windows app now includes ExifTool 13.71.** It was 13.59.
- **Python 3.14 can build the Mac and Windows apps.** The build also starts
  each finished app and checks that it keeps running.

## **1.6.4 - 2026-11-25**

- **"Stop after this file" now really waits for the file to finish.** It used
  to stop the import in the middle of a copy. That left a half-copied temporary
  file in the Lightroom folder, which could be several gigabytes for a video.
  Now the current file is finished and nothing new is started. Closing the
  window during an import does the same. If the import hasn't started copying
  yet, it still stops right away.
- **File names that differ only in upper and lower case are now matched.**
  `IMG_1234.JPG` and `img_1234.orf` are treated as the same photo, so the JPG
  is filed with its RAW. If a card has two files of the same type whose names
  differ only in case, Stackcopy reports them and leaves them on the card.
- **Hidden macOS `._` files are no longer imported as photos.** A card that has
  been used on a Mac often has these small metadata files. They used to be
  copied into the Lightroom folder, sent to ExifTool, and could cause a false
  "JPG-only import" warning. They now stay on the card.
- **Trash and search-index folders on the card are skipped.** Folders like
  `.Trashes`, `.Trash-1000`, `$RECYCLE.BIN` and `.Spotlight-V100` are not
  imported. They also no longer stop Stackcopy from saying the card is empty
  after an import.
- **Stacked photos with a numbered name are not renamed twice.** Files such as
  `P8081888 stacked__2.JPG` are now recognised as already processed.
- **A photo's RAW and JPG stay in the same date folder when an interrupted
  import is recovered.** Recovery used to date each file on its own, so a photo
  taken around midnight could be split across two folders.
- **Stackcopy warns when ExifTool skips files.** If ExifTool did not report on
  some files, for example because of unusual characters in a folder name on
  Windows, those files used to lose their stack information without any notice.
- **Fixed the Windows GUI failing to import when the destination folder name
  has characters such as Chinese or Cyrillic letters.**
- **"Continue import" shows the right numbers.** The counters and copy speed
  used to count the whole card instead of only what was left to do.
- **Pressing Start right after choosing a card no longer runs a preview and an
  import at the same time.**
- **A preview no longer asks "Proceed anyway?" when the destination is low on
  space.** Nothing is moved during a preview, so there is nothing to proceed
  with.
- **"Check for Updates" always answers.** Clicking it while the automatic
  check at startup was still running used to show nothing.
- **An unexpected error while reading the import's progress no longer leaves
  the window stuck showing an import that has ended.**
- **Error messages at startup on Linux show `&` and `<` correctly.**
- **Update checks no longer rely only on the computer's own security
  certificates.** The Mac and Windows apps now include their own copy of the
  standard certificate list as well, so the check should work on Macs whose
  Python setup can't find the system certificates.
- **Update checks are safer.** A malformed release link can no longer open a
  page outside the Stackcopy releases. A wrong date in the settings file far in
  the future no longer stops automatic update checks.
- **Pressing Ctrl-D at the `-i` confirmation prompt** now means "no" instead of
  showing a Python error.

## **1.6.3 - 2026-11-22**

- The GUI's import button remains available while the initial card scan is
  running. Starting then safely hands the work to the import's own scan instead
  of leaving an unexplained disabled button. The action area now also says that
  destination space is checked before any file moves.
- After cancelling an import or declining a low-space warning, the GUI now
  offers a clear retry/continue action. It also keeps the Lightroom-folder
  button available after a cancelled or space-blocked import so completed files
  and the destination can be inspected.
- If an import stops partway because the card was disconnected or the camera
  ran out of battery, the GUI now offers a **Continue import** button instead
  of only "Import another card". When the card is gone, the result says so and
  asks you to reconnect it before continuing. Files that were already copied
  are recognized and skipped. Failed previews offer **Retry preview** in the
  same way. A **Change import settings** button sits beside it, so you can
  still pick a different card or folder.
- **Continuing an interrupted import keeps each stack together.** Imports move
  the oldest files first. If the card dropped out partway through a stack that
  was found from file names and timing (not from camera stack metadata), the
  re-run could see too few frames left on the card. It then filed the rest of
  the stack, and the stacked JPG, as ordinary photos. Stackcopy now counts the
  frames the earlier run already moved into the stack-input folder. They have
  to match exactly by name and pass the usual timing rules. The rest of the
  stack then goes where an uninterrupted import would have put it.

## **1.6.2 - 2026-10-10**

- **Card scans are much faster.** Stackcopy uses ExifTool to read the stack information in each JPEG, and it used to do that one batch at a time on a single CPU core. It now runs several ExifTool processes at once. On an 8-core laptop, a card with about 2,000 JPEGs now scans in under 10 seconds instead of about 30.
- **Move Files no longer scans the card a second time.** The GUI remembers what the preview scan read from each JPEG, so the import gets going almost right away. Any file that changed after the preview is read again. The GUI only keeps this for as long as it is open, and forgets it whenever a card is inserted or removed, so a different card with the same file names is always read fresh.
- **You can see what the scan is doing.** While it runs, the GUI shows how many photos and videos it found and how many JPEGs it has checked for camera stacks so far, and the progress bar fills up as it goes.
- **Picking a different card or folder during a scan now stops the old scan's ExifTool processes** on Linux and macOS. They used to keep running in the background until they finished.
- **The time remaining estimate is based on data copied, not files.** It used to divide the time so far by the number of files done, so large videos and RAW files threw it off, and so did the time spent scanning. It now uses the average copy speed since the first file started. It shows up after 15 seconds and five files, and it isn't shown for previews.
- **The GUI finds your camera card on its own.** If a card with a DCIM folder is plugged in, Stackcopy picks it as the source when it starts, or when you insert the card while the window is open. A card that is plugged in wins over the folder you used last time.
- **The GUI is sized properly on Linux HiDPI screens.** Stackcopy reads `GDK_SCALE`, `QT_SCALE_FACTOR` or the X11 `Xft.dpi` setting. Set `STACKCOPY_UI_SCALE` to pick a size yourself. The folder picker on X11 is bigger too, since Tk's default one is tiny.
- **Added Tk install instructions for Arch Linux** (`sudo pacman -S tk`) to the README and to the message shown when Tk is missing.
- **Changing a destination folder no longer rescans the card.** The preview of where files will go, including the list of dated folders, updates right away from the scan that already ran. If you change a folder while a scan is running, the finished scan shows the new folder. Imports still check the card and the destinations before moving anything.
- **Opening the Lightroom folder works properly on Linux when Stackcopy runs from a Python virtual environment.** The file manager used to inherit Stackcopy's Python settings, which could make Nautilus show "No module named 'gi'" errors. Stackcopy now opens the folder without those settings.

## **1.6.1 - 2026-09-21**

- **The Lightroom destination and stack-input folder no longer have to be different.** The GUI used to refuse to start if you pointed both at the same folder. Pointing them at the same place is a fine way to use Stackcopy as a plain, reorganizing photo importer: stack inputs and everything else land in the same dated folders, and stacked outputs still get their renamed " stacked" suffix.
- **Fixed ExifTool not being found on macOS even when it was installed.** A Stackcopy.app launched from Finder does not inherit the shell's PATH, so a Homebrew ExifTool (Apple Silicon's `/opt/homebrew/bin` or Intel's `/usr/local/bin`) or a MacPorts one (`/opt/local/bin`) was invisible even though it worked fine from Terminal. Stackcopy now checks those known install locations directly when PATH lookup comes up empty.
- **When more than one ExifTool is found, Stackcopy now uses the most capable one** instead of stopping at the first one it finds, so a newer install is no longer shadowed by an older one found earlier.

## **1.6.0**

- **The GUI now shows every folder your photos will go into.** If a card holds photos from more than one day, each day gets its own dated folder. The GUI used to show only the newest one. It now says how many dates and folders there are, and you can click to see the full list before you import.
- **Redesigned the GUI around a preview-first workflow.** Stackcopy now scans the card before importing, shows what it found and where each type of file will go, provides clearer **Move**, **Copy**, and **Preview** choices, and shows useful progress, ETA, counters, and safe-stop controls while importing.
- **Much better Olympus/OM System focus-stack detection.** When ExifTool is available, Stackcopy reads the camera's own stack metadata to identify stacked photos and their exact frame counts. This also handles stacks with missing RAW files, incomplete inputs, or more than 15 frames better than the old heuristic. The existing detection method remains as a fallback.
- **ExifTool is now included with the Windows app**, so current OM System stack detection works without installing anything extra. macOS and source installations clearly report when ExifTool is missing or too old.
- **Added update notifications to the GUI.** Stackcopy can tell you when a newer version is available, with options to skip it or be reminded later. It doesn't download or install updates automatically.
- **Improved support for camera-card contents.** Olympus/OM `.ORI` files are preserved correctly, unrecognized files are clearly reported and left on the card, and conflicting files such as an `.ORF` and `.DNG` with the same name are left untouched rather than guessed at.
- **The GUI now flags non-photo files on the card.** Alongside the photo and video count, Stackcopy lists other files it found and won't import (documents, archives, audio, and the like), so you can copy anything you want to keep before formatting. Tiny camera-generated files such as folder catalogs, print marks, and thumbnails are ignored, and Stackcopy suggests formatting the card in the camera for a clean file structure and longer card life.
- **Made file moves and overwrites substantially safer.** Stackcopy now protects against destination files changing during an import, accidental same-file operations, case-only path differences, and other edge cases that could previously overwrite or remove the wrong file. When safety cannot be verified, it keeps the source instead.
- **Made cross-drive/card moves safer.** Stackcopy verifies that a copied file is safely written before deleting the original, and no longer reports a move as successful when the destination was copied but the source could not be removed.
- **Improved interrupted and partially failed imports.** Ctrl-C stops cleanly, completed work is preserved, re-running is safe, and recovered files or other incomplete outcomes are clearly distinguished from a fully successful import.
- **Fixed several stack-sorting edge cases**, including stacks crossing camera folders, unrelated frames being borrowed from a previous folder, companion files being split across date folders, unsafe source/destination overlap, invalid timestamps, and exhausted collision filenames.

## **1.5.9 - 2026-08-24**

### Fixed

- Fixed `--today`, `--yesterday`, and `--date` filtering in `--lightroomimport` so it applies consistently to photos, RAW+JPG pairs, and videos using filesystem modification dates.
- Keep detected stacks together when date filtering, even when individual stack input frames cross a midnight/date boundary.
- Fixed parallel copy result handling so failed operations are no longer incorrectly counted as successful.
- Fixed transferred-byte and throughput accounting for parallel Lightroom and copy operations.
- Improved Lightroom import summaries to report the number of actual stacks along with stacked outputs, input files, and remaining files.
- Added regression tests for date-filtered imports, stack boundary handling, collisions, repeat imports, `--leave-on-card`, sequential Lightroom imports, and parallel worker results.

### Documentation

- Clarified Lightroom import ordering, date handling, worker defaults, RAW-backed stack detection, re-run behavior, and atomic/cross-filesystem file handling.

## **1.5.8 - 2026-07-13**

- Fixed a false-positive stack detection when a JPG-without-RAW candidate appears near the beginning of a long focus bracket and an older photo breaks the backward burst probe.
- Stack detection now checks for a tight burst continuing immediately after an otherwise valid output candidate.
- Inputs already claimed by a later valid stack remain a boundary, so rapid consecutive in-camera stacks are not mistaken for one long focus bracket.

## **1.5.7 - 2026-06-19**

- Added `--version` so installed copies can report their exact Stackcopy version.
- Clarified stack-detection warnings when inferred input frames are not all RAW-backed.
- Documented the stack-detection control flags and updated release metadata.

## **1.5.6 - 2026-06-10**

- Add a GUI that should work on Windows, macOS and Linux. The GUI is only for the Lightroomimport workflow, which I assume is what most people want anyway.
- The GUI now remembers the last source, Lightroom destination, and stack-input folder and suggests them as defaults on the next launch.

## **1.5.5 - 2026-06-08**

- `--lightroomimport` now treats supported video files like single-shot photos and moves them to the same dated Lightroom import directory.
- Added video extension support for `.mov`, `.mp4`, `.m4v`, `.avi`, `.mts`, `.m2ts`, `.mpg`, `.mpeg`, and `.wmv`.
- `--lightroomimport` now scans the source directory recursively, so passing a camera `DCIM` folder processes all camera subfolders.
- The recursive scan skips its own destination directories, so it no longer re-imports already-sorted photos when the Lightroom or stack-input folders live under the source.
- An unreadable subdirectory is now reported and skipped instead of aborting the whole import.
- A file whose source and destination resolve to the same file is now a no-op instead of being deleted.

## \*\*1.5.4 - 2026-04-10

- Improved Windows support.
- Warn the user of slow speeds if using WSL across drives.
- Show transfer speeds in the summary line.

## \*\*1.5.3 - 2026-03-26

### Changed

- `--lightroomimport` now plans all moves first, then moves files oldest-first by photo time (mtime). This replaces the previous approach where moves happened during detection.
- `--lightroomimport` always runs sequentially (ignores `--jobs`) to guarantee oldest-first ordering.
- The summary now prints before any files are moved, showing what was found and what will happen.

### Added

- `-i` / `--interactive` flag: shows a summary and asks for confirmation before moving files. Only applies to `--lightroomimport`. Default behavior still proceeds automatically.
- The summary now reports accepted and rejected stack counts, file counts by category, time range, and destination directories.
- Rejection breakdown available with `--debug-stacks`.

## **[1.5.2] - 2026-01-31**

### Added

- **Pre-flight disk space safety checks** for operations that write to a destination filesystem:
  - Before executing **cross-device moves** in Lightroom/Lightroom Import modes.
  - Before moving **"remaining files"** into the Lightroom import directory structure.
  - Before **copy/stackcopy** operations (including correct destination filename calculation when `--prefix` or `--stackcopy` is used).
- **User confirmation prompt** when the destination filesystem is low on space, showing:
  - Current free space, estimated required space for the pending operations, estimated free space after, and a reserve threshold.
  - "Overflow by X" messaging when the operation would exceed available space.
- **Filesystem confirmation cache** to avoid prompting repeatedly for the same destination device during a single run.

### Safety

- If disk space is low and the process is running without an interactive TTY, stackcopy now **refuses to proceed** rather than risking partial transfers.

## **[1.5.1] - 2026-01-26**

- Added collision-safe naming for Lightroom/Lightroom Import moves: if a destination filename already exists, Stackcopy appends a shared `__N` suffix (keeps JPG+RAW paired) instead of overwriting.
- Always prints a brief notice when a rename happens due to a destination collision (even without `--verbose`), usually caused by camera/card counter resets.
- Improved "remaining files" handling by grouping moves per destination folder and keeping in-memory paths/basenames consistent after moves.

## **[1.5] - 2026-01-19**

- **Dynamic Stack Detection**:
  - Implemented dual-threshold logic:
    - `MAX_OUTPUT_LAG_SECONDS` (120s): Allows time for camera to stack and save (Output -> Input 1).
    - `MAX_INPUT_GAP_SECONDS` (6s): Enforces tight buffering for subsequent frames (Input N -> Input N+1).
  - Maintains strict 2.0s burst safety check to reject focus brackets.
- **More reliable move tracking**:
  - Added atomic tracking of "expected" vs "successful" moves per stem.
  - Stems are only marked as "processed" (and excluded from remaining logic) if _all_ constituent files (JPG+RAW) move successfully.
- **Partial Failure Mitigation**:
  - Remaining-files logic now handles missing sources (caused by partial moves) without reporting spurious errors.
- **Thread Safety**:
  - Refactored parallel move execution to be fully thread-safe and race-free.

## **[1.4] - 2026-01-04**

- Atomic File Operations (\_atomic_copy2 function)

Implements atomic copy by writing to a temporary file first, then using os.replace() to atomically swap it with the destination
Prevents partial/corrupted files if operations are interrupted
Includes cleanup of temp files in case of errors

- New --lightroomimport Mode

Extends --lightroom functionality to also move remaining non-stacked files to ~/pictures/Lightroom/YEAR/DATE/
Moves stacked output JPGs to the Lightroom import directory structure
Tracks three categories: input files (stacked frames), output files (stacked results), and remaining files

- Self-Healing Logic

Detects when destination files exist but are 0 bytes (from interrupted previous runs)
Automatically replaces them with valid source files
Works in both dry-run and normal mode

- New --debug-stacks Flag

Provides detailed diagnostic output showing why stacks are accepted or rejected
Shows timestamp gaps, sequence matching, and safety check results
Very helpful for troubleshooting stack detection issues

## **[1.3] - 2025-11-22**

### **Added**

- Lightroom mode now processes stacked output JPGs _even if already renamed_ (i.e., containing `"stacked"` in filename).
- Cross-filesystem safe move handling:
  - Falls back to `copyfile + unlink` instead of `shutil.move()` for SD-card-to-disk transfers.
- File deduplication based on content comparison:
  - If destination exists and files are identical:
    - In **move mode**: source is deleted and operation succeeds.
    - In **copy mode**: copy is skipped and treated as success.
- Parallel input-file moves and copies now supported in Lightroom mode when `--jobs` is set - which it is by default.

### **Improved**

- `mtime` is now lazily loaded (`get_file_mtime()`), so timestamps compare correctly when identifying input frames.
- Lightroom summary now reports:
  - Number of stacked outputs _processed_, not just renamed.
  - Count of RAW/JPG input files moved.
- Reduced repeated warnings when rerunning on partially imported cards.

### **Fixed**

- Previously, already-renamed stacked JPGs were skipped entirely, preventing input frames from being moved.
- `shutil.move()` cross-device failures on WSL/drvfs mount points.

### **Performance**

- Significantly faster import speeds with multi-threaded copy (especially large stacks from SD cards).
- Avoids redundant copies when rerunning Lightroom mode.

## Version 1.2 - 2025-11-20

- Fixed false positive in focus-bracketing burst detection when shooting multiple stacks in quick succession

The --lightroom mode includes a safety check to skip moving input files when it detects a focus-bracketing burst longer than 15 frames. This check was incorrectly comparing the stacked output file's timestamp against raw files from a previous, unrelated stack. When two separate stacks were shot within 20 seconds of each other, the script would mistakenly conclude they were part of one giant burst and skip moving the input files for the second stack.
The fix changes the burst detection to compare timestamps between consecutive raw files rather than between the output and earlier raw files. This correctly identifies actual continuous bursts while allowing separate stacks shot in quick succession to be processed independently.

## **[1.1] - 2025-10-30**

### Added

- `--lightroom` mode: A new mode for processing in-camera stacks for use with Adobe Lightroom. The idea is that you run this on the photos on the camera card before you import to lightroom so you only import the files you need, not all the input files to the stack.
- Identifies in-camera photo stacks (3-15 input files and one output file).
- Moves the input files (both JPG and ORF) of identified stacks to a dated directory structure (e.g., `/home/alan/pictures/olympus.stack.input.photos/2025/2025-10-30/`).
- Renames the stacked output JPG in its original directory.
- Single-shot photos and focus bracketed photos (JPG/ORF pairs not part of a stack) are left untouched.
  .
