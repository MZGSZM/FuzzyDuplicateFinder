2026.12.16 - Bug fixes / Build and release automation

* Version 1.7.2.
* Crashes now leave something behind. Until now a crash in the Windows build wrote nothing anywhere: it has no console, the log only held what the app chose to log, and PyQt6 aborts the whole process on an exception in a slot without logging it.
  * `crash.log` in the logs folder gets the Python stack of every thread when the app dies outright (Python's `faulthandler`). A non-empty one is renamed `crash-<date>-<time>.log` on the next start; the five newest are kept.
  * Uncaught Python exceptions, in the GUI thread, slots or worker threads, are logged with their traceback, and a dialog says something went wrong instead of the app closing.
  * Qt's own warnings and errors go to the app log.
  * Every session starts with a log line naming the version, the system, and on Windows the taskbar app ID, the EXE's icon count and its Mark of the Web. About a second after the window opens, a second line records which icons Windows can get from the window. On a fresh CI runner the built EXE showed its taskbar icon both from Downloads with a Mark of the Web and from Local AppData, with the app ID set and every window icon present, so the remaining taskbar-icon cases are machine-specific; these lines are what to compare.
* Auto-prune on Windows now runs its deletes inside a COM apartment. The Windows build deletes through `SHFileOperationW`, which Microsoft documents as needing COM initialized on the calling thread. Qt does that for the GUI thread only, so single deletes had it and auto-prune, which runs on a worker thread, did not. Suspected for a crash after pruning on an rclone WebDAV drive, but a CI test on a real Windows runner with an rclone WebDAV mount pruned 40 files fine with and without it, so the crash's cause is still open; the crash capture above is what should catch it next time.
* The auto-prune worker always reports back: an unexpected error now ends the prune with the remaining files listed as not attempted, instead of leaving the progress dialog waiting forever.
* Virtual drives are detected. rclone (and SSHFS-Win, Cryptomator and other WinFsp or Dokan drives) mounts as a fixed local disk by default, so the drive-type check passed it as having a Recycle Bin. A CI test on a real Windows runner confirmed what that costs: on an rclone WebDAV mount, in both its default and `--network-mode` modes, a "recycled" file is deleted permanently, with no `$RECYCLE.BIN` anywhere. The app now:
  * reads the drive's file system, and treats anything other than NTFS, ReFS, FAT, exFAT or CSVFS as a virtual drive with no Recycle Bin ("FUSE-rclone virtual drive", the file system's own name);
  * asks about the drive root when Windows reports a folder as its own volume, which WinFsp does for rclone and which made the first version of this check miss rclone entirely;
  * asks the shell last (`SHQueryRecycleBinW`): it fails on rclone drives and succeeds on NTFS, so a failure counts as no Recycle Bin ("Windows reports no Recycle Bin for this drive").
* New `diagnose` command: `FuzzyDuplicateFinder diagnose FOLDER... [--probe]` writes a report of the drive type, file system, Recycle Bin settings and the app's verdict for each folder, saved in the logs folder and opened when done. `--probe` deletes a small test file there the way the app does and reports whether it reached the Recycle Bin.
* Release workflow takes pre-release tags like `v1.7.2-rc1` (any `-suffix`), the same way as partydrop's: it checks the GitHub release's pre-release box matches the tag, that `fdf/_version.py` and a `changes.md` entry say the base version, stamps the full version into the builds, starts the notes with a pre-release line, and compares a final release against the last final release (skipping its candidates) and a candidate against the tag right before it. The tag can be picked under "Use workflow from" or typed in a new box; the tests now run on that tag either way.
* README: Troubleshooting section (logs, crash.log, diagnose), virtual drives under Deleting, and pre-releases under Making a release. maintenance.md: crash capture and COM apartments added to the things that must not change, the test-release tag updated for the new checks, and which send2trash backend the Windows build uses.
* Tests for crash capture, the prune worker, virtual drive detection (including what WinFsp really answers), diagnose, and the release notes for candidates and final releases, plus one that runs only on Windows and checks the real calls on a local NTFS folder.

Reasons for changes: a crash after an auto-prune on an rclone WebDAV drive left no log anywhere, that drive was not recognized as having no Recycle Bin, and testing fixes before release needs pre-release builds.

2026.11.29 - Bug fixes / Safety

* Version 1.7.1.
* Windows: deleting from a drive without a Recycle Bin (network drives including mapped WebDAV, removable drives, drives with "Don't move files to the Recycle Bin" on, or a policy that turns the bin off) used to delete the file permanently while saying "Moved to Trash". The new `fdf/trash.py` finds those folders before anything is deleted. Each file is judged by the folder it is actually in, not the scan folder it was found under, so a drive mounted inside a scanned folder is judged on its own. Results are cached per volume and per folder.
* Start Scan and Load Index check every folder and, if any has no Recycle Bin, show a "No Recycle Bin" warning listing them, with Scan Anyway / Load Anyway and Cancel. It shows every time, since nothing about the folders is saved. Every Start Scan and Load Index also throws away the cached answers and checks again, so the same data moved to a different kind of drive is noticed. Re-match does not show the warning or re-check.
* Preview panes show "No Recycle Bin (network drive): deleting is permanent" under the path of such files, and the delete buttons' tooltips say "Permanently delete". Both panes keep the same height so the previews stay aligned.
* Deleting such a file always asks first, with "Delete Permanently" and Cancel as the default, even with "Ask before moving each file to the Trash" turned off. A note under that option in Scan Options, and its tooltip, say so.
* Auto-Prune says how many files will be deleted permanently, marks them "[permanent]" in Show Details, renames Yes to Delete, and counts them separately in the summary.
* The status bar says "Deleted permanently" instead of "Moved to Trash" for those files.
* Windows: deleting right after selecting a pair could fail with "The process cannot access the file because it is being used by another process" ([WinError 32]) while the preview was still loading, since the preview thread has the file open as it reads it. Delete and Auto-Prune now drop queued previews and wait for running ones before deleting. Most likely with large videos and fast keyboard review. Found by the Windows CI run of the new tests.
* README: new Deleting section covering drives without a Recycle Bin, the always-confirm rule, files bigger than the Recycle Bin (deleted permanently, and how to check the limit), Linux's hidden .Trash-<uid> folders on other drives, and macOS network shares.
* maintenance.md: the always-confirm rule is now listed under things that must not change, plus a section on what to check after upgrading send2trash.
* Tests for every detection case with the Windows calls replaced, and for the warning, the preview line, both delete paths, the Options note, and no preview running when a delete starts.

Reasons for changes: a delete on a WebDAV drive was permanent with no sign of it. Deletes that cannot be undone should never look like ones that can.

2026.11.22 - UX overhaul / Bug fixes / Privacy

* Version 1.7.0.
* Windows: the taskbar icon no longer goes missing depending on which folder the EXE runs from. The app now sets a fixed AppUserModelID at startup, so Windows stops tying its taskbar identity and icon to the EXE's path. If you pinned 1.6.0 to the taskbar, unpin it and pin 1.7.0 once.
* Windows: the EXE carries a version resource, so Explorer's Properties > Details tab shows the product name and version. The release workflow checks it matches the tag.
* Theme: the View menu is gone. A sun/moon button at the bottom-right corner, next to the version number, switches between light and dark on click (Ctrl+Shift+L), and its right-click menu offers Light, Dark and Follow system. The icons are drawn at runtime in the theme's own colour.
* Toolbar: Clear List and Load Index moved to the menus only, since each folder row has its own remove button and indexes are found automatically. A Re-match button sits next to Threshold and lights up when the threshold differs from the one the listed results came from.
* Menus: new Index menu (Load Index, Index Location, Open Index Folder, Rebuild Index From Scratch, Delete Saved Index). Tools is renamed Results and now holds Export Results too. Every shortcut is unchanged.
* Index location setting with four modes: the app data folder (default, as in 1.6.0), inside the scanned folder, a folder you choose, or ask each time. In-folder mode keeps an encrypted disk's file paths on that disk.
* Folders on different disks: the first in-folder scan asks which folder holds the index. Later scans find it in whichever folder it is in.
* A location that cannot be written to stops the scan and offers another location or Cancel. Nothing ever falls back to the app data folder on its own.
* Outside the app data folder, each scan logs to a `fdf-logs` (or `.fdf-logs`) folder beside its index instead of the app log. Delete Saved Index removes that log too. Help > Open Log Folder opens the scan log folder when there is one.
* The scanner never indexes the app's own files: other folder sets' indexes and scan log folders are skipped whatever the exclude list says.
* The folder list is no longer saved between sessions, and the copy 1.6.0 saved is deleted on first start. Re-adding the same folders finds the same index; Load Index brings back the folders and their priorities.
* Command line: follows the GUI's Index Location setting. `--index-appdata`, `--index-in-folder` and `--index-dir DIR` override it next to `--db`. Where the GUI would ask, the CLI asks on the terminal, or exits with code 2 and names the options when there is no terminal. A folder that does not exist is now an error (exit code 2) instead of a scan of nothing.
* About dialog shows the current index file, or where indexes go.
* Tests for index resolution in every mode, scan log routing, the internal-file skip rule, CLI overrides and prompts, the theme button, the menu layout, the Re-match button, and the version numbers derived from tags.
* README and maintenance.md updated: index location, theme button, menu names, CLI options, and a list of things that must never change (the taskbar ID, index file names, the no-fallback rule).

Reasons for changes: the taskbar icon bug, a less cluttered window, and keeping file paths from encrypted disks off other disks, in the index, the logs and the settings alike.

2026.11.20 - Test data

* Added FuzzyDuplicateFinder-test-images/: 200 generated images in 10 groups, graded from a byte-identical copy down to an unrelated scene, with manifest.csv recording what each file is and the score 1.6.0 gave it, and generate_test_images.py to rebuild the set.
* README: new "Test images" section under Development explaining what the set is for and how to use it, and the folder added to the project layout.

Reasons for changes: a repeatable set for checking by hand what the matcher catches and misses, and for spotting changes after work on fingerprints or scoring.

2026.11.20 - Backend overhaul / UX overhaul / Build and release automation

* Version 1.6.0.
* Code moved into an `fdf` package with one module per job. File type tables now live in one place instead of three copies that had to be kept in sync by hand.
* Scanning is about 4x faster on JPEG-heavy libraries: JPEGs decode at reduced size for hashing, since pHash only ever looks at a 32x32 thumbnail.
* Exact duplicate detection reads far less: files that share a size get a head/tail quick hash first, and only files that also match on that are read in full. Files up to 128 KB are covered by the quick hash alone.
* Scans are bounded: work is submitted a window at a time instead of queuing a future for every file, and worker threads never touch sqlite, so there is no lock contention.
* Files deleted or excluded since the last scan are removed from the index instead of lingering.
* Symlinks are no longer indexed, so the app can never offer to trash a link target and leave a dangling link, or report a link and its target as duplicates.
* Image fingerprints apply EXIF orientation, so a phone photo and an editor's rotated copy match.
* Video fingerprints use a four-frame montage instead of one middle frame, and record the duration.
* Audio fingerprints are now a real similarity measure. The old one was an MD5 of rounded chroma averages, so two encodes either matched exactly or not at all. The new 192-bit chroma grid matches re-encodes, other bitrates and other formats, and records the duration.
* `.m4a`, `.aac` and `.wma` decode through `ffmpeg`, since librosa 1.0 dropped its fallback decoder. Added `.opus`, `.oga`, `.aiff`, `.aif` audio, `.m2ts`, `.mpg`, `.mpeg`, `.vob` video, and many text and code extensions. `.avif`, `.heic`, `.heif`, `.jxl` and `.jp2` are used when Pillow can read them. Dropped `.raw` from images: Pillow cannot open it, so it only ever produced errors. It is still exact-matched with the new all-types option.
* Text files are compared by content (SimHash) instead of by filename alone. The old way listed every README.md against every other README.md, and its pure-Python pair loop could take hours on a source tree.
* For video and audio, duration replaces file size in the score. A re-encode changes the size a lot and the duration not at all.
* Exact copies are collapsed to one before similar matching, so a near-copy is listed once instead of once per exact copy.
* Similar matching runs on threads instead of a process pool. numpy releases the GIL for the heavy part, and there is nothing to spawn, pickle, or break inside a frozen app. Candidate pairs are capped so thousands of near-identical files cannot run the machine out of memory.
* Resource watchdog: pauses the scan when free memory runs low, stops it if memory stays critical, and names files that hang a decoder. The status bar shows RAM, CPU and free memory during a scan. Optional background CPU priority for scans.
* Incremental scanning by default: each folder set gets its own index in the app data folder, and rescans only read new and changed files. The old behaviour wiped the index on every scan and asked to delete it on every exit.
* Re-match without rescanning (F6), so threshold changes apply in seconds. Similarity threshold is now adjustable in the toolbar.
* Scan options dialog: which kinds to compare, exact matching of all other file types, skip hidden, exclude patterns, minimum size, CPU priority, watchdog, slow-file limit, delete confirmation.
* Previews load in the background, so selecting a large photo or a video no longer freezes the window. Text files show their first lines. Formats Qt cannot read fall back to Pillow.
* Results list rebuilt on a model with a kind/type filter and path search. Large result sets no longer create a widget per row.
* Keyboard shortcuts for scanning and reviewing, drag-and-drop folders, per-folder remove buttons, Show in Folder, CSV and JSON export, reclaimable space summary, ETA during hashing.
* Files With Issues lists the reason for each file and can copy or export it.
* Auto-prune shows every file it will move and the copy it keeps before doing anything, and reports files that could not be moved.
* Deleting a file removes it from the index too.
* Command line mode: `FuzzyDuplicateFinder scan DIR...` with CSV/JSON output, sharing the GUI's index.
* Log file in the app data folder, reachable from Help.
* Light and dark themes kept, plus System. Spin boxes now render their step arrows in both themes; buttons show a visible keyboard focus.
* Linux build is now an AppImage. macOS build is a one-folder .app in a zip (one-file .app bundles are deprecated in PyInstaller 6). Windows stays a single EXE. UPX removed.
* `opencv-python` replaced by `opencv-python-headless`, which avoids bundling a second Qt that can clash with PyQt6. Added `psutil`, `soundfile` and `soxr` as direct dependencies. `requirements.txt` uses minimum versions instead of exact pins.
* New pytest suite (fingerprints, scanner, index upgrades, matcher, watchdog, pipeline, CLI, offscreen GUI, release notes script) running on Linux, Windows and macOS in CI, plus ruff and shellcheck.
* New release workflow: run by hand on a tag that has a release, tests, builds all three platforms, smoke-tests each build, attaches the files and SHA256SUMS, and writes a changelog of everything since the previous tag into the release notes.
* Removed the duplicate root `build.yaml`, `debug/junk.py` (replaced by test fixtures) and the stray print statements.
* `tools/install_linux_desktop_entry.sh` rewritten to handle paths with special characters and to work with the AppImage.

Reasons for changes: bring the project up to a maintainable standard with tests and automated releases, make scans faster and safer on large libraries, keep memory use in check, make audio and text matching actually find similar files, and make the review workflow quicker.
