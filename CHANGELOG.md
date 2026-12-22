# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [1.7.2] - 2026-12-22

### Added

- Crash log: `crash.log` in the logs folder records what every thread was doing if the app dies outright, since a crash in the Windows build used to leave nothing anywhere. The next start renames it to `crash-<date>-<time>.log`, and the five newest are kept.
- Errors the app did not expect are logged with their full traceback and shown in a dialog, since they used to close the app without a word.
- Every session starts with a log line naming the version and system, since an empty log then means the app never got that far. On Windows the log also records the taskbar app ID, the EXE's icon count, its Mark of the Web and the window's icons, since those are what to compare when the taskbar icon goes missing.
- Qt's own warnings and errors go to the app log, since the Windows build has no console to show them.
- `diagnose` command: `FuzzyDuplicateFinder diagnose FOLDER... [--probe]` reports the drive type, file system, Recycle Bin settings and the app's verdict for each folder, since Windows does not show any of that in one place. `--probe` deletes a small test file there the way the app does and says whether it reached the Recycle Bin.
- Pre-release builds: the release workflow takes tags like `v1.7.2-rc1`, since fixes need testing before a final release. The app, the file names and the Windows version details all show the full version. The tag can also be typed in instead of picked.
- README: a Troubleshooting section, virtual drives under Deleting, and how to make a pre-release, since all three are new here.

### Changed

- Auto-prune on Windows sets up COM on its own thread before deleting, since Microsoft documents that as required and only single deletes had it. This was suspected in a crash after pruning on an rclone WebDAV drive, but testing could not reproduce that crash with or without the change, so its cause is still open.
- The changelog moved from `changes.md` to `CHANGELOG.md` and follows Keep a Changelog, since that is easier to scan for what changed in a version. Releases before 1.6.0 were filled in from their GitHub release notes.

### Fixed

- Windows: rclone, SSHFS-Win, Cryptomator and other virtual drives are recognized as having no Recycle Bin and get the same warnings as network drives, since most of them pass themselves off as ordinary local disks. On an rclone WebDAV mount, deletes are permanent.
- Windows: any drive where Windows itself reports no Recycle Bin gets those warnings too, since that catches drives the other checks do not know about.
- Auto-prune always finishes with a summary, since an unexpected error could leave its progress dialog waiting forever. Files it did not get to are listed as not attempted.

## [1.7.1] - 2026-11-29

### Added

- "No Recycle Bin" warning on every Start Scan and Load Index, listing each affected folder and why, since Windows deletes permanently there without saying so. It covers network drives (including mapped WebDAV), removable drives, and drives with the Recycle Bin turned off in its properties or by policy.
- Preview panes show "No Recycle Bin (network drive): deleting is permanent" under the path of such files, and the delete buttons' tooltips say "Permanently delete", since a warning at scan time is easy to forget by the time you delete.
- README: a Deleting section on drives without a Recycle Bin, files too big for it, Linux's hidden `.Trash-<uid>` folders on other drives, and macOS network shares, since the app cannot detect all of these.

### Changed

- Permanent deletes always ask first, with Cancel as the default, even with "Ask before moving each file to the Trash" turned off, since that option is there to skip a step you can undo. A note under the option says so.
- Auto-prune says how many files will be deleted permanently, marks them in Show Details and counts them separately in its summary, since they cannot be restored.

### Fixed

- Windows: files deleted permanently are reported as "Deleted permanently", since the status bar used to say "Moved to Trash" for them.
- Windows: deleting right after selecting a pair no longer fails with "The process cannot access the file because it is being used by another process", since the app now waits for the preview to let go of the file first.

## [1.7.0] - 2026-11-22

### Added

- Index location setting: the app data folder (still the default), inside the scanned folder, a folder you choose, or ask each time, since an index lists every file path it covers and an encrypted disk's paths should be able to stay on that disk.
- If the scanned folders are on different disks, the first in-folder scan asks which one holds the index, since it will list paths from all of them.
- Command line: `--index-appdata`, `--index-in-folder` and `--index-dir DIR` override the index location for one run, since a script may need a different one than the GUI.
- Re-match button next to Threshold, since re-matching is needed after every threshold change and was only in a menu. It lights up when the threshold differs from the one the listed results came from.
- Sun/moon button at the bottom-right corner to switch between light and dark (Ctrl+Shift+L), with Light, Dark and Follow system on right-click, since a whole menu for one setting was clunky.
- Windows: Explorer's Properties > Details tab shows the product name and version, since it used to be blank.
- The About dialog shows the current index file, or where indexes go, since that can now differ per set of folders.
- `test-images/`: 200 generated images graded from identical to unrelated, with a manifest and the script that makes them, since there was no repeatable way to check by hand what the matcher catches.

### Changed

- Breaking: the command line exits with code 2 when a folder does not exist, since it used to scan nothing and report success.
- The command line follows the GUI's Index Location setting, since a terminal scan would otherwise put an encrypted disk's paths on the system disk. Where the GUI would ask something, it asks on the terminal, or exits with code 2 when there is none.
- Scans whose index is outside the app data folder write their log beside the index, in `fdf-logs` or `.fdf-logs`, since the log holds file paths too. Delete Saved Index removes that log as well.
- An index location that cannot be written to stops the scan and offers another location, since quietly using the app data folder would put paths on the wrong disk.
- Clear List and Load Index are in the menus only, since each folder has its own remove button and indexes are found automatically.
- Menus: a new Index menu holds everything about indexes, and Tools is now Results and includes Export Results, since related actions were spread out. Every shortcut is unchanged.

### Removed

- The folder list is no longer remembered between sessions, and the copy 1.6.0 saved is deleted, since it left folder names from encrypted disks in the app's settings. Adding the same folders finds the same index, and Load Index brings back the folders and their priorities.
- The View menu, since the theme button replaces the only thing in it.

### Fixed

- Windows: the taskbar icon no longer depends on which folder the EXE runs from, since the app now gives Windows a fixed identity instead of being known by its path. If 1.6.0 is pinned to your taskbar, unpin it and pin the new version once.
- The scanner skips the app's own indexes and scan logs, since it could otherwise list one index as a duplicate of another.

## [1.6.0] - 2026-11-20

### Added

- Incremental scans: each set of folders keeps its own index and only new and changed files are read, since the index used to be wiped on every scan.
- Re-match without rescanning (F6) and an adjustable similarity threshold in the toolbar, since trying another threshold used to mean a full scan.
- Scan options: kinds to compare, exact matching of all other file types, hidden files, exclude patterns, minimum size, CPU priority, watchdog, slow-file limit and delete confirmation, since not every library needs the same scan.
- Resource watchdog: pauses the scan when free memory runs low, stops it if memory stays critical, and names files that hang a decoder, since a large library could run the machine out of memory. The status bar shows RAM, CPU and free memory during a scan.
- Command line mode: `FuzzyDuplicateFinder scan DIR...` with CSV and JSON output, since scans can then be scripted. It shares the GUI's index.
- CSV and JSON export, a type filter and path search for results, Show in Folder, a reclaimable space summary and time remaining, since long result lists were hard to work through.
- Keyboard shortcuts for scanning and reviewing, drag-and-drop folders and per-folder remove buttons, since reviewing by mouse is slow.
- Files With Issues gives the reason for each file and can copy or export the list, since a file name alone does not say what went wrong.
- System theme that follows your desktop, since light and dark had to be switched by hand.
- Log file in the app data folder, reachable from Help, since there was nothing to look at after a problem.
- More formats: `.opus`, `.oga`, `.aiff` and `.aif` audio, `.m2ts`, `.mpg`, `.mpeg` and `.vob` video, many text and code extensions, and `.avif`, `.heic`, `.heif`, `.jxl` and `.jp2` images when Pillow can read them, since those files were ignored before.
- Automated tests on Linux, Windows and macOS, and a release workflow that tests, builds and attaches the files with checksums, since releases were made by hand.

### Changed

- Scanning is about 4x faster on JPEG-heavy libraries, since JPEGs are now decoded at reduced size for fingerprinting.
- Exact matching reads far less, since files of the same size are compared by their start and end first and only read in full if those match.
- Audio is compared by how similar it sounds, since the old fingerprint only matched identical results. Re-encodes, other bitrates and other formats now match.
- Video fingerprints use four frames instead of one, since a single middle frame says little about a video.
- Duration replaces file size when scoring video and audio, since a re-encode changes the size a lot and the duration not at all.
- Text files are compared by content instead of by file name, since every README.md used to match every other README.md.
- Exact copies are collapsed to one before similar matching, since a near-copy was listed once per exact copy.
- Matching uses less memory and caps the number of candidate pairs, since thousands of near-identical files could run the machine out of memory.
- Previews load in the background, since selecting a large photo or a video froze the window. Text files show their first lines.
- Auto-prune lists every file it will move and the copy it keeps before doing anything, and reports files it could not move, since a bulk delete should hold no surprises.
- `.m4a`, `.aac` and `.wma` need `ffmpeg`, since librosa 1.0 dropped its own decoder for them.
- Linux builds are an AppImage, since that is one file that runs on most distributions. macOS builds are a zipped one-folder `.app`, since PyInstaller deprecated one-file bundles. Windows stays a single EXE.
- From source: `opencv-python-headless` replaces `opencv-python`, since the full one bundles a second Qt that can clash with PyQt6. `psutil`, `soundfile` and `soxr` are now required, and `requirements.txt` sets minimum versions instead of exact pins.
- The code moved into an `fdf` package with one module per job, since the file type tables existed in three copies that had to be kept in sync by hand.
- `tools/install_linux_desktop_entry.sh` handles paths with special characters and works with the AppImage, since the old one did neither.

### Removed

- `.raw` as an image type, since Pillow cannot open it and it only ever produced errors. It can still be matched exactly with the all-types option.
- UPX compression of the builds, and leftover debug files from the repository.

### Fixed

- Files deleted or excluded since the last scan are dropped from the index, and so are files you delete in the app, since they used to linger in the results.
- Symlinks are skipped, since a link and its target were listed as duplicates and deleting the target left a dangling link.
- Rotated photos match, since fingerprints now follow the orientation stored in the photo.
- Spin boxes show their arrows in both themes and buttons show keyboard focus, since neither was visible.

## [1.3.0] - 2026-04-26

### Added

- The number of scan threads can be set, since the best number depends on the machine.

### Changed

- Better multi-threading and refined fuzzy matching.

### Removed

- The "Generic" zip download, since it held the same files as GitHub's source code zip.

### Fixed

- The skipped files list leaves out unsupported file types, since they were never meant to be scanned.

## [1.2.0] - 2026-04-08

### Added

- Delete Both button.
- Progress indicator for auto-prune.
- Status bar with the version number, which links to the repository.

## [1.1.0] - 2026-02-21

### Fixed

- Folder priorities load correctly when opening an existing index.

## [1.0.0] - 2026-02-18

### Added

- First release.

[Unreleased]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.7.2...HEAD
[1.7.2]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.7.1...v1.7.2
[1.7.1]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.7.0...v1.7.1
[1.7.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.3.0...v1.6.0
[1.3.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/MZGSZM/FuzzyDuplicateFinder/releases/tag/v1.0.0
