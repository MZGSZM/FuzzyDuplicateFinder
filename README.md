<p align="center">
  <img src="assets/icon.svg" width="128" height="128" alt="Fuzzy Duplicate Finder icon">
</p>

# Fuzzy Duplicate Finder

Fuzzy Duplicate Finder finds exact copies and near-copies of your photos, videos, music and text files across one or more folders, shows them side by side, and lets you send the extras to the Trash. It is for anyone cleaning up a photo library, a music collection or a pile of backups on Linux, Windows or macOS.

![Main window showing two near-identical photos side by side with a similarity score, file details, and delete/keep buttons](screens/main.png)

## Features

- Exact duplicates of any file, found by MD5. Only files that share a size and a head/tail hash are read in full, so most of a library is never read end to end.
- Similar images (perceptual hash, EXIF rotation applied), similar videos (four-frame montage hash plus duration), similar audio (chroma fingerprint plus duration, so re-encodes at other bitrates and formats match) and similar text (SimHash over the content).
- A similarity score for every pair, with an adjustable threshold. Re-match with a new threshold without rescanning.
- Incremental scans. Each set of folders gets its own saved index, and unchanged files are never re-read. The index can live in the app's data folder, inside the scanned folder (so an encrypted disk's file paths stay on that disk), in a folder you choose, or wherever you say each time.
- Side-by-side previews that load in the background, including the first lines of text files.
- Delete A, delete B, delete both or skip, with keyboard shortcuts. Everything goes to the Trash or Recycle Bin where the drive has one, and the app warns you where it does not (see Deleting).
- Auto-prune for exact duplicates, keeping the copy in your highest-priority folder, with a full list of what goes and what stays before anything moves.
- Resource watchdog: pauses the scan when free memory runs low, stops it before the system runs out, and names any file that is hanging a decoder.
- Filters: skip hidden files, exclude folders by name or pattern, set a minimum size, pick which kinds of files to compare.
- Results filter and search, CSV and JSON export.
- A command line mode for scripted or headless scans.
- Light and dark themes, switched with the sun/moon button in the bottom-right corner, plus System, which follows your desktop.

## Supported file types

| Kind | Extensions | Compared by |
|------|-----------|-------------|
| Images | `.jpg` `.jpeg` `.png` `.bmp` `.gif` `.webp` `.tiff` `.tif` `.psd`, plus `.avif` `.heic` `.heif` `.jxl` `.jp2` when your Pillow build can read them | pHash |
| Video | `.mp4` `.avi` `.mkv` `.mov` `.wmv` `.flv` `.m4v` `.webm` `.ts` `.mts` `.m2ts` `.3gp` `.mpg` `.mpeg` `.vob` | pHash of four frames, duration |
| Audio | `.mp3` `.wav` `.flac` `.ogg` `.oga` `.opus` `.aiff` `.aif` `.m4a` `.aac` `.wma` | chroma fingerprint, duration |
| Text and code | `.txt` `.md` `.rst` `.py` `.js` `.json` `.html` `.css` `.c` `.h` `.cpp` `.java` `.rs` `.go` `.sh` `.xml` `.yml` `.toml` `.ini` `.csv` `.log` `.srt` and more | SimHash |
| Everything else | any, when "exact duplicates of every other file type" is on | MD5 only |

`.m4a`, `.aac` and `.wma` are decoded through `ffmpeg`, so they need `ffmpeg` on your PATH. Most Linux distros have it in their repos. Without it those files are still exact-matched, just not compared by sound.

## Install

### Linux (AppImage)

Prerequisites: a desktop from roughly 2022 or newer (glibc 2.35+).

1. Download `FuzzyDuplicateFinder-<version>-x86_64.AppImage` from the [Releases page](../../releases/latest).
2. Make it executable: `chmod +x FuzzyDuplicateFinder-*-x86_64.AppImage`
3. Run it: `./FuzzyDuplicateFinder-*-x86_64.AppImage`

3.5. Optional, for a menu entry and the right taskbar icon on Wayland: `tools/install_linux_desktop_entry.sh /path/to/the.AppImage`. It installs under `~/.local/share` for your user only, and `--uninstall` removes it. Or use AppImageLauncher or Gear Lever, or whichever AppImage manager you prefer.

### Windows

1. Download `FuzzyDuplicateFinder-<version>-windows-x64.exe` from the [Releases page](../../releases/latest).
2. Run it. It is a single portable EXE with nothing to install. It is not code-signed, so SmartScreen may ask you to confirm the first time.

Upgrading from 1.6.0: if you pinned 1.6.0 to the taskbar, unpin it and pin 1.7.0 once. 1.7.0 gives itself a fixed taskbar identity, which is what fixed the missing taskbar icon, and an old pin shows up as a separate button.

### macOS

1. Download `FuzzyDuplicateFinder-<version>-macos-arm64.zip` from the [Releases page](../../releases/latest) and unzip it.
2. The app is not signed or notarized, so right-click it and choose Open the first time, or run `xattr -dr com.apple.quarantine FuzzyDuplicateFinder.app`.

### From source

Prerequisites: Python 3.10 or newer, and `ffmpeg` if you want `.m4a`/`.aac`/`.wma` audio compared.

1. `git clone https://github.com/MZGSZM/FuzzyDuplicateFinder`
2. `cd FuzzyDuplicateFinder`
3. `python -m venv venv && . venv/bin/activate` (on Windows, `venv\Scripts\activate`)
4. `pip install -r requirements.txt`
5. `python main.py`

## Using it

### The basic loop

1. Click **+ Add Folder**, or drag folders onto the window. Add as many as you like.
2. Click **START SCAN** (F5). It finds files, fingerprints them, then verifies exact duplicates and matches similar ones. The status bar shows progress and an ETA.
3. Pick a pair on the left. Both files load side by side with size, resolution, duration and dates.
4. **Delete File A**, **Delete File B**, **Delete Both Files**, or **Skip / Keep Both**. Deleted files go to the Trash (see Deleting for where they cannot), every other pair that mentioned them disappears, and the index forgets them.

### Keyboard

| Key | Action |
|-----|--------|
| Ctrl+N | Add folder |
| Ctrl+O | Load index |
| F5 | Start scan |
| F6 | Re-match without scanning |
| Esc | Stop |
| Up / Down | Previous / next pair |
| Space or Alt+S | Skip to the next pair |
| Alt+A / Alt+B | Delete file A / file B |
| Alt+O | Delete both |
| Ctrl+E | Export results |
| Ctrl+, | Scan options |
| Ctrl+Shift+L | Switch between light and dark |

### Threshold

The **Threshold** box sets the lowest score a similar pair needs to be listed. 70% is the default. Lower it to catch heavier edits, raise it if you see false matches. Changing it does nothing until you re-match: click **Re-match** next to the box, or press F6. It reuses the index and takes seconds. The button lights up when the threshold differs from the one the listed results came from.

### Scan options

**Options...** (Ctrl+,) controls:

- Which kinds of files are compared. Turning off a kind you do not care about skips its decoding entirely, which matters most for audio and video.
- Exact matching of every other file type: archives, documents, disk images.
- Skipping hidden files and folders (on by default), an exclude list (`node_modules`, `.git`, trash folders and similar by default), and a minimum file size. Empty files are always skipped, since every empty file is "identical" to every other.
- Background CPU priority for scans, the memory watchdog, and how long a file can take before it gets flagged.
- Whether to confirm before each delete. Turn it off for fast review sessions. Deletes that cannot go to the Recycle Bin are confirmed anyway (see Deleting).
- Where indexes are kept. See "The index" below.

### Theme

The sun or moon at the bottom-right corner, next to the version number, shows the current theme. Click it to switch between light and dark (Ctrl+Shift+L does the same). Right-click it for Light, Dark, or Follow system, which tracks your desktop's setting and is the default.

### The index

Every scan writes a small database for its set of folders. Scanning the same folders again only reads new and changed files, so a rescan of an untouched library takes seconds. Where that database goes is set under **Index > Index Location** (also in Options):

| Setting | Where the index goes | File name |
|---------|----------------------|-----------|
| App data folder (default) | the `indexes` folder listed below | `index-<id>.db` |
| Inside the scanned folder | the first folder in the list | `.fdf-index-<id>.db` |
| A folder I choose | that folder | `fdf-index-<id>.db` |
| Ask each time | wherever you pick, asked once per set of folders per session | your choice |

The app data folder is:

- Linux: `~/.local/share/FuzzyDuplicateFinder/indexes/`
- Windows: `%LOCALAPPDATA%\FuzzyDuplicateFinder\indexes\`
- macOS: `~/Library/Application Support/FuzzyDuplicateFinder/indexes/`

Why keep it inside the scanned folder? Because an index lists the name and full path of every file it covers. If you scan an encrypted disk with the default setting, that list ends up on your system disk, which may not be encrypted. Inside the scanned folder, the list stays on the disk it describes. A few rules follow from that:

- If the folders are on different disks, the first scan asks which folder holds the index. It lists paths from all of them, so pick the disk those paths are safe on. Later scans find it on their own.
- If the index location cannot be written to (a read-only share, a disc, permissions), the scan does not start. You get the choice of another location for this set of folders, or Cancel. NOTHING FALLS BACK TO THE APP DATA FOLDER ON ITS OWN, in any setting.
- The scan log goes beside the index, in a `.fdf-logs` folder (`fdf-logs` for a folder you chose), instead of the app's log folder. It is a complete log with full paths, just stored with the data it describes.
- Paths in the index are absolute. If the disk mounts somewhere else next time, the next scan builds a new index beside the old one, which you can delete.

The folder list is not saved between sessions in any setting, so no folder names stay behind in the app's settings. To pick up where you left off, either add the same folders again, which finds the same index, or use **Index > Load Index...**, which brings back the folders and their priorities.

Changing the setting does not move existing indexes. **Index > Load Index...** (Ctrl+O) opens any index by hand, including ones made by version 1.5 and earlier. Old indexes are upgraded in place; their video and audio fingerprints are recomputed on the next scan.

**Index > Delete Saved Index for These Folders** throws the index away, with its scan log. **Index > Rebuild Index From Scratch** throws it away and rescans. **Index > Open Index Folder** opens the folder the current index is in.

### Deleting

Every delete goes through your system's Trash or Recycle Bin, so it can be undone. Some places do not have one, and that is not always obvious. Here is what the app does about each.

**Windows: drives without a Recycle Bin.** Network drives (mapped drives, `\\server\share` paths, WebDAV), removable drives (USB sticks, SD cards), and any drive where the Recycle Bin's "Don't move files to the Recycle Bin" option is on. Windows deletes files there permanently, and without the app checking, it would not tell you. So the app checks every folder when you press Start Scan or load an index:

- If any folder has no Recycle Bin, a **No Recycle Bin** warning lists them before the scan or load starts. It shows every time, since nothing about your folders is saved between sessions.
- Files in those folders get a red line under their path in the preview: "No Recycle Bin (network drive): deleting is permanent". The delete buttons' tooltips say "Permanently delete" too.
- Deleting one of those files always asks first, with Cancel as the default, EVEN IF YOU TURNED OFF "ASK BEFORE MOVING EACH FILE TO THE TRASH". That option skips a step you can undo; this one you cannot.
- Auto-prune's confirmation says how many of its files will be deleted permanently, marks each in Show Details, and its summary counts them separately.

**Windows: virtual drives.** Drives made by rclone, SSHFS-Win, Cryptomator and other WinFsp or Dokan tools usually look like ordinary local disks to Windows, so the drive type alone says nothing. The app also reads each drive's file system: anything other than NTFS, ReFS, FAT or exFAT counts as a virtual drive and gets the same warnings as a network drive ("No Recycle Bin (FUSE-rclone virtual drive)"). It also asks Windows directly whether a drive has a Recycle Bin, and believes it when the answer is no. On an rclone WebDAV mount, tested on a real Windows machine, a "recycled" file is deleted permanently, whether the drive is mounted the default way or with `--network-mode`. Other tools of this kind may differ, but none of them gives you a Recycle Bin you can count on.

To see exactly what Windows does on a drive, run the `diagnose` command (see Troubleshooting). Its `--probe` option deletes a small test file there the same way the app does and reports whether it reached the Recycle Bin.

**Windows: files bigger than the Recycle Bin.** Each drive's Recycle Bin has a maximum size. A file bigger than that is deleted permanently, on any drive, and the app cannot reliably tell in advance. If you are clearing out large videos or disk images, check the limit first: right-click the Recycle Bin, choose **Properties**, pick the drive, and look at **Custom size**. Raise it if your files are bigger.

**Linux: other drives keep their own trash.** A file deleted from any drive other than the one your home folder is on (a second disk, a USB drive, a network or WebDAV mount) does not go to your desktop's main Trash. It goes to a hidden `.Trash-1000` folder at the top of that drive (the number is your user ID; `id -u` shows it). Your file manager's Trash may or may not show those files, depending on the desktop. The space is not freed until that folder is emptied, and on a network mount the folder lives on the server. If a drive cannot hold a trash folder, the delete fails with an error and the file stays.

**macOS.** Volumes without a Trash, which includes most network shares, refuse the delete with an error. The file stays where it was.

### Folder priorities and auto-prune

Each folder has a priority, 10 by default, set with the arrows in the folder table.

**Results > Auto-Prune Exact Duplicates** keeps one copy of every exact duplicate group and moves the rest to the Trash. The copy kept is the one in the highest-priority folder. Ties go to the shortest path, then alphabetical order, so the result is the same every time. With nested folders, the most specific folder's priority counts. The confirmation dialog's **Show Details** lists every file that will move and the copy it is a duplicate of.

Auto-prune never touches similar-but-not-identical files. Those always need a look from you.

### Resource watchdog

While a scan runs, the status bar shows the app's memory use, CPU use and the system's free memory.

- When free memory drops below about 8% of RAM (at least 512 MB), the scan pauses before starting new files and resumes once memory recovers.
- If free memory stays below about 4% (at least 256 MB) for five seconds, the scan stops with a message instead of letting the system start killing programs.
- If one file takes longer than the limit in Options (120 seconds by default), its name shows in the status bar and it lands in the **Files With Issues** list. A corrupt video can hang a decoder; the rest of the scan carries on around it.

### Files with issues

Files that could not be fingerprinted (corrupt, unreadable, silent audio, a format without a decoder) show up behind the red **Files With Issues** link with the reason for each. They are still exact-matched where they could be read. The list can be copied or exported.

### Command line

The same engine runs without the GUI. Results print as tab-separated pairs, or go to CSV or JSON. Nothing is ever deleted from the command line.

```
FuzzyDuplicateFinder scan ~/Pictures /mnt/backup/Pictures --csv dupes.csv
FuzzyDuplicateFinder scan ~/Music --kinds audio --threshold 80
FuzzyDuplicateFinder scan /srv/share --exact-only --json report.json
FuzzyDuplicateFinder scan --help
```

From source it is `python main.py scan ...`. The CLI follows the Index Location set in the GUI, so either one makes the other's next scan incremental. These override it for one run:

| Option | Index goes |
|--------|-----------|
| `--db FILE` | in that file |
| `--index-appdata` | in the app data folder |
| `--index-in-folder` | inside the scanned folder |
| `--index-dir DIR` | in DIR |

Where the GUI would ask something (Ask each time, folders on different disks, a location that cannot be written to), the CLI asks on the terminal. Run from a script with no terminal, it exits with code 2 and names the options above instead of waiting or guessing. It also exits with code 2 if a folder does not exist.

On Windows the EXE is a GUI program with no console, so the CLI only writes its `--csv`/`--json` files there, and cannot ask questions; run it from source if you want the terminal output.

The app log is in the `logs` folder next to `indexes`. Scans whose index lives anywhere else log beside that index instead. **Help > Open Log Folder** opens the scan log folder for the current folders when they have one, otherwise the app log folder.

### Troubleshooting

If the app crashes or misbehaves, the logs folder (**Help > Open Log Folder**, or the `logs` folder next to `indexes`) has what you need for a bug report:

- `fuzzy-duplicate-finder.log` starts every session with a line naming the version and system, so an empty log means the app never got that far. Errors the app did not expect are logged here with their full traceback, and a dialog says so instead of the app closing. Such a traceback can include a file path when the error message names one.
- `crash.log` gets the state of every thread if the app dies outright (a crash inside Qt or a library, not a Python error). It is empty after a normal session. The next start renames a non-empty one to `crash-<date>-<time>.log` and keeps the five newest. On Windows it can occasionally hold an error Windows recovered from on its own, so it matters most when the app actually closed.

To see how Windows treats a folder (drive type, file system, Recycle Bin settings, and the app's own verdict), run:

```
FuzzyDuplicateFinder diagnose "X:\path\to\folder" --probe
```

`--probe` creates a small `fdf-recycle-probe-*.txt` file in each folder and deletes it the way the app does, then reports whether it reached the Recycle Bin. If it did, you will find it there; it is safe to delete. Leave `--probe` off if you do not want anything written. The Windows build has no console, so the report is saved in the logs folder as `diagnose-<date>-<time>.txt` and opens when done.

## How scoring works

Similar files are only ever compared within their own kind: images with images, videos with videos, and so on. For each candidate pair:

| Signal | Weight | Method |
|--------|--------|--------|
| Content | 50 | pHash, chroma fingerprint or SimHash distance |
| Filename | 20 | SequenceMatcher ratio |
| Duration | 15 | video and audio only, when both are known |
| Size | 10 | used instead of duration for images and text |
| Extension | 5 | same extension or not |

The score is the weighted average of the signals that apply, so the weights are relative, not percentages. For video and audio, duration replaces size, because a re-encode changes the size a lot and the duration not at all.

Finding candidates is a Hamming-distance search over fixed-width fingerprints, vectorised with numpy across threads. It skips any pair whose content distance is too large to reach the threshold even with every other signal perfect, so the shortcut never drops a real match. Copies that are already exact duplicates are collapsed to one before the similar pass, so a near-copy is listed once and not once per exact copy. Hardlinks to the same file are one file and are never listed.

## Development

```
pip install -r requirements-dev.txt
python -m pytest
ruff check .
shellcheck .github/scripts/*.sh packaging/appimage/AppRun tools/*.sh
```

The GUI tests run headless through Qt's offscreen platform. CI runs all of this on Linux, Windows and macOS for every push to `main` and every pull request.

### Test images

`test-images/` holds 200 images for checking matching by hand: what the app catches, what it misses, and where the threshold falls. The automated tests use small generated files. This set is for seeing results in the GUI the way a user would.

There are 10 groups of 20. Each group starts from one generated scene, then goes from a byte-identical copy through re-saves, format changes, resizing, brightness, blur, noise, grayscale, crops, a caption bar, a small rotation and a mirror image, down to a completely different scene. File names are random so they cannot hint at which files belong together. `manifest.csv` says which group each file is in, what was done to it, and the score the app gave it against the group's original when the set was made.

1. Add the `test-images/images` folder and start a scan. Add `images`, not its parent, so the manifest and script stay out of the scan.
2. Compare the results against `manifest.csv`. Sorting by `group` then `step` makes it easy to read.

At the default 70% threshold, 1.6.0 finds the byte copy, re-saves, format changes, resize, EXIF rotation, brightness, blur and grayscale in essentially every group. It finds the heaviest re-save, the contrast change and the heavy noise in most groups. Crops, the caption bar, rotation, mirroring and the different scene are never matched. There are no false matches between groups. Run the set again after any change to fingerprints or scoring, and compare against the manifest to see what moved. The folder's own README has the full list of variants and explains every manifest column. Its `generate_test_images.py` rebuilds the set, or refreshes the manifest's scores against the current code.

### Building

To build locally: `pyinstaller --noconfirm FuzzyDuplicateFinder.spec`. On Linux, `bash .github/scripts/build-appimage.sh 1.7.0` then wraps `dist/FuzzyDuplicateFinder/` in an AppImage.

## Making a release

Releases are built by GitHub Actions from a tag you create first. Nothing builds on a push or a tag push.

1. Bump `VERSION` in `fdf/_version.py` and add a `## [1.7.2] - YYYY-MM-DD` entry to `CHANGELOG.md`, under Unreleased, with its link at the bottom of the file, then commit. The workflow checks both against the tag, and that entry becomes the release notes. The file follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
2. On GitHub, go to **Releases** and click **Draft a new release**.
3. Under **Choose a tag**, type the new tag, like `v1.7.0`, and pick **Create new tag on publish**.
4. Write a title and any notes you want, then **Publish release**.
5. Go to **Actions** and click **Build and release** in the list on the left.
6. Click **Run workflow**, pick the tag you just made under **Use workflow from** (switch to the Tags tab in that menu) or type it in the **Release tag** box, and click **Run workflow**.
7. Wait for it to finish. It runs the full test suite, builds the Linux AppImage, Windows EXE and macOS zip from that tag, and attaches them plus `SHA256SUMS.txt` to the release.

It also adds a generated "Changes since" section to the release notes: your `CHANGELOG.md` entry, the commits since the previous tag grouped into Added, Changed, Fixed and Removed, merged pull requests, and the list of files touched. Your own notes above it are kept. Running the workflow again on the same tag replaces the files and the generated section; it does not duplicate them.

If you run it on a branch with no tag given, on a tag with no release yet, or on a tag that does not match `fdf/_version.py` and `CHANGELOG.md`, it stops right away and says which.

### Pre-releases for testing

To test a build before releasing it, tag a release candidate: `v1.7.2-rc1` (any `-suffix` works, like `-rc2` or `-beta.1`), and tick **Set as a pre-release** when publishing it. Then run the workflow the same way.

- `fdf/_version.py` and `CHANGELOG.md` keep saying 1.7.2. The builds get the full version stamped in, so the app's About box, the file names and the Windows version resource say 1.7.2-rc1.
- The notes start with a line saying it is a pre-release, and come from the 1.7.2 entry in `CHANGELOG.md` as it stands. Keep editing that one entry as fixes land rather than adding one per candidate, and update its date when the final release goes out.
- The first candidate's notes compare against the last release, and each later candidate against the one before it. The final `v1.7.2` (without the pre-release box) compares against the last final release and skips the candidates, so its notes cover everything in 1.7.2.
- The pre-release box has to match the tag: the workflow stops if a `-rc` tag's release is not marked as a pre-release, or a final tag's release is.
- GitHub's "latest release" link skips pre-releases, so the download links in this README keep pointing at the last final release.

## Project layout

```
FuzzyDuplicateFinder/
├── main.py                       entry point: GUI, or CLI when given `scan`
├── fdf/
│   ├── exts.py                   file type tables, the only place they live
│   ├── fingerprints.py           exact, quick, image, video, audio and text fingerprints
│   ├── index.py                  sqlite index and schema upgrades
│   ├── scanner.py                walking, filters, the three hashing passes
│   ├── matcher.py                exact groups, Hamming search, scoring
│   ├── pipeline.py               scan then match, shared by GUI and CLI
│   ├── watchdog.py               memory/CPU watchdog, stalled-file tracking
│   ├── cli.py                    command line mode
│   ├── export.py                 CSV and JSON
│   ├── paths.py                  per-user data, cache and index locations, index location modes
│   ├── logs.py                   app log, crash.log, scan logs beside indexes outside app data
│   ├── trash.py                  which folders have no usable Recycle Bin (Windows)
│   ├── winfacts.py               taskbar app ID and window icon facts for the log (Windows)
│   ├── gui.py                    main window
│   ├── preview.py                background preview loading
│   ├── dialogs.py                options and issues dialogs
│   ├── settings.py               persisted settings
│   ├── theme.py                  light/dark tokens, stylesheet, system detection
│   └── buildinfo.py              Windows version resource values, used by the build only
├── tests/                        pytest suite
├── test-images/
│   ├── images/                   200 graded test images
│   ├── manifest.csv              what each image is, and its score when made
│   └── generate_test_images.py   rebuilds the set
├── assets/                       icons and the desktop entry
├── packaging/appimage/AppRun     AppImage entry point
├── tools/                        icon builder, Linux desktop entry installer
├── .github/workflows/ci.yml      lint and tests
├── .github/workflows/build.yaml   tag builds and release upload
├── .github/scripts/              AppImage packaging, release notes
├── FuzzyDuplicateFinder.spec     PyInstaller build
├── README.md
├── maintenance.md
└── CHANGELOG.md
```

The icon SVGs in `assets/` are the source of truth. After editing one, regenerate the PNG, ICO and ICNS files with `pip install cairosvg Pillow` and `python tools/build_icons.py`.

## License

See [LICENSE](LICENSE).
