# Maintenance

A checklist for keeping Fuzzy Duplicate Finder healthy. Run through it every couple of months, and before any release that has been sitting for a while. Most of it takes ten minutes when nothing is broken.

Nothing in this repo pins exact versions. Python packages have minimums only, the workflows use `python-version: '3.x'` and floating action majors, and the AppImage tool comes from its continuous release. That keeps things current without manual bumps, but it means something upstream can break a build with no change on our side. This checklist is how you catch that before a release does.

## 1. Run the test suite against current packages

I use a throwaway venv so stale local packages cannot hide a problem:

```
python -m venv /tmp/fdf-check
. /tmp/fdf-check/bin/activate
pip install -U pip
pip install -U -r requirements-dev.txt
python -m pytest
ruff check .
```

On Windows activate with `\tmp\fdf-check\Scripts\activate`, or whichever path you used.

If tests fail, look at what upgraded (`pip list --outdated` in your normal environment shows what moved). The usual suspects:

- **librosa** changes function signatures between majors. Everything the app uses is in `fdf/fingerprints.py` (`feature.chroma_stft`). 1.0 dropped audioread, which is why `.m4a`/`.aac`/`.wma` go through `ffmpeg` directly.
- **numpy** removes deprecated APIs. `np.bitwise_count` is used when present, with a lookup-table fallback.
- **PyQt6** occasionally renames enums. The GUI tests catch most of it.
- **OpenCV** changes how many frames it reports for some containers. `test_video_hash_survives_rescale` covers the seeking path.
- **Pillow** changes which optional image formats it registers. `fdf/exts.py` only enables `.avif`/`.heic`/`.jxl` when Pillow says it can open them.

If a fix is not quick, raise the minimum in `requirements.txt` to the last version that works and note it in `CHANGELOG.md`. Never pin with `==`.

## 2. Check the CI runs

Open the Actions tab and look at the latest **CI** run on `main`. If it has gone stale, re-run it: a green run from two months ago says nothing about today's packages.

## 3. Check the GitHub Actions versions

The workflows use `actions/checkout`, `actions/setup-python`, `actions/upload-artifact` and `actions/download-artifact` at a major tag. New majors come out roughly once a year, usually because GitHub moves to a newer Node. To see the latest majors:

```
for a in checkout setup-python upload-artifact download-artifact; do
  printf '%s: ' "$a"
  git ls-remote --tags "https://github.com/actions/$a" | grep -oE 'refs/tags/v[0-9]+$' | sort -V | tail -1
done
```

If any is newer than what `.github/workflows/*.yml` uses, bump it and read that action's release notes for breaking changes. Deprecation warnings in the run logs are the early sign.

## 4. Check the Linux build runner

`build.yaml` builds the AppImage on `ubuntu-22.04`, the oldest runner GitHub offers, so the AppImage works on older distros. GitHub announces runner retirements on their changelog well ahead. When 22.04 is on its way out, change it to the next oldest (`ubuntu-24.04`). The cost is that the AppImage then needs glibc 2.39 or newer; update the requirement line in the README's Linux install section to match.

## 5. Check the newest Python

`'3.x'` means a new Python release gets picked up by CI on its own, usually in October. numba and llvmlite (pulled in by librosa) tend to be the last to publish wheels for a new Python. If CI breaks right after a Python release with a build error from numba or llvmlite, that is the cause. The fix until wheels exist is to set `python-version: '3.13'` (or whichever the last working one is) in both workflows, with a comment, and remove it again at the next check.

To see whether a dependency has wheels for a version yet:

```
pip download --no-deps --only-binary=:all: --python-version 3.15 numba -d /tmp/wheels
```

## 6. Do a test release build

The release workflow only runs on a tag, so after any of the changes above, prove it still builds before you need it:

1. Make a throwaway pre-release on the Releases page, tagged with the version already in `fdf/_version.py` plus a test suffix (like `v1.7.2-test1` while it says 1.7.2), ticking **Set as a pre-release**. The workflow refuses a tag that does not match `fdf/_version.py` and a `CHANGELOG.md` entry, so `v0.0.0-test` no longer works.
2. Run **Build and release** on that tag (see "Making a release" in the README).
3. Download the AppImage and check it starts. Ideally do the same with the Windows EXE and macOS zip.
4. Delete the test release and its tag afterwards (Releases page, then Tags).

Things that have broken frozen builds in the past, and where to look:

- **librosa or numba fails to import in the build only.** PyInstaller's hooks for them live in `pyinstaller-hooks-contrib`, which updates with PyInstaller. `NUMBA_CACHE_DIR` is set in `fdf/fingerprints.py` for frozen builds because numba cannot cache inside a bundle otherwise.
- **Qt platform plugin errors on Linux** ("could not load the Qt platform plugin xcb"). The build runner installs `libxcb-cursor0` and friends so PyInstaller bundles them. If Qt adds a new system dependency, add it to the apt line in `build.yaml`.
- **appimagetool changes its options.** It comes from the continuous release at build time. Check `.github/scripts/build-appimage.sh` against its README.

## 7. Fingerprint format changes

If you change how any fuzzy fingerprint is computed (image, video, audio or text), bump `FINGERPRINT_VERSION` in `fdf/fingerprints.py`. Every existing index then recomputes those fingerprints on the next scan instead of comparing old hashes with new ones. Exact hashes are not affected and are kept. Add a test that shows the new fingerprint still matches what it should and rejects what it should.

If you add a column to the index, add it to `COLUMNS` in `fdf/index.py`. Existing indexes get it automatically through `ALTER TABLE`. `test_index_upgrades_old_schema` covers the upgrade path from 1.5 indexes.

## 8. Things that must not change

- **`WINDOWS_APP_USER_MODEL_ID` in `fdf/__init__.py`.** It is the app's identity on the Windows taskbar. Changing it splits every existing taskbar pin from the running app, and brings back the path-dependent missing icon for anyone whose pin still points at the old identity. Leave it alone forever.
- **Index file names** (`index-<id>.db`, `.fdf-index-<id>.db`, `fdf-index-<id>.db`) and the id from `folder_set_key()` in `fdf/paths.py`. Changing either makes every existing index invisible, so every user's next scan starts from zero.
- **The no-fallback rule for index locations.** `resolve_index()` returns a problem instead of a path whenever it cannot use the configured location, and the GUI and CLI ask. Never add a silent fallback to the app data folder: the in-folder mode exists so file paths from an encrypted disk do not land on another disk. The same goes for scan logs: `fdf.logs.scan_log()` drops messages it cannot write beside the index rather than sending them to the app log. Any new module that logs file paths during a scan must be listed in `SCAN_LOGGERS` in `fdf/logs.py`, or its messages go to the app log in app data.
- **Crash capture comes first.** `main.py` sets up the app log, `install_crash_handlers()` and the startup line before anything else, and `sys.excepthook` must stay replaced: with Python's default hook, PyQt6 aborts the whole process on an exception in a slot, leaving nothing in any log. Keep `crash.log` open for the life of the process; `faulthandler` cannot open a file once the process is crashing.
- **Deletes off the GUI thread need a COM apartment.** Any worker thread that calls `send2trash` on Windows must do it inside `trash.com_apartment()`, as `PruneWorker` does. Qt only initializes COM on the GUI thread.
- **Permanent deletes are always confirmed.** Every delete path in `fdf/gui.py` asks `TrashChecker` (`fdf/trash.py`) first, and a file without a Recycle Bin is never deleted without the "Delete Permanently" prompt, whatever the confirmation setting says. A new way to delete files (a new button, a batch action) must do the same.

## 9. send2trash upgrades

`fdf/trash.py` exists because send2trash on Windows asks for "recycle if possible" with the shell's confirmations turned off, so a drive without a Recycle Bin gets a silent permanent delete. The Windows build uses send2trash's legacy backend (`send2trash/win/legacy.py`, `SHFileOperationW`), because pywin32 is not a dependency; adding pywin32 switches it to `modern.py` (`IFileOperation`). After upgrading send2trash, read whichever of the two the build uses. If its flags change (`fFlags` in `legacy.py`, `SetOperationFlags` in `modern.py`), in particular if `FOF_NOCONFIRMATION` goes away, or it starts refusing to delete where it cannot recycle, the warnings may become redundant or need rewording. On Linux, check that `plat_other.py` still uses `.Trash-<uid>` folders on other drives, since the README describes that.

## 10. Windows version resource

The Windows build carries a version resource (Explorer's Properties > Details tab) built in `FuzzyDuplicateFinder.spec` from `fdf/buildinfo.py`. The release workflow checks that the EXE's ProductVersion matches the tag. If that check fails after a PyInstaller upgrade, look at `PyInstaller.utils.win32.versioninfo`: the spec builds a `VSVersionInfo` from its classes, and their constructor arguments are what could change.

## 11. Test images

After any change to fingerprints or scoring, scan `test-images/images` and compare against its `manifest.csv`. If the results moved on purpose, refresh the manifest's measured columns with `python3 test-images/generate_test_images.py /tmp/fresh .` and copy `/tmp/fresh/manifest.csv` over the old one. The images come out identical, so only the scores change. Then update the "Test images" section of the README with the new results.

## 12. Scripts

All shell scripts must pass shellcheck, which CI enforces:

```
shellcheck .github/scripts/*.sh packaging/appimage/AppRun tools/*.sh
```

## 13. Record what you did

Add what you changed to `CHANGELOG.md`, even if it is only dependency minimums, so the next release notes pick it up:

- Work that is not going out yet goes under `## [Unreleased]`. For a release, give it its own `## [X.Y.Z] - YYYY-MM-DD` heading below that, newest version first.
- Use only these sections, and leave out empty ones: Added, Changed, Deprecated, Removed, Fixed, Security.
- Write for the people using the app, with the reason in the entry itself. Always list deprecations and removals, and start breaking changes with "Breaking:".
- Add the version's compare link at the bottom and point the Unreleased link at the new tag.
- Mark a pulled release: `## [X.Y.Z] - YYYY-MM-DD [YANKED]`.

`tests/test_changelog.py` checks the format, so CI says so if something is off.
