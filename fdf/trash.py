"""
Does deleting here go to the Recycle Bin?

Deletes go through send2trash, which on Windows asks the shell to "recycle if
possible" with its confirmation prompts turned off. Where a drive has no
Recycle Bin, Windows quietly deletes the file for good and send2trash still
reports success. This module finds those places before anything is deleted, so
the app can say so.

Only Windows deletes silently. On Linux, send2trash moves files on other drives
into a hidden .Trash-<uid> folder on that drive, or raises an error. On macOS,
trashing on a volume without a Trash fails with an error. Both are already
visible to the user, so on those platforms every folder counts as having a bin.

Qt-free. Every Windows call is a small module-level function so the tests can
replace them on any platform, and paths are handled with ntpath (Windows path
rules) since only Windows paths ever reach the checks.
"""

from __future__ import annotations

import ntpath
import sys

NETWORK = "network drive"
REMOVABLE = "removable drive"
TURNED_OFF = "Recycle Bin turned off for this drive"
POLICY = "Recycle Bin turned off by policy"

# GetDriveTypeW results.
DRIVE_REMOVABLE = 2
DRIVE_FIXED = 3
DRIVE_REMOTE = 4
DRIVE_CDROM = 5
DRIVE_RAMDISK = 6

_NO_BIN_DRIVE_TYPES = {
    DRIVE_REMOTE: NETWORK,
    DRIVE_REMOVABLE: REMOVABLE,
    DRIVE_CDROM: REMOVABLE,
    DRIVE_RAMDISK: REMOVABLE,
}

_BITBUCKET = r"Software\Microsoft\Windows\CurrentVersion\Explorer\BitBucket\Volume"
_POLICIES = r"Software\Microsoft\Windows\CurrentVersion\Policies\Explorer"


def is_windows():
    return sys.platform == "win32"


# -----------------------------------------------------------------------------
# Windows calls. Each returns None (or False) when it cannot answer.
# -----------------------------------------------------------------------------

def _volume_path(path):
    """Root of the volume a path is on: "C:\\", "Z:\\", "\\\\server\\share\\", or
    the folder an NTFS mount point is mounted at."""
    import ctypes
    buf = ctypes.create_unicode_buffer(32768)
    if ctypes.windll.kernel32.GetVolumePathNameW(path, buf, len(buf)):
        return buf.value
    return None


def _drive_type(volume):
    import ctypes
    return ctypes.windll.kernel32.GetDriveTypeW(volume)


def _volume_guid(volume):
    """"{1234-...}" for a local volume, None for network shares."""
    import ctypes
    buf = ctypes.create_unicode_buffer(64)
    if not ctypes.windll.kernel32.GetVolumeNameForVolumeMountPointW(volume, buf, len(buf)):
        return None
    name = buf.value                      # \\?\Volume{GUID}\
    start, end = name.find("{"), name.find("}")
    return name[start:end + 1] if 0 <= start < end else None


def _read_dword(hive, key, value):
    import winreg
    try:
        with winreg.OpenKey(hive, key) as handle:
            data, kind = winreg.QueryValueEx(handle, value)
    except OSError:
        return None
    return data if kind == winreg.REG_DWORD else None


def _nuke_on_delete(guid):
    """The "Don't move files to the Recycle Bin" option for one drive. Windows
    only writes the key once that drive's setting has been changed."""
    import winreg
    return _read_dword(winreg.HKEY_CURRENT_USER, rf"{_BITBUCKET}\{guid}", "NukeOnDelete") == 1


def _policy_no_recycle():
    import winreg
    return any(_read_dword(hive, _POLICIES, "NoRecycleFiles") == 1
               for hive in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE))


# -----------------------------------------------------------------------------
# The check
# -----------------------------------------------------------------------------

def _is_unc(path):
    """\\\\server\\share and \\\\?\\UNC\\server\\share, but not \\\\?\\C:\\ long paths."""
    p = path.replace("/", "\\")
    if p.upper().startswith("\\\\?\\UNC\\"):
        return True
    return p.startswith("\\\\") and not p.startswith("\\\\?\\") and not p.startswith("\\\\.\\")


def _plain(path):
    """Drop the long-path prefixes Windows accepts: \\\\?\\C:\\ becomes C:\\ and
    \\\\?\\UNC\\server becomes \\\\server."""
    p = path.replace("/", "\\")
    if p.upper().startswith("\\\\?\\UNC\\"):
        return "\\\\" + p[8:]
    if p.startswith("\\\\?\\"):
        return p[4:]
    return p


class TrashChecker:
    """
    Answers "no Recycle Bin here, because..." for folders and files. Results
    are cached per volume and per folder for the life of the checker. The GUI
    makes a new one for every Start Scan and Load Index, so a folder that moved
    to a different kind of drive is noticed.
    """

    def __init__(self):
        self._by_volume = {}
        self._by_folder = {}
        self._policy = None

    def reason(self, folder):
        """None when deletes from this folder go to the Recycle Bin, otherwise a
        short reason for the user. Any failure counts as "has a bin": the check
        must never block a delete it cannot judge."""
        if not is_windows() or not folder:
            return None
        folder = ntpath.abspath(_plain(folder))
        key = ntpath.normcase(folder)
        if key not in self._by_folder:
            try:
                self._by_folder[key] = self._check(folder)
            except Exception:
                self._by_folder[key] = None
        return self._by_folder[key]

    def _check(self, folder):
        if _is_unc(folder):
            return NETWORK
        volume = _volume_path(folder) or ntpath.splitdrive(folder)[0] + "\\"
        vkey = ntpath.normcase(volume)
        if vkey not in self._by_volume:
            self._by_volume[vkey] = self._check_volume(volume)
        return self._by_volume[vkey]

    def _check_volume(self, volume):
        if _is_unc(volume):
            return NETWORK
        reason = _NO_BIN_DRIVE_TYPES.get(_drive_type(volume))
        if reason:
            return reason
        if self._policy is None:
            try:
                self._policy = bool(_policy_no_recycle())
            except Exception:
                self._policy = False
        if self._policy:
            return POLICY
        guid = _volume_guid(volume)
        if guid and _nuke_on_delete(guid):
            return TURNED_OFF
        return None

    def file_reason(self, path):
        """Same as reason() for the folder a file is in. No stat of the file,
        which matters on slow network drives with thousands of files."""
        return self.reason(ntpath.dirname(ntpath.abspath(_plain(path)))) if path else None

    def folders_without_bin(self, folders):
        """[(folder, reason)] for the folders whose deletes are permanent, in
        the order given."""
        out = []
        for folder in folders:
            reason = self.reason(folder)
            if reason:
                out.append((folder, reason))
        return out

    def split(self, paths):
        """(recycled, permanent) where permanent is [(path, reason)]."""
        recycled, permanent = [], []
        for path in paths:
            reason = self.file_reason(path)
            if reason:
                permanent.append((path, reason))
            else:
                recycled.append(path)
        return recycled, permanent


_SHORT = {NETWORK: "network drive", REMOVABLE: "removable drive",
          TURNED_OFF: "turned off for this drive", POLICY: "turned off by policy"}
_WHERE = {NETWORK: "on a network drive", REMOVABLE: "on a removable drive",
          TURNED_OFF: "on a drive with the Recycle Bin turned off",
          POLICY: "on a drive with the Recycle Bin turned off"}


def short_reason(reason):
    """For the preview line: "No Recycle Bin (network drive)"."""
    return _SHORT.get(reason, reason)


def where_phrase(reasons):
    """For counts: "on a network drive", or a general phrase for mixed reasons."""
    phrases = {_WHERE.get(r, "on a drive without a Recycle Bin") for r in reasons}
    return phrases.pop() if len(phrases) == 1 else "on drives without a Recycle Bin"
