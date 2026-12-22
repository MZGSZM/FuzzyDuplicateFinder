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
from contextlib import contextmanager

NETWORK = "network drive"
REMOVABLE = "removable drive"
TURNED_OFF = "Recycle Bin turned off for this drive"
POLICY = "Recycle Bin turned off by policy"
REPORTED = "Windows reports no Recycle Bin for this drive"
VIRTUAL_SUFFIX = "virtual drive"

# File systems Windows itself provides, where the Recycle Bin works on a fixed
# drive. Anything else on a "fixed" drive is a user-mode file system: rclone
# (which names itself "rclone"), SSHFS-Win and other WinFsp or Dokan drives.
# Those report DRIVE_FIXED, so the drive type alone says "has a Recycle Bin",
# but Windows either deletes permanently there or keeps a hidden $RECYCLE.BIN
# folder on the remote. Neither is a Recycle Bin anyone can rely on.
NATIVE_FILE_SYSTEMS = {"NTFS", "REFS", "FAT", "FAT12", "FAT16", "FAT32", "EXFAT", "CSVFS"}


def virtual_reason(file_system):
    return f"{file_system} {VIRTUAL_SUFFIX}"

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


COINIT_APARTMENTTHREADED = 0x2
RPC_E_CHANGED_MODE = 0x80010106


@contextmanager
def com_apartment():
    """
    Initialize COM as a single-threaded apartment on this thread for the block.

    send2trash's Windows build calls SHFileOperationW, which Microsoft
    documents as needing COM initialized as an STA on the calling thread. Qt
    does that for the GUI thread only, so a delete from a worker thread (the
    auto-prune) ran the shell's delete and Recycle Bin code without it. Yields
    True when this call initialized COM (and so uninitializes it after).
    """
    started = False
    if is_windows():
        try:
            import ctypes
            hr = ctypes.windll.ole32.CoInitializeEx(None, COINIT_APARTMENTTHREADED) & 0xFFFFFFFF
            # S_OK or S_FALSE (already initialized here) both need a matching
            # CoUninitialize; RPC_E_CHANGED_MODE (already MTA) does not.
            started = hr in (0, 1)
        except Exception:
            started = False
    try:
        yield started
    finally:
        if started:
            try:
                import ctypes
                ctypes.windll.ole32.CoUninitialize()
            except Exception:
                pass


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


def _file_system(volume):
    """The file system name Windows reports for a volume ("NTFS", "rclone")."""
    import ctypes
    name = ctypes.create_unicode_buffer(261)
    if ctypes.windll.kernel32.GetVolumeInformationW(volume, None, 0, None, None, None,
                                                     name, len(name)):
        return name.value
    return None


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
        volume = self._volume_of(folder)
        vkey = ntpath.normcase(volume)
        if vkey not in self._by_volume:
            self._by_volume[vkey] = self._check_volume(volume)
        return self._by_volume[vkey]

    @staticmethod
    def _volume_of(folder):
        """
        The volume root to ask about. GetVolumePathNameW is right for local
        drives and NTFS mount points, but on a WinFsp drive (rclone) it can
        answer with the folder itself ("X:\\fixed\\"), where neither the file
        system nor the Recycle Bin can be looked up. Then the drive root is
        the volume.
        """
        root = ntpath.splitdrive(folder)[0] + "\\"
        try:
            volume = _volume_path(folder)
        except Exception:
            volume = None
        if not volume:
            return root
        if ntpath.normcase(volume) != ntpath.normcase(root) and root != "\\":
            try:
                usable = bool(_file_system(volume))
            except Exception:
                usable = False
            if not usable:
                return root
        return volume

    def _check_volume(self, volume):
        if _is_unc(volume):
            return NETWORK
        reason = _NO_BIN_DRIVE_TYPES.get(_drive_type(volume))
        if reason:
            return reason
        try:
            file_system = _file_system(volume)
        except Exception:
            file_system = None
        if file_system and file_system.upper() not in NATIVE_FILE_SYSTEMS:
            return virtual_reason(file_system)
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
        # Last, ask the shell itself. On rclone drives SHQueryRecycleBinW fails
        # (unrecognized volume) and deletes there are permanent; on a normal
        # drive it succeeds even before any file has been recycled.
        try:
            answer = _query_recycle_bin(volume)
        except Exception:
            answer = None
        if isinstance(answer, str):
            return REPORTED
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
          TURNED_OFF: "turned off for this drive", POLICY: "turned off by policy",
          REPORTED: "Windows reports none for this drive"}
_WHERE = {NETWORK: "on a network drive", REMOVABLE: "on a removable drive",
          TURNED_OFF: "on a drive with the Recycle Bin turned off",
          POLICY: "on a drive with the Recycle Bin turned off",
          REPORTED: "on a drive without a Recycle Bin"}


def short_reason(reason):
    """For the preview line: "No Recycle Bin (network drive)"."""
    return _SHORT.get(reason, reason)


def _where(reason):
    if reason in _WHERE:
        return _WHERE[reason]
    if reason.endswith(VIRTUAL_SUFFIX):
        return "on a virtual drive"
    return "on a drive without a Recycle Bin"


def where_phrase(reasons):
    """For counts: "on a network drive", or a general phrase for mixed reasons."""
    phrases = {_where(r) for r in reasons}
    return phrases.pop() if len(phrases) == 1 else "on drives without a Recycle Bin"


# -----------------------------------------------------------------------------
# Diagnostics
# -----------------------------------------------------------------------------

DRIVE_TYPE_NAMES = {0: "unknown", 1: "no root directory", DRIVE_REMOVABLE: "removable",
                    DRIVE_FIXED: "fixed", DRIVE_REMOTE: "network", DRIVE_CDROM: "CD/DVD",
                    DRIVE_RAMDISK: "RAM disk"}


def _query_recycle_bin(volume):
    """(items, bytes) in this volume's Recycle Bin per SHQueryRecycleBinW, or
    the failing HRESULT as a string."""
    import ctypes

    class SHQUERYRBINFO(ctypes.Structure):
        _fields_ = [("cbSize", ctypes.c_uint32), ("i64Size", ctypes.c_int64),
                    ("i64NumItems", ctypes.c_int64)]

    info = SHQUERYRBINFO()
    info.cbSize = ctypes.sizeof(info)
    hr = ctypes.windll.shell32.SHQueryRecycleBinW(volume, ctypes.byref(info)) & 0xFFFFFFFF
    if hr:
        return f"HRESULT 0x{hr:08X}"
    return (int(info.i64NumItems), int(info.i64Size))


def volume_facts(folder):
    """Everything this module looks at for one folder, for `diagnose`."""
    folder = ntpath.abspath(_plain(folder))
    facts = {"folder": folder, "unc path": _is_unc(folder)}
    checks = (
        ("volume", lambda: _volume_path(folder)),
    )
    for name, get in checks:
        try:
            facts[name] = get()
        except Exception as exc:
            facts[name] = f"error: {exc}"
    volume = facts.get("volume") if isinstance(facts.get("volume"), str) else None
    volume = volume or ntpath.splitdrive(folder)[0] + "\\"
    more = (
        ("drive type", lambda: DRIVE_TYPE_NAMES.get(_drive_type(volume), "?")),
        ("file system", lambda: _file_system(volume)),
        ("volume GUID", lambda: _volume_guid(volume)),
        ("NukeOnDelete", lambda: _nuke_on_delete(_volume_guid(volume) or "")),
        ("NoRecycleFiles policy", _policy_no_recycle),
        ("$RECYCLE.BIN at volume root", lambda: ntpath.isdir(ntpath.join(volume, "$RECYCLE.BIN"))),
        ("SHQueryRecycleBin (items, bytes)", lambda: _query_recycle_bin(volume)),
    )
    for name, get in more:
        try:
            facts[name] = get()
        except Exception as exc:
            facts[name] = f"error: {exc}"
    facts["app's verdict"] = TrashChecker().reason(folder) or "has a Recycle Bin"
    return facts
