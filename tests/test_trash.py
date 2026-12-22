"""Recycle Bin detection, with every Windows call replaced so it runs anywhere."""

import pytest

from fdf import trash

DRIVES = {
    "C:\\": trash.DRIVE_FIXED,
    "D:\\": trash.DRIVE_FIXED,          # local, but the bin is turned off
    "E:\\": trash.DRIVE_REMOVABLE,
    "R:\\": trash.DRIVE_CDROM,
    "Z:\\": trash.DRIVE_REMOTE,         # mapped WebDAV drive
    "C:\\Mounts\\Big\\": trash.DRIVE_FIXED,
}
GUIDS = {"C:\\": "{c}", "D:\\": "{d}", "C:\\Mounts\\Big\\": "{big}"}
FILE_SYSTEMS = {"X:\\": "FUSE-rclone", "F:\\": "exFAT", "S:\\": "FUSE-SSHFS",
                "W:\\": "FUSE-rclone"}
NO_BIN_REPORTED = {"Q:\\"}


@pytest.fixture
def windows(monkeypatch):
    calls = {"volume": 0, "policy": 0}
    state = {"policy": False, "nuke": {"{d}"}}

    def volume_path(path):
        calls["volume"] += 1
        if path.lower().startswith("c:\\mounts\\big"):
            return "C:\\Mounts\\Big\\"
        if path.lower().startswith("w:\\"):
            # What WinFsp really answered on CI: the folder, not the drive.
            return path.rstrip("\\") + "\\"
        return path[:3]

    def policy():
        calls["policy"] += 1
        return state["policy"]

    monkeypatch.setattr(trash, "is_windows", lambda: True)
    monkeypatch.setattr(trash, "_volume_path", volume_path)
    monkeypatch.setattr(trash, "_drive_type", lambda v: DRIVES.get(v, trash.DRIVE_FIXED))
    monkeypatch.setattr(trash, "_volume_guid", lambda v: GUIDS.get(v))
    def file_system(volume):
        # Drive roots and the NTFS mount point answer; WinFsp folders do not.
        if len(volume) == 3 or "Mounts" in volume:
            return FILE_SYSTEMS.get(volume, "NTFS")
        return None

    monkeypatch.setattr(trash, "_file_system", file_system)
    monkeypatch.setattr(trash, "_query_recycle_bin",
                        lambda v: "HRESULT 0x800703ED" if v in NO_BIN_REPORTED else (0, 0))
    monkeypatch.setattr(trash, "_nuke_on_delete", lambda g: g in state["nuke"])
    monkeypatch.setattr(trash, "_policy_no_recycle", policy)
    return calls, state


@pytest.mark.parametrize("folder, expected", [
    ("C:\\Photos", None),
    ("D:\\Backup", trash.TURNED_OFF),
    ("E:\\DCIM", trash.REMOVABLE),
    ("R:\\", trash.REMOVABLE),
    ("Z:\\dav\\photos", trash.NETWORK),
    ("\\\\nas\\share\\photos", trash.NETWORK),
    ("\\\\host@SSL\\DavWWWRoot\\photos", trash.NETWORK),
    ("\\\\?\\UNC\\nas\\share", trash.NETWORK),
    ("\\\\?\\C:\\Photos", None),
    ("X:\\copyparty\\photos", "FUSE-rclone virtual drive"),
    ("W:\\fixed", "FUSE-rclone virtual drive"),
    ("Q:\\stuff", trash.REPORTED),
    ("S:\\home", "FUSE-SSHFS virtual drive"),
    ("F:\\Backup", None),
])
def test_reasons(windows, folder, expected):
    assert trash.TrashChecker().reason(folder) == expected


def test_mount_point_is_judged_by_its_own_volume(windows):
    _calls, state = windows
    state["nuke"] = {"{big}"}
    checker = trash.TrashChecker()
    assert checker.reason("C:\\Mounts\\Big\\Videos") == trash.TURNED_OFF
    assert checker.reason("C:\\Photos") is None


def test_policy_applies_to_every_local_drive(windows):
    _calls, state = windows
    state["policy"] = True
    checker = trash.TrashChecker()
    assert checker.reason("C:\\Photos") == trash.POLICY
    # More specific reasons win.
    assert checker.reason("Z:\\dav") == trash.NETWORK


def test_results_are_cached(windows):
    calls, _state = windows
    checker = trash.TrashChecker()
    for _ in range(3):
        checker.reason("C:\\Photos")
        checker.file_reason("C:\\Photos\\a.jpg")
        checker.file_reason("C:\\Photos\\b.jpg")
    assert calls["volume"] == 1
    assert calls["policy"] == 1
    # A new checker looks again, which is how Start Scan picks up a drive change.
    trash.TrashChecker().reason("C:\\Photos")
    assert calls["volume"] == 2


def test_failures_count_as_having_a_bin(windows, monkeypatch):
    def broken(_volume):
        raise OSError("call failed")

    monkeypatch.setattr(trash, "_drive_type", broken)
    assert trash.TrashChecker().reason("C:\\Photos") is None


def test_missing_registry_key_means_bin(windows):
    _calls, state = windows
    state["nuke"] = set()
    assert trash.TrashChecker().reason("D:\\Backup") is None


def test_split_and_folders(windows):
    checker = trash.TrashChecker()
    recycled, permanent = checker.split(["C:\\a\\1.jpg", "Z:\\b\\2.jpg", "E:\\3.jpg"])
    assert recycled == ["C:\\a\\1.jpg"]
    assert permanent == [("Z:\\b\\2.jpg", trash.NETWORK), ("E:\\3.jpg", trash.REMOVABLE)]
    assert checker.folders_without_bin(["C:\\a", "Z:\\b"]) == [("Z:\\b", trash.NETWORK)]


def test_other_platforms_always_have_a_bin(monkeypatch):
    monkeypatch.setattr(trash, "is_windows", lambda: False)
    checker = trash.TrashChecker()
    assert checker.reason("/mnt/webdav") is None
    assert checker.split(["/mnt/webdav/a.jpg"]) == (["/mnt/webdav/a.jpg"], [])


def test_wording():
    assert trash.short_reason(trash.NETWORK) == "network drive"
    assert trash.where_phrase({trash.NETWORK}) == "on a network drive"
    assert trash.where_phrase({trash.TURNED_OFF, trash.POLICY}) == \
        "on a drive with the Recycle Bin turned off"
    assert trash.where_phrase({trash.NETWORK, trash.REMOVABLE}) == \
        "on drives without a Recycle Bin"


def test_file_system_failure_counts_as_native(windows, monkeypatch):
    def broken(_volume):
        raise OSError("no answer")

    monkeypatch.setattr(trash, "_file_system", broken)
    assert trash.TrashChecker().reason("X:\\copyparty") is None
    # The other checks still run.
    assert trash.TrashChecker().reason("Z:\\dav") == trash.NETWORK


def test_virtual_drive_wording():
    reason = trash.virtual_reason("rclone")
    assert trash.short_reason(reason) == "rclone virtual drive"
    assert trash.where_phrase({reason}) == "on a virtual drive"
    assert trash.where_phrase({reason, trash.virtual_reason("Dokan")}) == "on a virtual drive"


@pytest.mark.skipif(not trash.is_windows(), reason="real Windows calls")
def test_real_windows_local_folder_has_a_bin(tmp_path):
    """On a real Windows machine, a temp folder on a local NTFS drive must
    count as having a Recycle Bin, with every call answering."""
    facts = trash.volume_facts(str(tmp_path))
    assert facts["drive type"] == "fixed"
    assert facts["file system"] == "NTFS"
    assert isinstance(facts["SHQueryRecycleBin (items, bytes)"], tuple)
    assert trash.TrashChecker().reason(str(tmp_path)) is None
    with trash.com_apartment() as started:
        assert started is True
