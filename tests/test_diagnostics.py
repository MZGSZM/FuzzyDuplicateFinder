"""Crash capture, the auto-prune worker, and the diagnose command."""

import faulthandler
import logging
import os
import sys
import threading

import pytest

from fdf import cli, logs, trash, winfacts


@pytest.fixture
def restore_hooks():
    saved = (sys.excepthook, threading.excepthook, logs._crash_file, logs._on_uncaught)
    yield
    sys.excepthook, threading.excepthook = saved[0], saved[1]
    if logs._crash_file is not None and logs._crash_file is not saved[2]:
        faulthandler.disable()
        logs._crash_file.close()
    logs._crash_file, logs._on_uncaught = saved[2], saved[3]


class _Collect(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


@pytest.fixture
def collected():
    handler = _Collect()
    root = logging.getLogger()
    old = root.level
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    yield handler.records
    root.removeHandler(handler)
    root.setLevel(old)


def test_crash_log_is_created_and_old_ones_kept(tmp_path, restore_hooks):
    (tmp_path / "crash.log").write_text("Fatal Python error: last time\n")
    logs._crash_file = None
    path = logs.install_crash_handlers(str(tmp_path))
    assert path == str(tmp_path / "crash.log")
    assert os.path.getsize(path) == 0
    kept = [p.name for p in tmp_path.glob("crash-*.log")]
    assert len(kept) == 1
    assert "last time" in (tmp_path / kept[0]).read_text()
    assert faulthandler.is_enabled()


def test_only_newest_crash_logs_kept(tmp_path, restore_hooks):
    for n in range(8):
        (tmp_path / f"crash-2026010{n}-000000.log").write_text("x")
    logs._crash_file = None
    logs.install_crash_handlers(str(tmp_path))
    assert len(list(tmp_path.glob("crash-*.log"))) == logs.CRASH_LOGS_KEPT


def test_uncaught_exception_is_logged_not_fatal(tmp_path, restore_hooks, collected):
    shown = []
    logs._crash_file = None
    logs.install_crash_handlers(str(tmp_path))
    logs.on_uncaught_exception(lambda exc_type, exc: shown.append(exc_type.__name__))
    try:
        raise ValueError("boom in a slot")
    except ValueError:
        sys.excepthook(*sys.exc_info())
    record = [r for r in collected if r.name == "fdf.crash"][-1]
    assert record.levelno == logging.CRITICAL and record.exc_info[1].args == ("boom in a slot",)
    assert shown == ["ValueError"]


def test_thread_exception_is_logged(tmp_path, restore_hooks, collected):
    logs._crash_file = None
    logs.install_crash_handlers(str(tmp_path))

    def explode():
        raise RuntimeError("boom in a thread")

    worker = threading.Thread(target=explode, name="worker-x")
    worker.start()
    worker.join()
    record = [r for r in collected if r.name == "fdf.crash"][-1]
    assert "worker-x" in record.getMessage()


def test_startup_line(collected):
    logs.log_startup("9.9.9")
    assert any("Starting 9.9.9" in r.getMessage() for r in collected)


def test_qt_messages_reach_the_log(collected):
    from PyQt6.QtCore import qWarning
    logs.install_qt_message_handler()
    qWarning(b"something odd from Qt")
    assert any(r.name == "fdf.qt" and "something odd" in r.getMessage() for r in collected)


def test_com_apartment_is_a_no_op_elsewhere(monkeypatch):
    monkeypatch.setattr(trash, "is_windows", lambda: False)
    with trash.com_apartment() as started:
        assert started is False


def test_winfacts_quiet_off_windows(monkeypatch):
    monkeypatch.setattr(winfacts, "is_windows", lambda: False)
    assert winfacts.process_app_id() is None
    assert winfacts.window_icons(1234) is None
    assert winfacts.startup_facts() is None


def test_prune_worker_always_reports(qapp_for_worker, monkeypatch, tmp_path):
    from fdf import gui
    files = []
    for n in range(3):
        f = tmp_path / f"f{n}.txt"
        f.write_text("x")
        files.append(str(f))

    calls = []

    def flaky(path):
        calls.append(path)
        if len(calls) == 2:
            raise KeyboardInterrupt      # not an Exception: escapes the per-file catch
        os.remove(path)

    monkeypatch.setattr(gui, "send2trash", flaky)
    worker = gui.PruneWorker(files)
    results = []
    worker.prune_finished.connect(lambda t, f: results.append((t, f)))
    worker.run()                          # same thread: no event loop needed
    trashed, failed = results[0]
    assert trashed == files[:1]
    assert {p for p, _e in failed} == set(files[1:])


@pytest.fixture
def qapp_for_worker():
    os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
    from PyQt6.QtWidgets import QApplication
    return QApplication.instance() or QApplication([])


# -----------------------------------------------------------------------------
# diagnose
# -----------------------------------------------------------------------------

def test_diagnose_report_off_windows(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(trash, "is_windows", lambda: False)
    out = tmp_path / "report.txt"
    assert cli.main(["prog", "diagnose", str(tmp_path), "--out", str(out), "--no-open"]) == 0
    text = out.read_text()
    assert "Not Windows" in text and str(tmp_path) in text


def test_probe_verdicts(tmp_path, monkeypatch):
    monkeypatch.setattr(trash, "is_windows", lambda: True)
    counts = iter([(4, 100), (5, 160)])
    monkeypatch.setattr(trash, "volume_facts",
                        lambda folder: {"SHQueryRecycleBin (items, bytes)": next(counts)})
    monkeypatch.setattr(trash, "com_apartment", _no_com)
    result = cli.probe_recycle_bin(str(tmp_path), delete=os.remove)
    assert result["verdict"].startswith("went to the Recycle Bin")

    counts = iter([(4, 100), (4, 100)])
    result = cli.probe_recycle_bin(str(tmp_path), delete=os.remove)
    assert result["verdict"].startswith("probably deleted permanently")

    counts = iter([(4, 100), (4, 100)])
    result = cli.probe_recycle_bin(str(tmp_path), delete=lambda p: None)
    assert result["verdict"].startswith("the file is still there")


def test_volume_facts_with_fake_windows(monkeypatch):
    monkeypatch.setattr(trash, "is_windows", lambda: True)
    monkeypatch.setattr(trash, "_volume_path", lambda p: "X:\\")
    monkeypatch.setattr(trash, "_drive_type", lambda v: trash.DRIVE_FIXED)
    monkeypatch.setattr(trash, "_file_system", lambda v: "rclone")
    monkeypatch.setattr(trash, "_volume_guid", lambda v: None)
    monkeypatch.setattr(trash, "_nuke_on_delete", lambda g: False)
    monkeypatch.setattr(trash, "_policy_no_recycle", lambda: False)
    monkeypatch.setattr(trash, "_query_recycle_bin", lambda v: "HRESULT 0x80004005")
    facts = trash.volume_facts("X:\\copyparty")
    assert facts["drive type"] == "fixed"
    assert facts["file system"] == "rclone"
    assert facts["app's verdict"] == "rclone virtual drive"


class _no_com:
    def __enter__(self):
        return False

    def __exit__(self, *exc):
        return False
