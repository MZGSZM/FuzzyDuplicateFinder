"""
Logging setup shared by the GUI and the CLI.

The app log lives in the app data folder. A scan whose index lives anywhere
else (inside a scanned folder, a custom folder, a file picked by hand) logs to
a file beside that index instead, so file paths from an encrypted disk never
end up in a log on another disk. Nothing is redacted: the scan log is a normal,
complete log, it is just stored with the data it describes.
"""

from __future__ import annotations

import faulthandler
import glob
import logging
import logging.handlers
import os
import platform
import sys
import threading
import time
from contextlib import contextmanager

from .paths import log_dir, scan_log_path

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
APP_LOG_NAME = "fuzzy-duplicate-finder.log"
CRASH_LOG_NAME = "crash.log"
CRASH_LOGS_KEPT = 5
MAX_BYTES = 1_000_000
BACKUPS = 2

crash_log = logging.getLogger("fdf.crash")

# Every logger that can write a file path during a scan or re-match. Child
# loggers follow their parent.
SCAN_LOGGERS = (
    "fdf.scan",
    "fdf.scanner",
    "fdf.watchdog",
    "fdf.matcher",
    "fdf.index",
    "fdf.pipeline",
    "fdf.fingerprints",
)


def _file_handler(path):
    handler = logging.handlers.RotatingFileHandler(
        path, maxBytes=MAX_BYTES, backupCount=BACKUPS, encoding="utf-8",
    )
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    return handler


def setup_app_log():
    """Rotating app log in the app data folder. Returns the handler, or None
    when the folder cannot be written."""
    try:
        handler = _file_handler(os.path.join(log_dir(), APP_LOG_NAME))
    except OSError:
        return None
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    return handler


@contextmanager
def scan_log(db_path, extra_handlers=()):
    """
    Route the scan loggers to the scan log for this index while the block runs.

    Yields the scan log's path, or None when the index is in the app data
    folder and the app log keeps everything as before. `extra_handlers` also
    receive scan messages while routed (the CLI passes its stderr handler).
    If the scan log cannot be opened the messages are dropped rather than sent
    to the app log, since that is the leak this exists to prevent.
    """
    path = scan_log_path(db_path) if db_path else None
    if path is None:
        yield None
        return

    handler = None
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        handler = _file_handler(path)
    except OSError:
        handler = None

    handlers = [h for h in (handler, *extra_handlers) if h is not None]
    saved = []
    for name in SCAN_LOGGERS:
        logger = logging.getLogger(name)
        saved.append((logger, logger.propagate))
        logger.propagate = False
        for h in handlers:
            logger.addHandler(h)
    try:
        yield path if handler is not None else None
    finally:
        for logger, propagate in saved:
            for h in handlers:
                logger.removeHandler(h)
            logger.propagate = propagate
        if handler is not None:
            handler.close()


def scan_log_folder(db_path):
    """Folder of the scan log for this index, if it has one on disk."""
    path = scan_log_path(db_path) if db_path else None
    if path and os.path.isdir(os.path.dirname(path)):
        return os.path.dirname(path)
    return None


# -----------------------------------------------------------------------------
# Crashes
# -----------------------------------------------------------------------------

_crash_file = None


def _keep_previous_crash_logs(folder):
    """A crash.log with something in it is from the last crash: rename it to
    crash-<time>.log so the next start does not wipe it, and keep the newest
    few."""
    current = os.path.join(folder, CRASH_LOG_NAME)
    try:
        if os.path.getsize(current) > 0:
            stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(os.path.getmtime(current)))
            os.replace(current, os.path.join(folder, f"crash-{stamp}.log"))
    except OSError:
        pass
    old = sorted(glob.glob(os.path.join(folder, "crash-*.log")))
    for path in old[:-CRASH_LOGS_KEPT]:
        try:
            os.remove(path)
        except OSError:
            pass


def install_crash_handlers(folder=None):
    """
    Make every kind of crash leave something behind:

    - a native crash (access violation, abort inside Qt or a C library) writes
      the Python stack of every thread to crash.log through faulthandler;
    - an uncaught Python exception, in the main thread, a slot or a worker
      thread, goes to the app log with its traceback.

    Replacing sys.excepthook matters beyond logging: with the default hook,
    PyQt6 aborts the whole process on an exception in a slot. With this one
    the app logs it and keeps running. Returns the crash.log path, or None if
    the log folder cannot be written.
    """
    global _crash_file
    folder = folder or log_dir()
    path = os.path.join(folder, CRASH_LOG_NAME)
    if _crash_file is None:
        try:
            _keep_previous_crash_logs(folder)
            # Stays open for the life of the process: faulthandler writes to
            # it from a signal handler, when nothing can be opened any more.
            _crash_file = open(path, "w", encoding="utf-8")  # noqa: SIM115
            faulthandler.enable(file=_crash_file, all_threads=True)
        except OSError:
            _crash_file = None
            path = None

    previous = sys.excepthook

    def hook(exc_type, exc, tb):
        if issubclass(exc_type, KeyboardInterrupt):
            previous(exc_type, exc, tb)
            return
        crash_log.critical("Uncaught exception", exc_info=(exc_type, exc, tb))
        for handler in logging.getLogger().handlers:
            try:
                handler.flush()
            except Exception:
                pass
        if _on_uncaught is not None:
            try:
                _on_uncaught(exc_type, exc)
            except Exception:
                crash_log.exception("The error dialog failed")

    def thread_hook(args):
        if args.exc_type is SystemExit:
            return
        crash_log.critical("Uncaught exception in thread %s",
                           args.thread.name if args.thread else "?",
                           exc_info=(args.exc_type, args.exc_value, args.exc_traceback))

    sys.excepthook = hook
    threading.excepthook = thread_hook
    return path


_on_uncaught = None


def on_uncaught_exception(callback):
    """The GUI's way to show a dialog after an uncaught exception is logged.
    callback(exc_type, exc) runs on whichever thread raised it."""
    global _on_uncaught
    _on_uncaught = callback


def install_qt_message_handler():
    """Qt's own warnings and errors (failed image plugins, painter misuse, a
    qFatal just before an abort) into the app log instead of a console that
    the Windows build does not have."""
    from PyQt6.QtCore import QtMsgType, qInstallMessageHandler

    qt_log = logging.getLogger("fdf.qt")
    levels = {
        QtMsgType.QtDebugMsg: logging.DEBUG,
        QtMsgType.QtInfoMsg: logging.INFO,
        QtMsgType.QtWarningMsg: logging.WARNING,
        QtMsgType.QtCriticalMsg: logging.ERROR,
        QtMsgType.QtFatalMsg: logging.CRITICAL,
    }

    def handler(kind, context, message):
        level = levels.get(kind, logging.WARNING)
        # Noise from the offscreen platform the tests use.
        if "propagateSizeHints" in message:
            return
        where = f" ({context.file}:{context.line})" if context.file else ""
        qt_log.log(level, "%s%s", message, where)
        if kind == QtMsgType.QtFatalMsg:
            for h in logging.getLogger().handlers:
                try:
                    h.flush()
                except Exception:
                    pass

    qInstallMessageHandler(handler)


def log_startup(version):
    """One line per start, so an empty log means "never started", not "nothing
    went wrong"."""
    frozen = getattr(sys, "frozen", False)
    logging.getLogger("fdf").info(
        "Starting %s on %s (%s), Python %s, %s",
        version, platform.platform(), platform.machine(), platform.python_version(),
        f"frozen exe at {sys.executable}" if frozen else "from source",
    )
