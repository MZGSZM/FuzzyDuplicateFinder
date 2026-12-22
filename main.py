"""
Fuzzy Duplicate Finder entry point.

    python main.py                 GUI
    python main.py scan DIR...     headless scan, see --help
"""

import logging
import sys


def _setup_logging():
    """App log, crash capture and a startup line, before anything else can
    fail. Without these a crash in the Windows build left nothing anywhere:
    it has no console, and PyQt aborts on an exception in a slot."""
    from fdf import VERSION
    from fdf.logs import install_crash_handlers, log_startup, setup_app_log
    setup_app_log()
    install_crash_handlers()
    log_startup(VERSION)


def _set_windows_app_id():
    """
    Give the process a fixed taskbar identity before any window exists.
    Without one, Windows identifies the app by its exe path and looks the
    taskbar icon up through the shell's per-path icon cache, which is how the
    icon went missing in some folders and not others.
    """
    if sys.platform != "win32":
        return
    from fdf import WINDOWS_APP_USER_MODEL_ID
    from fdf.winfacts import set_process_app_id, startup_facts
    log = logging.getLogger("fdf.startup")
    hr = set_process_app_id(WINDOWS_APP_USER_MODEL_ID)
    if hr:
        log.warning("Could not set the taskbar app ID: HRESULT 0x%08X", hr)
    log.info("Windows: %s", startup_facts())


def main():
    from fdf.cli import wants_cli
    if wants_cli(sys.argv):
        from fdf.cli import main as cli_main
        return cli_main(sys.argv)
    _setup_logging()
    _set_windows_app_id()
    from fdf.gui import main as gui_main
    return gui_main(sys.argv)


if __name__ == "__main__":
    sys.exit(main())
