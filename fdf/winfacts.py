"""
Facts about how Windows sees this process, for the app log.

The taskbar icon has gone missing on some machines and not others, depending
on where the EXE was started from. These are the facts that could explain it,
logged once at startup so a run with the icon and a run without it can be
compared line by line:

- the AppUserModelID the process really ended up with (taskbar identity);
- whether the window has big and small icons, and the window class too;
- how many icons the EXE file itself carries;
- the EXE's Mark of the Web (Zone.Identifier), which files downloaded by a
  browser carry and files moved out of Downloads by some tools do not.

Qt-free and Windows-only; every function returns None where it cannot answer.
"""

from __future__ import annotations

import sys

WM_GETICON = 0x007F
ICON_SMALL, ICON_BIG, ICON_SMALL2 = 0, 1, 2
GCLP_HICON, GCLP_HICONSM = -14, -34
SMTO_ABORTIFHUNG = 0x0002


def is_windows():
    return sys.platform == "win32"


def process_app_id():
    """The explicit AppUserModelID set for this process, or None."""
    if not is_windows():
        return None
    try:
        import ctypes
        from ctypes import wintypes
        out = wintypes.LPWSTR()
        hr = ctypes.windll.shell32.GetCurrentProcessExplicitAppUserModelID(ctypes.byref(out))
        if hr != 0 or not out:
            return None
        value = out.value
        ctypes.windll.ole32.CoTaskMemFree(out)
        return value
    except Exception:
        return None


def set_process_app_id(app_id):
    """Set the AppUserModelID. Returns the HRESULT as an int (0 = S_OK), or
    None where there is no such call."""
    if not is_windows():
        return None
    try:
        import ctypes
        hr = ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID(app_id)
        return hr & 0xFFFFFFFF
    except Exception:
        return None


def window_icons(hwnd):
    """{"big": bool, "small": bool, "small2": bool, "class_big": bool,
    "class_small": bool} for a top-level window: which icons Windows can get
    from it. The taskbar asks for the big one first."""
    if not is_windows() or not hwnd:
        return None
    try:
        import ctypes
        from ctypes import wintypes
        user32 = ctypes.windll.user32
        send = user32.SendMessageTimeoutW
        send.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM,
                         wintypes.UINT, wintypes.UINT, ctypes.POINTER(ctypes.c_size_t)]
        get_class = user32.GetClassLongPtrW
        get_class.argtypes = [wintypes.HWND, ctypes.c_int]
        get_class.restype = ctypes.c_size_t

        def icon(which):
            result = ctypes.c_size_t(0)
            send(hwnd, WM_GETICON, which, 0, SMTO_ABORTIFHUNG, 1000, ctypes.byref(result))
            return bool(result.value)

        return {
            "big": icon(ICON_BIG),
            "small": icon(ICON_SMALL),
            "small2": icon(ICON_SMALL2),
            "class_big": bool(get_class(hwnd, GCLP_HICON)),
            "class_small": bool(get_class(hwnd, GCLP_HICONSM)),
        }
    except Exception:
        return None


def exe_icon_count(path=None):
    """How many icon groups the EXE carries (ExtractIconExW with index -1)."""
    if not is_windows():
        return None
    try:
        import ctypes
        return int(ctypes.windll.shell32.ExtractIconExW(path or sys.executable, -1,
                                                        None, None, 0))
    except Exception:
        return None


def mark_of_the_web(path=None):
    """The ZoneId from the file's Zone.Identifier stream: 3 = downloaded from
    the internet. None when there is no such stream."""
    if not is_windows():
        return None
    try:
        with open((path or sys.executable) + ":Zone.Identifier", encoding="utf-8",
                  errors="replace") as handle:
            for line in handle:
                if line.strip().lower().startswith("zoneid="):
                    return line.strip().split("=", 1)[1]
        return "present"
    except OSError:
        return None


def startup_facts():
    """One line of process facts for the log."""
    if not is_windows():
        return None
    frozen = getattr(sys, "frozen", False)
    return (f"app id {process_app_id()!r}, exe icons {exe_icon_count()}, "
            f"Mark of the Web {mark_of_the_web()!r}, frozen {bool(frozen)}, "
            f"exe {sys.executable}")
