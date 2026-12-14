"""Keep the owner's Bridge sign-in across restarts, on the computer or server the Bridge runs on.

On Windows, Windows itself encrypts the file (DPAPI, current user): another Windows account, or a copy
of the file on another computer, cannot open it. A program running under the owner's own
Windows account could, as with a browser's saved sign-ins. Elsewhere (a Linux server, a Mac) the file is not
encrypted but only the account the Bridge runs under can read it, as with an SSH key: the
server's administrator could.

The file is deleted when the Bridge is unpaired, when Sentienta refuses the sign-in (the
owner signed out, or it ran out), and by starting the Bridge with --forget-sign-in.
"""
from __future__ import annotations

import ctypes
import json
import os
import sys
from pathlib import Path
from typing import Dict, Optional

PURPOSE = b"sentienta-bridge-sign-in-v1"
FIELDS = ("user_id", "refresh_token", "client_id", "region", "v3_endpoint",
          "bridge_secret", "principal", "account_label")
REQUIRED = ("user_id", "refresh_token", "client_id", "region", "v3_endpoint")
_last_saved: Optional[Dict[str, str]] = None


def path() -> Path:
    return Path.home() / ".sentienta-bridge" / "sign-in.bin"


def encrypted() -> bool:
    return sys.platform == "win32"


def _write(target: Path, data: bytes) -> None:
    partial = target.with_suffix(".tmp")
    try:
        partial.unlink()
    except FileNotFoundError:
        pass
    # Created readable by this account alone, before anything is written to it.
    handle = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
    with os.fdopen(handle, "wb") as out:
        out.write(data)
    os.replace(partial, target)


def _windows_crypt(data: bytes, protect: bool) -> bytes:
    from ctypes import wintypes

    class Blob(ctypes.Structure):
        _fields_ = [("size", wintypes.DWORD), ("data", ctypes.POINTER(ctypes.c_char))]

    def blob(value: bytes) -> "Blob":
        return Blob(len(value), ctypes.cast(ctypes.create_string_buffer(value, len(value)), ctypes.POINTER(ctypes.c_char)))

    crypt32 = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    call = crypt32.CryptProtectData if protect else crypt32.CryptUnprotectData
    call.argtypes = [ctypes.POINTER(Blob), ctypes.c_void_p, ctypes.POINTER(Blob), ctypes.c_void_p,
                     ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(Blob)]
    call.restype = wintypes.BOOL
    source, purpose, out = blob(data), blob(PURPOSE), Blob()
    if not call(ctypes.byref(source), None, ctypes.byref(purpose), None, None, 1, ctypes.byref(out)):  # 1: never prompt
        raise OSError("Windows could not " + ("encrypt" if protect else "open") + " the saved sign-in.")
    try:
        return ctypes.string_at(out.data, out.size)
    finally:
        kernel32.LocalFree(ctypes.cast(out.data, ctypes.c_void_p))


def save(values: Dict[str, str], log=print) -> bool:
    """Write the sign-in when it changed. A failure never stops the Bridge."""
    global _last_saved
    kept = {name: str(values.get(name) or "") for name in FIELDS}
    if not all(kept[name] for name in REQUIRED):
        return False
    if kept == _last_saved:
        return True
    try:
        target = path()
        target.parent.mkdir(parents=True, exist_ok=True)
        data = json.dumps(kept).encode("utf-8")
        _write(target, _windows_crypt(data, True) if encrypted() else data)
    except Exception as error:
        log(f"[bridge][session] the sign-in could not be saved ({type(error).__name__}); a restart will need pairing again")
        return False
    _last_saved = kept
    log("[bridge][session] sign-in saved " + ("encrypted for this Windows account" if encrypted() else "in a file only this account can read")
        + "; a restart reconnects by itself")
    return True


def load(log=print) -> Optional[Dict[str, str]]:
    if not path().exists():
        return None
    try:
        data = path().read_bytes()
        values = json.loads((_windows_crypt(data, False) if encrypted() else data).decode("utf-8"))
    except Exception as error:
        log(f"[bridge][session] the saved sign-in could not be opened ({type(error).__name__}); pair the Bridge again")
        return None
    if not isinstance(values, dict) or not all(values.get(name) for name in REQUIRED):
        return None
    return {name: str(values.get(name) or "") for name in FIELDS}


def forget() -> None:
    global _last_saved
    _last_saved = None
    try:
        path().unlink()
    except FileNotFoundError:
        pass
    except OSError as error:
        print(f"[bridge][session] the saved sign-in could not be deleted ({type(error).__name__}): {path()}", flush=True)


def restore(pairing_state: Dict[str, object], *, query_endpoint: str, services, log=print):
    """The saved owner session after a restart, with its pairing put back; None when there is none."""
    from urllib.parse import urlparse
    import bridge_session
    values = load(log)
    if not values:
        return None
    endpoint, query = urlparse(values["v3_endpoint"]), urlparse(query_endpoint)
    if endpoint.scheme != query.scheme or endpoint.hostname != query.hostname:
        log("[bridge][session] the saved sign-in is for another Sentienta address and was not used")
        return None
    if values["bridge_secret"]:
        pairing_state["bridge_secret"] = values["bridge_secret"]
        pairing_state["bridge_secret_expires_at"] = 0
        pairing_state["paired_principal"] = values["principal"]
        pairing_state["paired_account_label"] = values["account_label"]
    session = bridge_session.OwnerSession(
        user_id=values["user_id"], refresh_token=values["refresh_token"], client_id=values["client_id"],
        region=values["region"], v3_endpoint=values["v3_endpoint"], services=services)
    bridge_session.install(session)
    log("[bridge][session] reconnected with the saved sign-in; no pairing needed")
    return session
