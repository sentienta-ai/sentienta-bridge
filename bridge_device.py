"""Give a Bridge a sign-in of its own, and keep it connected.

A Bridge gets it in one of two ways. When the owner connects it from the v3 page on the same computer, the
page asks for it with the same click (offer). Otherwise it connects by link:

For a Bridge on a server, or on any computer whose browser the owner does not use. Started with
--connect-by-link, the Bridge makes a random key of its own and shows a link. The owner opens the link
where they are signed in to Sentienta and chooses Approve. The link holds this Bridge's ID and a
fingerprint (SHA-256) of the key, never the key itself.

After that the Bridge signs in with its own key. It does not depend on a browser or on the owner's own
sign-in, and it can only do Bridge work for v3: say it is running, collect work, return results. It stays
connected until the owner removes it in Connectivity.

The key is kept on this computer or server so a restart reconnects by itself, protected the same way as
the page's sign-in (see bridge_saved_sign_in). It is never logged.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import socket
import time
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import quote, urlparse

import requests

import bridge_saved_sign_in as saved
from bridge_session import DISCOVERY_SECONDS, REQUEST_TIMEOUT, RETIRE_AFTER_SECONDS

HEADER = "X-Sentienta-Bridge"
ENDPOINT = "https://v75rxsd18a.execute-api.us-west-2.amazonaws.com/v3/v3-bridge"
SITE = "https://beta.sentienta.ai"
WAIT_SECONDS = 5             # how often to ask whether the link was approved
WAIT_FAST_FOR = 1800         # after this long, ask once a minute
WAIT_SLOW_SECONDS = 60


def path() -> Path:
    return Path.home() / ".sentienta-bridge" / "connection.bin"


def is_device(headers: Optional[Dict[str, str]]) -> bool:
    return bool(headers) and HEADER in headers


def endpoint_for(headers: Optional[Dict[str, str]], usual: str) -> str:
    """Calls made with this Bridge's own key go to the address for Bridges; all others are unchanged."""
    return _device.endpoint if is_device(headers) and _device else usual


def _name() -> str:
    return re.sub(r"[^A-Za-z0-9.-]+", "-", socket.gethostname())[:60] or "Bridge"


class Device:
    def __init__(self, *, bridge_id: str, key: str, endpoint: str, site: str, approved: bool = False,
                 services=None, accepted=None, post=None, by_link: bool = False):
        self.bridge_id, self.key, self.endpoint, self.site = bridge_id, key, endpoint, site.rstrip("/")
        self.approved, self.by_link = approved, by_link
        self.services, self.accepted = list(services or []), list(accepted or [])
        self.user_id = ""
        self.next_discovery = 0.0
        self.waiting_since = time.time()
        self.last_error = ""
        self.added: Dict[tuple, float] = {}
        self._post = post or requests.post

    @property
    def key_hash(self) -> str:
        return hashlib.sha256(self.key.encode()).hexdigest()

    @property
    def check_code(self) -> str:
        letters = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        code = "".join(letters[b % 32] for b in bytes.fromhex(self.key_hash)[:6])
        return code[:3] + "-" + code[3:]

    @property
    def headers(self) -> Dict[str, str]:
        return {"Content-Type": "application/json", HEADER: f"{self.bridge_id}.{self.key}"}

    @property
    def link(self) -> str:
        return (f"{self.site}/#settings?section=sources&bridge={self.bridge_id}&key={self.key_hash}"
                f"&name={quote(_name(), safe='')}")

    def check_in(self):
        """(status, reply): 'ok' with the waiting work, 'waiting' for approval, 'removed', or an error."""
        response = self._post(self.endpoint, headers=self.headers, timeout=REQUEST_TIMEOUT, allow_redirects=False,
                              data=json.dumps({"type": "v3GetPurposeBridgeRegistration", "availableServices": self.services}))
        try:
            reply = response.json() or {}
        except ValueError:
            reply = {}
        if response.status_code == 200 and isinstance(reply.get("queues"), list):
            return "ok", reply
        if response.status_code == 401 and reply.get("error") == "bridge_not_approved":
            return "waiting", reply
        if response.status_code == 401 and reply.get("error") == "bridge_removed":
            return "removed", reply
        raise RuntimeError(f"Sentienta could not be reached ({response.status_code}); trying again.")


_device: Optional[Device] = None
_settings: Dict[str, object] = {}
OFFER_SECONDS = 120          # how long the page has to approve what offer() gave it


def current() -> Optional[Device]:
    return _device


def connected() -> bool:
    return bool(_device and _device.approved)


def _allowed(address: str) -> bool:
    parsed = urlparse(address)
    return parsed.scheme == "https" or (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost"})


def _save(device: Device, log) -> None:
    try:
        data = json.dumps({"id": device.bridge_id, "key": device.key, "endpoint": device.endpoint,
                           "site": device.site, "approved": device.approved, "by_link": device.by_link}).encode()
        path().parent.mkdir(parents=True, exist_ok=True)
        saved._write(path(), saved._windows_crypt(data, True) if saved.encrypted() else data)
    except Exception as error:
        log(f"[bridge][link] the connection could not be saved ({type(error).__name__}); a restart will need approving again")


def _load(log) -> Dict[str, object]:
    if not path().exists():
        return {}
    try:
        data = path().read_bytes()
        values = json.loads((saved._windows_crypt(data, False) if saved.encrypted() else data).decode())
        return values if isinstance(values, dict) and values.get("id") and values.get("key") else {}
    except Exception as error:
        log(f"[bridge][link] the saved connection could not be opened ({type(error).__name__})")
        return {}


def forget() -> None:
    global _device
    _device = None
    try:
        path().unlink()
    except FileNotFoundError:
        pass
    except OSError as error:
        print(f"[bridge][link] the saved connection could not be deleted ({type(error).__name__}): {path()}", flush=True)


def _fresh(values: Dict[str, object]) -> Dict[str, object]:
    return {**values, "id": base64.b32encode(secrets.token_bytes(16)).decode().lower().rstrip("="),
            "key": secrets.token_urlsafe(32), "approved": False}


def show_link(device: Device, log) -> None:
    log("\n" + "=" * 50 + "\nCONNECT THIS BRIDGE\n"
        "Open this link in any browser where you are signed in to Sentienta, then choose Approve:\n\n"
        f"{device.link}\n\nThe page shows this check code: {device.check_code}\n" + "=" * 50 + "\n")


def start(*, by_link: bool, services, accepted, endpoint: str = ENDPOINT, site: str = SITE, log=print) -> Optional[Device]:
    """Reconnect with this Bridge's own key, or show a link when asked to connect by link."""
    global _device, _settings
    _device = None
    _settings = {"endpoint": endpoint, "site": site, "services": services, "accepted": accepted}
    values = _load(log)
    if values and (values.get("endpoint") != endpoint or values.get("site") != site.rstrip("/")):
        if not by_link:
            log("[bridge][link] the saved connection is for another Sentienta address and was not used")
        values = {}
    if not by_link and not values.get("approved"):
        return None
    if not (_allowed(endpoint) and _allowed(site)):
        log("[bridge][link] the Sentienta address must use https")
        return None
    new = not values
    if new:
        values = _fresh({})
    _device = Device(bridge_id=str(values["id"]), key=str(values["key"]), endpoint=endpoint, site=site,
                     approved=bool(values.get("approved")), services=services, accepted=accepted,
                     by_link=by_link or bool(values.get("by_link", True)))
    if new or (by_link and not values.get("by_link")):
        _save(_device, log)
    if _device.approved:
        log("[bridge][link] reconnecting with this Bridge's own sign-in; no approval needed")
    else:
        show_link(_device, log)
    return _device


def offer(now: Optional[float] = None) -> Optional[Dict[str, object]]:
    """What the paired v3 page needs to approve this Bridge's own sign-in, with the owner's click."""
    global _device
    if _device is None and _settings and _allowed(str(_settings["endpoint"])):
        values = _fresh({})
        _device = Device(bridge_id=str(values["id"]), key=str(values["key"]), **_settings)
    device = _device
    if device is None:
        return None
    if not device.approved:
        device.waiting_since = time.time() if now is None else now
        device.next_discovery = 0.0
    return {"bridgeID": device.bridge_id, "keyHash": device.key_hash, "name": _name(), "approved": device.approved}


def maintain(active_queries: dict, active_lock, make_query, log=print, now: Optional[float] = None, on_removed=None) -> int:
    """Check in, and register the v3 work waiting for this Bridge. Returns the number of queues added."""
    device = _device
    now = time.time() if now is None else now
    if device is None or now < device.next_discovery:
        return 0
    device.next_discovery = now + DISCOVERY_SECONDS
    try:
        status, reply = device.check_in()
    except Exception as error:
        message = str(error)[:200] if isinstance(error, RuntimeError) else f"Sentienta could not be reached ({type(error).__name__}); trying again."
        if message != device.last_error:
            log(f"[bridge][link] {message}")
        device.last_error = message
        return 0
    if device is not _device:
        return 0   # disconnected while asking
    if device.last_error:
        log("[bridge][link] connected to Sentienta again")
    device.last_error = ""
    if status == "removed":
        # The owner removed it: every sign-in this Bridge holds ends, the page's included.
        with active_lock:
            active_queries.clear()
        if on_removed:
            on_removed()
        if not device.by_link:
            forget()
            log("[bridge][link] this Bridge was removed in Sentienta. To connect it again, choose Connect bridge in Connectivity.")
            return 0
        fresh = _fresh({})
        device.bridge_id, device.key, device.approved, device.user_id = str(fresh["id"]), str(fresh["key"]), False, ""
        device.added.clear()
        device.waiting_since = now
        _save(device, log)
        log("[bridge][link] this Bridge was removed in Sentienta. To connect it again, approve the new link.")
        show_link(device, log)
        return 0
    if status == "waiting" and not device.by_link:
        if device.approved or now - device.waiting_since > OFFER_SECONDS:
            if device.approved:
                log("[bridge][link] Sentienta does not recognize this Bridge any more. Choose Connect bridge in Connectivity.")
            forget()
            return 0
        device.next_discovery = now + 2
        return 0
    if status == "waiting":
        if device.approved:   # Sentienta no longer knows this Bridge: the same link can be approved again
            device.approved, device.waiting_since = False, now
            log("[bridge][link] Sentienta does not recognize this Bridge any more. Approve the link to connect it again.")
            show_link(device, log)
        device.next_discovery = now + (WAIT_SECONDS if now - device.waiting_since < WAIT_FAST_FOR else WAIT_SLOW_SECONDS)
        return 0
    device.user_id = str(reply.get("userID") or "")
    if not device.approved:
        device.approved = True
        _save(device, log)
        log("[bridge][link] CONNECTED. This Bridge stays connected, also after a restart, until you remove it in Connectivity.")
    queues: List[Dict[str, str]] = [q for q in reply["queues"] if isinstance(q, dict) and q.get("bridgeID") in device.accepted]
    pending = {(str(q.get("teamName") or ""), str(q.get("queryID") or "")): str(q["bridgeID"]) for q in queues}
    added = 0
    with active_lock:
        for key, started in list(device.added.items()):
            if key not in pending and now - started > RETIRE_AFTER_SECONDS:
                active_queries.pop(key, None)
                device.added.pop(key, None)
        for key, bridge_id in pending.items():
            if not all(key) or key in active_queries:
                continue   # already collected, by this key or by the page's sign-in
            query = make_query(key[0], key[1], device.user_id, device.headers)
            query.only_bridge_ids = [bridge_id]
            active_queries[key] = query
            device.added[key] = now
            added += 1
    return added
