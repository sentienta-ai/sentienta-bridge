"""Sites the owner signs in to once, then the team can view and prepare forms on.

One dedicated Chrome profile keeps the owner's sign-ins (cookies and saved sessions)
on this computer, separate from their everyday browser. The owner signs in by hand in
a visible window; the Bridge never sees or stores a password. Afterwards the team's
work runs in that profile out of sight, whether or not any browser, tab or Sentienta
page is open; only the Bridge needs to be running.

The team can view approved sites and prepare a form (fill it, without submitting).
Submitting happens only after the owner approves the exact values in Sentienta:
the submit call refills the same fields with the approved values, checks that the
form still matches, and only then presses the approved submit control. Password and
file fields are never filled. Every submit is written to a local log with before and
after screenshots.
"""
from __future__ import annotations

import json
import re
import subprocess
import time
from pathlib import Path
from typing import Dict, List
from urllib.parse import urlparse

from sentienta_browser_worker import BrowserWorker, BrowserWorkerError, _find_chrome, _sha256_json, _validate_url

PROFILE_KEY = "owner_sites"
MAX_VIEW_URLS = 2


def site_host(url: str) -> str:
    host = (urlparse(str(url or "")).hostname or "").lower().rstrip(".")
    return host[4:] if host.startswith("www.") else host


def _matches(host: str, approved: str) -> bool:
    return host == approved or host.endswith("." + approved)


class SiteBrowser(BrowserWorker):
    def __init__(self, **kwargs):
        super().__init__(headless=True, **kwargs)
        self.base = self.profile_root.parent
        self.sites_file = self.base / "approved_sites.json"
        self.action_log = self.base / "site_actions.log"
        self.sign_in_process = None

    allow_localhost = False  # tests only

    # ---- approved sites -------------------------------------------------
    def approved_sites(self) -> List[dict]:
        try:
            return list(json.loads(self.sites_file.read_text(encoding="utf-8")).get("sites") or [])
        except (OSError, ValueError):
            return []

    def _approve(self, host: str) -> None:
        sites = [s for s in self.approved_sites() if s.get("host") != host]
        sites.append({"host": host, "signedInAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
        self.sites_file.write_text(json.dumps({"sites": sites}, indent=2), encoding="utf-8")

    def _approved_host(self, url: str) -> str:
        host = site_host(url)
        approved = next((s["host"] for s in self.approved_sites() if _matches(host, str(s.get("host") or ""))), "")
        if not approved:
            raise BrowserWorkerError(f"Not signed in to {host or 'that site'} yet. Ask the owner to sign in to it first.")
        return approved

    def _log(self, entry: dict) -> None:
        with self.action_log.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **entry}) + "\n")

    # ---- the owner's sign-in window -------------------------------------
    def _window_open(self) -> bool:
        return self.sign_in_process is not None and self.sign_in_process.poll() is None

    def _profile_dir(self) -> Path:
        import hashlib
        return (self.profile_root / ("persistent_" + hashlib.sha256(PROFILE_KEY.encode()).hexdigest()[:24])).resolve()

    def browser_site_sign_in(self, args: Dict[str, object]) -> Dict[str, object]:
        """Open a visible window on the sign-in profile at the site; the owner signs in by hand."""
        url = _validate_url(args.get("url"), allow_localhost=self.allow_localhost)
        host = site_host(url)
        if not host:
            raise BrowserWorkerError("A complete site address is required.")
        if self._window_open():
            raise BrowserWorkerError("A sign-in window is already open; finish there and close it first.")
        profile = self._profile_dir()
        profile.mkdir(parents=True, exist_ok=True)
        self.sign_in_process = subprocess.Popen(
            [str(_find_chrome()), f"--user-data-dir={profile}", "--no-first-run", "--no-default-browser-check",
             "--disable-sync", "--new-window", url],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._approve(host)
        self._log({"action": "sign_in_window", "host": host})
        return {"ok": True, "state": "window_open", "host": host,
                "message": f"A window is open at {host}. Sign in there, then close the window."}

    # ---- working out of sight in the profile -----------------------------
    def _open(self, url: str, approved: str, delegation_id: str) -> str:
        if self._window_open():
            raise BrowserWorkerError("The owner's sign-in window is still open; the team can use the site once it is closed.")
        origins = []
        for scheme in ("https", "http"):
            for host in (approved, "www." + approved, urlparse(url).netloc or ""):
                if host:
                    origins.append(f"{scheme}://{host}")
        opened = self.browser_open({"delegation_id": delegation_id, "url": url, "profile_key": PROFILE_KEY,
                                    "allowed_origins": origins, "allow_localhost": self.allow_localhost})
        session_id = str(opened.get("browser_session_id") or "")
        self._session({"browser_session_id": session_id}).connection.call(
            "Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 900, "deviceScaleFactor": 1, "mobile": False})
        return session_id

    def _close(self, session_id: str, delegation_id: str) -> None:
        if session_id:
            try:
                self.browser_close({"browser_session_id": session_id, "delegation_id": delegation_id})
            except BrowserWorkerError:
                pass

    def _shot(self, session_id: str, label: str) -> str:
        import base64
        session = self._session({"browser_session_id": session_id})
        captured = session.connection.call("Page.captureScreenshot", {"format": "jpeg", "quality": 80,
                                                                       "fromSurface": True, "captureBeyondViewport": False})
        folder = (self.screenshot_root / "sites").resolve()
        folder.mkdir(parents=True, exist_ok=True)
        name = re.sub(r"[^A-Za-z0-9]+", "-", label)[:60].strip("-") or "page"
        output = folder / f"{time.strftime('%Y%m%d-%H%M%S')}-{name}.jpg"
        output.write_bytes(base64.b64decode(str(captured.get("data") or "")))
        return str(output)

    def _uploaded(self, path: str) -> Dict[str, object]:
        """Upload a screenshot to the next upload link Sentienta gave for this request.

        The link is short-lived and names exactly one storage key; the result reports
        that key so Sentienta can show the picture. No link, or a failed upload, leaves
        the picture only on this computer.
        """
        slots = getattr(self, "_upload_slots", None) or []
        if not path or not slots:
            return {}
        slot = slots.pop(0)
        url, key = str(slot.get("url") or ""), str(slot.get("key") or "")
        if not url.startswith("https://") or not key:
            return {}
        try:
            import urllib.request
            data = Path(path).read_bytes()
            request = urllib.request.Request(url, data=data, method="PUT", headers={"Content-Type": "image/jpeg"})
            with urllib.request.urlopen(request, timeout=30) as response:
                if response.status >= 300:
                    return {}
            return {"screenshotKey": key}
        except Exception as error:  # the picture stays on this computer
            print("[site_browser] screenshot upload failed:", type(error).__name__)
            return {}

    def _take_upload_slots(self, args: Dict[str, object]) -> None:
        slots = args.get("screenshot_uploads")
        self._upload_slots = [dict(s) for s in slots[:12] if isinstance(s, dict)] if isinstance(slots, list) else []

    def _refused(self, session_id: str) -> int:
        """The page's HTTP status when the site refused it (4xx/5xx), else 0."""
        session = self._session({"browser_session_id": session_id})
        try:
            status = int(self._evaluate(session, "(performance.getEntriesByType('navigation')[0] || {}).responseStatus || 0") or 0)
        except (BrowserWorkerError, TypeError, ValueError):
            return 0
        return status if status >= 400 else 0

    def _signed_out(self, session_id: str) -> bool:
        session = self._session({"browser_session_id": session_id})
        return bool(self._evaluate(session, "[...document.querySelectorAll('input[type=password]')].some(el => { "
                                            "const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0 && "
                                            "getComputedStyle(el).visibility !== 'hidden'; })"))

    def _form(self, session_id: str) -> dict:
        schema = self._inspect(self._session({"browser_session_id": session_id}))
        return {"fields": [{"field_id": f["field_id"], "label": f["label"], "kind": f["kind"], "required": f["required"],
                            "fillable": f["fillable"]} for f in schema.get("fields") or []][:60],
                "submitActions": [{"action_id": a["action_id"], "label": a["label"]}
                                  for a in schema.get("submit_actions") or [] if not a.get("disabled")][:10]}

    def browser_site_view(self, args: Dict[str, object]) -> Dict[str, object]:
        urls = args.get("urls")
        if not isinstance(urls, list) or not 1 <= len(urls) <= MAX_VIEW_URLS:
            raise BrowserWorkerError(f"urls must list one to {MAX_VIEW_URLS} page addresses.")
        delegation_id = str(args.get("delegation_id") or "site_view")
        self._take_upload_slots(args)
        pages = []
        for url in urls:
            session_id = ""
            try:
                target = _validate_url(url, allow_localhost=self.allow_localhost)
                approved = self._approved_host(target)
                session_id = self._open(target, approved, delegation_id)
                page = self.browser_read_page({"browser_session_id": session_id, "max_chars": 14000,
                                               "settle_seconds": 20, "stable_seconds": 3})
                refused = self._refused(session_id)
                if refused:
                    # Some sites refuse automated browsers outright; that is reported, never worked around.
                    raise BrowserWorkerError(f"{approved} refused the Bridge's browser (HTTP {refused}). Some sites do not "
                                             "allow automated browsers; use a step the owner does in their own browser.")
                signed_out = self._signed_out(session_id)
                shot = self._shot(session_id, site_host(target) + "-" + (urlparse(target).path or "home"))
                form = self._form(session_id)
                pages.append({"url": target, "ok": True, "finalURL": page.get("url"), "title": page.get("title"),
                              "text": page.get("text"), "textLength": page.get("text_length"),
                              "textTruncated": page.get("text_truncated"), "screenshotPath": shot, **self._uploaded(shot),
                              "signInNeeded": signed_out, "links": (page.get("links") or [])[:80],
                              **({"form": form} if form["fields"] else {})})
            except BrowserWorkerError as error:
                pages.append({"url": str(url), "ok": False, "error": str(error)[:300]})
            finally:
                self._close(session_id, delegation_id)
        return {"ok": True, "pages": pages}

    @staticmethod
    def _match_fields(schema_fields: List[dict], wanted: List[dict], exact_ids: bool) -> tuple:
        matched, unmatched = [], []
        for item in wanted:
            if not isinstance(item, dict):
                continue
            key = str(item.get("field_id") or item.get("field") or "").strip()
            label = str(item.get("label") or item.get("field") or "").strip().lower()
            found = next((f for f in schema_fields if f["field_id"] == key), None)
            if not found and not exact_ids and label:
                found = (next((f for f in schema_fields if f["label"].strip().lower() == label), None)
                         or next((f for f in schema_fields if label in f["label"].strip().lower()), None))
            if not found and exact_ids and label:
                found = next((f for f in schema_fields if f["label"].strip().lower() == label), None)
            if found and found.get("fillable"):
                matched.append({"field_id": found["field_id"], "label": found["label"], "value": item.get("value")})
            else:
                unmatched.append({"field": key or label, "reason": "not fillable" if found else "not found on the page"})
        return matched, unmatched

    def browser_site_prepare(self, args: Dict[str, object]) -> Dict[str, object]:
        """Fill a form without submitting, so the owner can approve exactly what would be sent."""
        delegation_id = str(args.get("delegation_id") or "site_prepare")
        target = _validate_url(args.get("url"), allow_localhost=self.allow_localhost)
        approved = self._approved_host(target)
        wanted = args.get("fields")
        if not isinstance(wanted, list) or not wanted:
            raise BrowserWorkerError("fields must list the values to enter.")
        session_id = ""
        try:
            session_id = self._open(target, approved, delegation_id)
            self.browser_read_page({"browser_session_id": session_id, "max_chars": 1000, "settle_seconds": 15, "stable_seconds": 2})
            if self._refused(session_id):
                raise BrowserWorkerError(f"{approved} refused the Bridge's browser (HTTP {self._refused(session_id)}); nothing was filled or submitted.")
            if self._signed_out(session_id):
                raise BrowserWorkerError(f"Signed out of {approved}. Ask the owner to sign in to it again.")
            session = self._session({"browser_session_id": session_id})
            schema = self._inspect(session)
            matched, unmatched = self._match_fields(schema.get("fields") or [], wanted, exact_ids=False)
            if matched:
                self.browser_fill_form({"browser_session_id": session_id, "page_revision": schema["page_revision"],
                                        "fields": [{"field_id": m["field_id"], "value": m["value"]} for m in matched]})
            shot = self._shot(session_id, approved + "-prepared")
            actions = [{"action_id": a["action_id"], "label": a["label"]} for a in schema.get("submit_actions") or []
                       if not a.get("disabled")]
            return {"ok": True, "url": schema.get("url"), "title": schema.get("title"), "matched": matched,
                    "unmatched": unmatched, "submitActions": actions, "screenshotPath": shot}
        finally:
            self._close(session_id, delegation_id)

    def browser_site_submit(self, args: Dict[str, object]) -> Dict[str, object]:
        """Submit only what the owner approved: same fields, same values, same submit control."""
        approval_id = str(args.get("approval_id") or "").strip()
        if not approval_id:
            raise BrowserWorkerError("A submit needs the owner's approval.")
        delegation_id = "site_submit_" + approval_id[:40]
        target = _validate_url(args.get("url"), allow_localhost=self.allow_localhost)
        approved = self._approved_host(target)
        approved_fields = args.get("fields")
        if not isinstance(approved_fields, list) or not approved_fields:
            raise BrowserWorkerError("The approved field values are missing.")
        session_id = ""
        try:
            session_id = self._open(target, approved, delegation_id)
            self.browser_read_page({"browser_session_id": session_id, "max_chars": 1000, "settle_seconds": 15, "stable_seconds": 2})
            if self._refused(session_id):
                raise BrowserWorkerError(f"{approved} refused the Bridge's browser (HTTP {self._refused(session_id)}); nothing was filled or submitted.")
            if self._signed_out(session_id):
                raise BrowserWorkerError(f"Signed out of {approved}. Ask the owner to sign in to it again.")
            session = self._session({"browser_session_id": session_id})
            schema = self._inspect(session)
            matched, unmatched = self._match_fields(schema.get("fields") or [], approved_fields, exact_ids=True)
            if unmatched or len(matched) != len(approved_fields):
                raise BrowserWorkerError("The form changed since it was approved; nothing was submitted.")
            label = str(args.get("submit_label") or "").strip().lower()
            action = next((a for a in schema.get("submit_actions") or []
                           if not a.get("disabled") and (a["action_id"] == args.get("action_id") or a["label"].strip().lower() == label)), None)
            if not action:
                raise BrowserWorkerError("The approved submit button is no longer on the page; nothing was submitted.")
            prepared = self.browser_fill_form({"browser_session_id": session_id, "page_revision": schema["page_revision"],
                                               "fields": [{"field_id": m["field_id"], "value": m["value"]} for m in matched]})
            before = self._shot(session_id, approved + "-before-submit")
            digest = _sha256_json({"delegation_id": session.delegation_id, "origin": session.schema.get("origin"),
                                   "page_revision": session.schema.get("page_revision"),
                                   "prepared_digest": prepared["prepared_digest"], "action_id": action["action_id"]})
            submitted = self.browser_submit({"browser_session_id": session_id, "page_revision": session.schema["page_revision"],
                                             "action_id": action["action_id"], "approved_digest": digest})
            page = self.browser_read_page({"browser_session_id": session_id, "max_chars": 6000, "settle_seconds": 10, "stable_seconds": 2})
            after = self._shot(session_id, approved + "-after-submit")
            self._log({"action": "submit", "host": approved, "url": target, "approvalID": approval_id,
                       "fields": [m["label"] for m in matched], "button": action["label"],
                       "before": before, "after": after, "afterURL": submitted.get("after_url")})
            return {"ok": True, "state": "submitted", "afterURL": submitted.get("after_url"), "text": page.get("text"),
                    "beforeScreenshot": before, "afterScreenshot": after}
        finally:
            self._close(session_id, delegation_id)

    # Controls the team never clicks while walking a site, by their visible label.
    ACTION_WORDS = re.compile(
        r"\b(delete|remove|erase|discard|send|submit|post|publish|share|invite|pay|purchase|buy|order|checkout|"
        r"check out|subscribe|unsubscribe|confirm|approve|accept|agree|decline|reject|cancel|close account|"
        r"deactivate|archive|transfer|withdraw|deposit|donate|book|reserve|sign out|log out|logout|sign off|"
        r"save|apply|update|edit|reset|clear|upload|import|export|download|install|connect|disconnect|start|stop|"
        r"run|retry|enable|disable|turn on|turn off|add to cart|place)\b", re.I)
    MAX_WALK_STEPS = 8

    def _choices(self, schema: dict) -> List[dict]:
        return [{"label": a["label"], "kind": a["kind"]} for a in schema.get("navigation_actions") or []
                if a.get("label") and not self.ACTION_WORDS.search(a["label"])][:80]

    def browser_site_walk(self, args: Dict[str, object]) -> Dict[str, object]:
        """Walk an approved site the way a visitor does: open a page, then click links,
        tabs, menus and buttons by their visible label, with a screenshot and the page
        text at every step. Never types, never presses a form's submit button, never
        leaves the approved site, and never clicks a control whose label is an action
        (delete, send, pay, publish, confirm, sign out and the like)."""
        delegation_id = str(args.get("delegation_id") or "site_walk")
        self._take_upload_slots(args)
        target = _validate_url(args.get("url"), allow_localhost=self.allow_localhost)
        approved = self._approved_host(target)
        steps = args.get("steps") or []
        if not isinstance(steps, list) or len(steps) > self.MAX_WALK_STEPS:
            raise BrowserWorkerError(f"steps must list up to {self.MAX_WALK_STEPS} labels to click.")
        session_id = ""
        trail = []
        try:
            session_id = self._open(target, approved, delegation_id)
            session = self._session({"browser_session_id": session_id})

            def capture(label: str) -> dict:
                page = self.browser_read_page({"browser_session_id": session_id, "max_chars": 6000,
                                               "settle_seconds": 20, "stable_seconds": 3})
                refused = self._refused(session_id)
                schema = self._inspect(session)
                return {"url": page.get("url"), "title": page.get("title"), "text": page.get("text"),
                        "textTruncated": page.get("text_truncated"),
                        **(lambda shot: {"screenshotPath": shot, **self._uploaded(shot)})(self._shot(session_id, approved + "-" + label)),
                        "signInNeeded": self._signed_out(session_id), "choices": self._choices(schema),
                        **({"refusedHTTP": refused} if refused else {})}

            first = capture("start")
            trail.append({"step": "open", "target": target, **first})
            if first.get("refusedHTTP"):
                raise BrowserWorkerError(f"{approved} refused the Bridge's browser (HTTP {first['refusedHTTP']}).")
            for index, raw in enumerate(steps, 1):
                wanted = str(raw.get("click") if isinstance(raw, dict) else raw or "").strip()
                if not wanted:
                    continue
                if self.ACTION_WORDS.search(wanted):
                    trail.append({"step": index, "click": wanted, "skipped": "That control's label is an action; walks only look around."})
                    break
                schema = self._inspect(session)
                options = [a for a in schema.get("navigation_actions") or [] if a.get("label")]
                low = wanted.lower()
                action = (next((a for a in options if a["label"].strip().lower() == low), None)
                          or next((a for a in options if low in a["label"].strip().lower()), None))
                if not action:
                    trail.append({"step": index, "click": wanted, "skipped": "No such link or button on this page.",
                                  "choices": self._choices(schema)})
                    break
                if self.ACTION_WORDS.search(action["label"]):
                    trail.append({"step": index, "click": action["label"], "skipped": "That control's label is an action; walks only look around."})
                    break
                destination = str(action.get("destination_origin") or "")
                if destination and destination not in session.allowed_origins:
                    trail.append({"step": index, "click": action["label"], "skipped": "That link leaves the approved site."})
                    break
                before_url = schema.get("url")
                self.browser_activate_action({"browser_session_id": session_id, "page_revision": schema["page_revision"],
                                              "action_id": action["action_id"]})
                after = capture("step" + str(index) + "-" + action["label"])
                self._log({"action": "walk_click", "host": approved, "label": action["label"], "from": before_url,
                           "to": after.get("url"), "screenshot": after.get("screenshotPath")})
                trail.append({"step": index, "click": action["label"], **after})
            return {"ok": True, "steps": trail}
        except BrowserWorkerError as error:
            return {"ok": True, "steps": trail, "stoppedBecause": str(error)[:300]}
        finally:
            self._close(session_id, delegation_id)

    def browser_site_list(self, args: Dict[str, object]) -> Dict[str, object]:
        return {"ok": True, "sites": self.approved_sites()}
