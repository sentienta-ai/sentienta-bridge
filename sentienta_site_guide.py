"""Going through a site's setup with the owner, in one visible window on their computer.

It starts only when the owner presses "Do it with me" on a step Sentienta prepared for
them. Sentienta then chooses links, menus and buttons on that one site, and the window
shows what is happening. This file, on the owner's computer, decides what may be pressed:

- Never pressed: anything that signs in or out, pays, buys, publishes, sends, deletes,
  agrees, grants access or confirms. Those wait for the owner, who presses them.
- Never typed: anything that was not written in the step the owner read before starting.
- Pages with password, card, bank or government-number fields are left to the owner.
- Other sites are never operated. When the setup leads to one (to sign in or to allow
  access, say), or a site refuses a window that is driven for the owner, an ordinary
  browser window opens there instead. Nothing reads or controls that window; when the
  owner closes it, the setup carries on from its own site.
"""
from __future__ import annotations

import json
import re
import subprocess
import time
from typing import Dict, List
from urllib.parse import urlparse

from sentienta_browser_worker import BrowserWorkerError, _find_chrome, _origin_for_url, _validate_url
from sentienta_site_browser import PROFILE_KEY, SiteBrowser, _matches, site_host

OWNER_ONLY = re.compile(
    r"\b(pay|payment|purchase|buy|order|checkout|check out|subscribe|unsubscribe|upgrade|trial|publish|unpublish|"
    r"list|sell|grant|allow|authori[sz]e|accept|agree|consent|terms|delete|remove|erase|discard|disconnect|deactivate|"
    r"close account|cancel|transfer|withdraw|deposit|donate|send|post|share|invite|submit|confirm|approve|verify|"
    r"sign ?up|create (an |your )?account|register|sign ?in|log ?in|sign ?out|log ?out|book|reserve|refund|download|install|"
    r"upload|import|export|reset|revoke|place)\b|[$\u20ac\u00a3]\s?\d", re.I)
PRIVATE_FIELD = re.compile(
    r"\b(password|passcode|card ?number|credit card|debit card|cvc|cvv|security code|expir\w*|iban|routing|"
    r"account number|sort code|ssn|social security|tax ?id|passport|driver'?s licen[cs]e|verification code|one.time code)\b", re.I)
PRIVATE_FRAME = re.compile(r"stripe|braintree|adyen|paypal|card|payment|checkout", re.I)
WAIT_SECONDS = 8

_PRESS_SCRIPT = r"""
((attribute, ref) => {
  const find = root => {
    const hit = root.querySelector('[' + attribute + '="' + CSS.escape(ref) + '"]');
    if (hit) return hit;
    for (const el of root.querySelectorAll('*')) if (el.shadowRoot) { const inner = find(el.shadowRoot); if (inner) return inner; }
    return null;
  };
  let el = find(document);
  if (!el || el.disabled) return null;
  el.scrollIntoView({block: 'center', inline: 'center'});
  let r = el.getBoundingClientRect();
  if ((r.width <= 1 || r.height <= 1) && el.labels && el.labels[0]) r = el.labels[0].getBoundingClientRect();
  if (!(r.width > 0 && r.height > 0)) return null;
  const x = r.left + r.width / 2, y = r.top + r.height / 2;
  let top = document.elementFromPoint(x, y);
  while (top && top.shadowRoot) { const inner = top.shadowRoot.elementFromPoint(x, y); if (!inner || inner === top) break; top = inner; }
  const mine = top && (el.contains(top) || top.contains(el) || [...(el.labels || [])].some(l => l.contains(top)));
  return mine ? {x, y} : 'covered';
})(__ATTRIBUTE__, __REF__)
"""

# A closed shadow root keeps the notice out of the page's own text and buttons.
_NOTICE_SCRIPT = r"""
((text, yours) => {
  document.getElementById('sentienta-guide-notice')?.remove();
  if (!text || !document.body) return;
  const host = document.createElement('div');
  host.id = 'sentienta-guide-notice';
  host.setAttribute('role', 'status');
  host.style.cssText = 'position:fixed;left:50%;bottom:20px;transform:translateX(-50%);z-index:2147483647;pointer-events:none';
  const box = document.createElement('div');
  box.style.cssText = 'max-width:min(560px,86vw);padding:13px 18px;border-radius:12px;font:500 15px/1.45 system-ui,sans-serif;'
    + 'color:#fff;box-shadow:0 8px 28px rgba(0,0,0,.35);background:' + (yours ? '#8a4b10' : '#26332c');
  box.textContent = (yours ? 'Your turn: ' : 'Sentienta: ') + text;
  host.attachShadow({mode: 'closed'}).append(box);
  document.body.append(host);
})(__TEXT__, __YOURS__)
"""


def _plain(value: object) -> str:
    return " ".join(str(value or "").split()).casefold()


class GuidedSiteBrowser(SiteBrowser):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.guide = None

    # While a setup is open, its window holds the sign-ins, so the team's other site work waits.
    def _open(self, url: str, approved: str, delegation_id: str) -> str:
        if self.guide and not self.guide.get("opening"):
            raise BrowserWorkerError("The owner is going through a setup with Sentienta; the site can be used when it is finished.")
        return super()._open(url, approved, delegation_id)

    def browser_site_sign_in(self, args: Dict[str, object]) -> Dict[str, object]:
        if self.guide:
            raise BrowserWorkerError("A setup window is open; finish or stop it first.")
        return super().browser_site_sign_in(args)

    def browser_site_guide(self, args: Dict[str, object]) -> Dict[str, object]:
        action = str(args.get("action") or "")
        guide_id = str(args.get("guide_id") or "")
        if not guide_id:
            raise BrowserWorkerError("guide_id is required.")
        if action == "open":
            return self._guide_open(args, guide_id)
        if not self.guide or self.guide["id"] != guide_id:
            return {"ok": True, "state": "closed"}
        if action == "close":
            self._guide_close()
            return {"ok": True, "state": "closed"}
        if self.guide["turn"] != "window" and self._driven_window_gone():
            self._guide_close()
            return {"ok": True, "state": "closed"}
        steps = {"look": self._guide_look, "wait": self._guide_wait, "click": self._guide_click,
                 "type": self._guide_type, "owner": self._guide_owner}
        if action not in steps:
            raise BrowserWorkerError("Unknown setup action.")
        if self.guide["turn"] and action not in {"wait", "look"}:
            return {"ok": True, "state": "waiting"}   # the owner's turn is never interrupted
        try:
            return steps[action](args)
        except BrowserWorkerError:
            if self.guide and self.guide["turn"] != "window" and self._driven_window_gone():
                self._guide_close()
                return {"ok": True, "state": "closed"}
            raise

    # ---- the window -----------------------------------------------------
    def _guide_open(self, args: Dict[str, object], guide_id: str) -> Dict[str, object]:
        url = _validate_url(args.get("url"), allow_localhost=self.allow_localhost)
        if self.guide:
            if self.guide["id"] == guide_id:
                return self._guide_look({})
            self._guide_close()   # an earlier one that was never finished
        if self._window_open():
            raise BrowserWorkerError("A sign-in window is already open; finish there and close it first.")
        host = site_host(url)
        self._approve(host)   # the owner pressed start on the step that names this site
        self.guide = {"id": guide_id, "url": url, "host": host, "words": _plain(args.get("step_text")), "turn": "",
                      "session": "", "before": None, "opening": False}
        self._log({"action": "guide_start", "host": host, "guideID": guide_id})
        try:
            return self._drive(url) or self._guide_look({})
        except Exception:
            self._guide_close()
            raise

    visible = True   # tests only

    def _drive(self, url: str) -> Dict[str, object]:
        """Open (or reopen) the visible window this setup is driven in; empty unless the owner has to go first."""
        guide = self.guide
        guide["opening"], self.headless, guide["turn"] = True, not self.visible, ""
        try:
            guide["session"] = self._open(url, guide["host"], "guide_" + guide["id"])
        except BrowserWorkerError as error:
            if "unauthorized origin" not in str(error):
                raise
            return self._hand_over(url, "other_site")   # the site sends visitors elsewhere first, usually to sign in
        finally:
            guide["opening"], self.headless = False, True
        session = self._guide_session()
        session.connection.call("Emulation.clearDeviceMetricsOverride")
        for target in session.browser_connection.call("Target.getTargets").get("targetInfos", []):
            if target.get("type") == "page" and target.get("targetId") != session.target_id and target.get("url") == "about:blank":
                session.browser_connection.call("Target.closeTarget", {"targetId": target["targetId"]})
        session.connection.call("Page.bringToFront")
        return {}

    def _guide_session(self):
        return self._session({"browser_session_id": self.guide["session"]})

    def _driven_window_gone(self) -> bool:
        session = self.sessions.get(self.guide["session"])
        if not session or session.process.poll() is not None:
            return True
        try:
            targets = session.browser_connection.call("Target.getTargets", timeout=5).get("targetInfos", [])
        except Exception:
            return True
        return not any(t.get("targetId") == session.target_id for t in targets)

    def _stop_driving(self) -> None:
        self._close(self.guide["session"], "guide_" + self.guide["id"])
        self.guide["session"] = ""

    def _guide_close(self) -> None:
        if self.guide:
            self._stop_driving()
            self._log({"action": "guide_end", "host": self.guide["host"], "guideID": self.guide["id"]})
            self.guide = None

    def _hand_over(self, url: str, reason: str) -> Dict[str, object]:
        """Leave a page to the owner in an ordinary window that nothing drives or reads."""
        url = _validate_url(url, allow_localhost=self.allow_localhost)
        self._stop_driving()
        self.sign_in_process = subprocess.Popen(
            [str(_find_chrome()), f"--user-data-dir={self._profile_dir()}", "--no-first-run", "--no-default-browser-check",
             "--disable-sync", "--new-window", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.guide["turn"] = "window"
        self._log({"action": "guide_owner_window", "host": site_host(url), "reason": reason})
        return {"ok": True, "state": "your_turn", "where": "window", "host": site_host(url), "reason": reason}

    def _notice(self, text: str, yours: bool = False) -> None:
        try:
            self._evaluate(self._guide_session(), _NOTICE_SCRIPT.replace("__YOURS__", json.dumps(yours)).replace("__TEXT__", json.dumps(text[:300])))
        except Exception:
            pass   # only a courtesy; the same words are on the owner's Home page

    # ---- reading the page -------------------------------------------------
    def _location(self) -> str:
        return str(self._evaluate(self._guide_session(), "location.href") or "")

    def _on_site(self, url: str) -> bool:
        return _matches(site_host(url), self.guide["host"])

    def _elsewhere(self) -> str:
        """The address when the setup has led to another site, in this tab or in one it opened."""
        session = self._guide_session()
        deadline = time.time() + 6
        while True:
            extra = [t for t in session.browser_connection.call("Target.getTargets").get("targetInfos", [])
                     if t.get("type") == "page" and t.get("targetId") not in session.allowed_target_ids
                     and t.get("targetId") != session.target_id]
            opened = next((str(t.get("url") or "") for t in extra if str(t.get("url") or "").startswith("http")), "")
            if not extra or opened or time.time() > deadline:
                break
            time.sleep(0.3)
        for target in extra:
            session.browser_connection.call("Target.closeTarget", {"targetId": target["targetId"]})
        if opened and not self._on_site(opened):
            return opened
        if opened:   # a new tab of the same site: carry on there, in the one window
            session.allowed_origins.add(_origin_for_url(opened))
            session.connection.call("Page.navigate", {"url": opened})
            time.sleep(0.5)
        here = self._location()
        if here.startswith("http") and not self._on_site(here):
            return here
        if here.startswith("http"):
            session.allowed_origins.add(_origin_for_url(here))
        return ""

    def _settled(self) -> str:
        """Wait for the page to finish arriving; returns the address when it is another site's."""
        session, deadline = self._guide_session(), time.time() + 12
        last, since = None, time.time()
        while time.time() < deadline:
            elsewhere = self._elsewhere()
            if elsewhere:
                return elsewhere
            now = self._evaluate(session, "[location.href, document.readyState, (document.body ? document.body.innerText : '').length].join('|')")
            if now != last:
                last, since = now, time.time()
            elif "|loading|" not in str(now) and time.time() - since >= 1.2:
                break
            time.sleep(0.3)
        return self._elsewhere()

    def _schema(self) -> dict:
        return self._inspect(self._guide_session())

    @staticmethod
    def _private(schema: dict) -> str:
        for field in schema.get("fields") or []:
            if field["kind"] in {"password", "file"} or PRIVATE_FIELD.search(field["label"]):
                return field["label"] or field["kind"]
        for frame in schema.get("embedded_frames") or []:
            if PRIVATE_FRAME.search(frame["title"] + " " + frame["origin"]):
                return "payment details"
        return ""

    def _guide_look(self, args: Dict[str, object]) -> Dict[str, object]:
        if self.guide["turn"] == "window":
            return self._guide_wait(args)
        elsewhere = self._settled()
        if elsewhere:
            return self._hand_over(elsewhere, "other_site")
        refused = self._refused(self.guide["session"])
        if refused:
            # The site does not serve driven windows. That is never worked around: the owner carries on themselves.
            return self._hand_over(self._location(), "refused")
        self.guide["turn"] = ""
        page = self.browser_read_page({"browser_session_id": self.guide["session"], "max_chars": 7000,
                                       "settle_seconds": 4, "stable_seconds": 1})
        schema = self._schema()
        fields = [{"label": f["label"], "kind": f["kind"], "required": f["required"],
                   **({"options": [o["label"] for o in f["constraints"]["options"]][:40]} if f["constraints"].get("options") else {})}
                  for f in schema["fields"] if f["fillable"]][:40]
        labels = list(dict.fromkeys([a["label"] for a in schema["submit_actions"] if not a["disabled"]]
                                    + [a["label"] for a in schema["navigation_actions"]]))
        return {"ok": True, "state": "page", "url": page.get("url"), "title": page.get("title"), "text": page.get("text"),
                "fields": fields, "buttons": [label for label in labels if not OWNER_ONLY.search(label)][:90],
                "ownerButtons": [label for label in labels if OWNER_ONLY.search(label)][:30], "private": self._private(schema)}

    # ---- acting -------------------------------------------------------------
    def _press(self, attribute: str, ref: str) -> bool:
        """Press one control with the mouse; False when something (a cookie notice, say) lies over it."""
        session = self._guide_session()
        self._notice("")   # never in the way of a click
        point = self._evaluate(session, _PRESS_SCRIPT.replace("__ATTRIBUTE__", json.dumps(attribute)).replace("__REF__", json.dumps(ref)))
        if point == "covered":
            return False
        if not isinstance(point, dict):
            raise BrowserWorkerError("That control could not be pressed.")
        session.connection.call("Input.dispatchMouseEvent", {"type": "mouseMoved", **point})
        for kind in ("mousePressed", "mouseReleased"):
            session.connection.call("Input.dispatchMouseEvent", {"type": kind, "button": "left", "clickCount": 1, **point})
        return True

    def _owners(self, what: str, label: str = "") -> Dict[str, object]:
        return {"ok": True, "state": "refused", "reason": "owner_only", "what": what, "label": label}

    def _guide_click(self, args: Dict[str, object]) -> Dict[str, object]:
        wanted = str(args.get("label") or "").strip()
        self._notice(str(args.get("say") or ""))
        schema = self._schema()
        if OWNER_ONLY.search(wanted):
            return self._owners("button", wanted)
        session = self._guide_session()
        options = ([(a["label"], "data-sentienta-submit-ref", session.action_lookup[a["action_id"]]["ref"])
                    for a in schema["submit_actions"] if not a["disabled"]]
                   + [(a["label"], "data-sentienta-nav-ref", session.navigation_lookup[a["action_id"]]["ref"])
                      for a in schema["navigation_actions"]])
        found = next((o for o in options if _plain(o[0]) == _plain(wanted)), None) if wanted else None
        if not found:
            return {"ok": True, "state": "refused", "reason": "not_found", "label": wanted}
        private = self._private(schema)
        if private and found[1] == "data-sentienta-submit-ref":
            return self._owners(private, found[0])
        if not self._press(found[1], found[2]):
            return self._owners("covered", found[0])
        self._log({"action": "guide_click", "host": self.guide["host"], "label": found[0], "from": schema["url"]})
        return self._guide_look({})

    def _guide_type(self, args: Dict[str, object]) -> Dict[str, object]:
        wanted, value = str(args.get("field") or "").strip(), args.get("value")
        self._notice(str(args.get("say") or ""))
        schema = self._schema()
        field = next((f for f in schema["fields"] if f["fillable"] and _plain(f["label"]) == _plain(wanted)), None) if wanted else None
        if not field:
            return {"ok": True, "state": "refused", "reason": "not_found", "label": wanted}
        if PRIVATE_FIELD.search(field["label"]) or OWNER_ONLY.search(field["label"]):
            return self._owners("field", field["label"])
        ref = self._guide_session().field_lookup[field["field_id"]]["ref"]
        if field["kind"] in {"checkbox", "radio"}:
            if not self._press("data-sentienta-field-ref", ref):
                return self._owners("covered", field["label"])
        else:
            options = {_plain(o["label"]): o["value"] for o in field["constraints"].get("options") or []}
            if field["kind"] == "select":
                if _plain(value) not in options:
                    return {"ok": True, "state": "refused", "reason": "not_found", "label": str(value)[:120]}
                value = options[_plain(value)]
            elif not _plain(value) or not re.search(r"(?<!\w)" + re.escape(_plain(value)) + r"(?!\w)", self.guide["words"]):
                return self._owners("value_not_in_step", field["label"])
            self.browser_fill_form({"browser_session_id": self.guide["session"], "page_revision": schema["page_revision"],
                                    "fields": [{"field_id": field["field_id"], "value": value}]})
        self._log({"action": "guide_type", "host": self.guide["host"], "field": field["label"]})
        return self._guide_look({})

    # ---- the owner's turn ---------------------------------------------------
    def _signature(self) -> list:
        schema = self._schema()
        return [schema["url"], schema["title"], sorted(a["label"] for a in schema["submit_actions"] + schema["navigation_actions"]),
                [f["label"] for f in schema["fields"]]]

    def _guide_owner(self, args: Dict[str, object]) -> Dict[str, object]:
        """Hand the page to the owner: here when they press something on it, or in an ordinary window to sign in."""
        if args.get("sign_in") is True:
            return self._hand_over(self._location(), "sign_in")
        self._notice(str(args.get("say") or "Carry on here; I'll continue when the page changes."), True)
        self.guide["before"], self.guide["turn"] = self._signature(), "page"
        return {"ok": True, "state": "your_turn", "where": "page", "host": self.guide["host"], "reason": "owner"}

    def _guide_wait(self, args: Dict[str, object]) -> Dict[str, object]:
        """A short wait, so the Bridge's other work is never held up for long."""
        deadline = time.time() + WAIT_SECONDS
        while True:
            if self.guide["turn"] == "window":
                if not self._window_open():
                    time.sleep(1.5)   # Chrome lets go of the profile a moment after its window closes
                    return self._drive(self.guide["url"]) or self._guide_look({})
            elif self.guide["turn"] == "page":
                elsewhere = self._elsewhere()
                if elsewhere:
                    return self._hand_over(elsewhere, "other_site")
                if self._signature() != self.guide["before"]:
                    self.guide["turn"] = ""
                    return self._guide_look({})
            else:
                return self._guide_look({})
            if time.time() >= deadline:
                return {"ok": True, "state": "waiting"}
            time.sleep(0.5)
