import json
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs

import bridge_device as bd
import sentienta_bridge as bridge


class Reply:
    def __init__(self, status, body):
        self.status_code, self.body = status, body

    def json(self):
        return self.body


WAITING = Reply(401, {"error": "bridge_not_approved"})
REMOVED = Reply(401, {"error": "bridge_removed"})


def work(*queues):
    return Reply(200, {"userID": "owner", "queues": list(queues)})


class ConnectByLink(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.file = Path(folder.name) / "connection.bin"
        patcher = patch.object(bd, "path", lambda: self.file)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(setattr, bd, "_device", None)
        self.logged, self.queries, self.now = [], {}, 1000.0

    def start(self, by_link=False, **options):
        return bd.start(by_link=by_link, services=["native_browser"], accepted=["desktop", "desktop_browser"],
                        log=self.logged.append, **options)

    def turn(self, reply, after=60):
        self.now += after
        sent = []
        bd.current()._post = lambda url, **k: sent.append((url, k)) or reply
        bd.maintain(self.queries, threading.Lock(), lambda team, query, user, headers: types.SimpleNamespace(
            team_name=team, query_id=query, user_id=user, auth_headers=headers), log=self.logged.append, now=self.now)
        return sent

    def test_nothing_changes_unless_asked(self):
        self.assertIsNone(self.start())
        self.assertFalse(self.file.exists())
        self.assertEqual(bd.endpoint_for({"Authorization": "x"}, "https://usual"), "https://usual")

    def test_the_link_shows_a_fingerprint_and_never_the_key(self):
        device = self.start(by_link=True)
        fields = parse_qs(device.link.split("?", 1)[1])
        self.assertEqual((fields["bridge"], fields["key"]), ([device.bridge_id], [device.key_hash]))
        self.assertRegex(device.link.split("#")[1], r"^[A-Za-z0-9_-]+\?[A-Za-z0-9_=&%.-]*$")   # the page keeps it through sign-in
        self.assertRegex(device.bridge_id, r"^[a-z2-7]{26}$")
        self.turn(WAITING)
        self.turn(work())
        self.assertNotIn(device.key, "".join(self.logged))
        self.assertIn(device.check_code, "".join(self.logged))

    def test_the_same_link_survives_a_restart_before_approval(self):
        link = self.start(by_link=True).link
        self.assertEqual(self.start(by_link=True).link, link)
        self.assertIsNone(self.start())

    def test_once_approved_it_reconnects_by_itself(self):
        self.start(by_link=True)
        self.turn(WAITING)
        self.assertFalse(bd.connected())
        self.turn(work())
        self.assertTrue(bd.connected())
        self.logged.clear()
        self.assertTrue(self.start().approved)
        self.assertNotIn("Approve", "".join(self.logged))
        self.turn(Reply(500, {}))   # an outage does not disconnect it
        self.assertTrue(bd.connected() and self.start().approved)

    def test_it_collects_only_work_it_can_do_at_its_own_address(self):
        self.start(by_link=True)
        sent = self.turn(work({"teamName": "agent-task:wr_v3_read_1", "queryID": "1", "bridgeID": "desktop_browser"},
                              {"teamName": "agent-task:wr_v3_run_2", "queryID": "2", "bridgeID": "desktop_openclaw"}))
        self.assertEqual(sent[0][0], bd.ENDPOINT)
        self.assertEqual([q.only_bridge_ids for q in self.queries.values()], [["desktop_browser"]])
        query = next(iter(self.queries.values()))
        posted = []
        with patch.object(bridge, "http_post_json", side_effect=lambda url, payload, headers: posted.append((url, payload["type"])) or {}):
            bridge.poll_bridge_messages("https://usual", query.auth_headers, query.team_name, "1", "desktop_browser", "owner")
            bridge.post_bridge_result("https://usual", query.auth_headers, query.team_name, "1", "desktop_browser", "s", {}, {"msg_id": "1"}, "owner")
        self.assertEqual(posted, [(bd.ENDPOINT, "getBridgeMessages"), (bd.ENDPOINT, "putBridgeMessages")])

    def test_removal_stops_its_work_and_shows_a_new_link(self):
        old = self.start(by_link=True)
        first = (old.bridge_id, old.key)
        self.turn(work({"teamName": "agent-task:wr_v3_read_1", "queryID": "1", "bridgeID": "desktop_browser"}))
        self.queries[("t", "q")] = types.SimpleNamespace(auth_headers={"Authorization": "page"})
        self.turn(REMOVED)
        self.assertEqual(list(self.queries), [("t", "q")])
        self.assertFalse(bd.connected())
        self.assertNotIn(bd.current().bridge_id, first)
        self.assertNotIn(bd.current().key, first)
        self.assertIn(bd.current().link, "".join(self.logged))

    def test_if_sentienta_forgets_it_the_link_is_shown_again(self):
        self.start(by_link=True)
        self.turn(work())
        self.logged.clear()
        self.turn(WAITING)
        self.turn(WAITING)
        self.assertEqual("".join(self.logged).count(bd.current().link), 1)
        self.assertFalse(bd.connected())
        self.turn(work())
        self.assertTrue(bd.connected())

    def test_it_asks_less_often_when_nobody_approves(self):
        self.start(by_link=True)
        bd.current().waiting_since = self.now
        self.turn(WAITING, after=1)
        self.assertEqual(bd.current().next_discovery, self.now + bd.WAIT_SECONDS)
        self.turn(WAITING, after=bd.WAIT_FAST_FOR)
        self.assertEqual(bd.current().next_discovery, self.now + bd.WAIT_SLOW_SECONDS)

    def test_the_key_goes_only_to_a_secure_or_local_address(self):
        self.assertIsNone(self.start(by_link=True, endpoint="http://elsewhere.example.com/x"))
        self.start(by_link=True)
        self.turn(work())
        self.assertIsNone(self.start(endpoint="https://elsewhere.example.com/x"))

    def test_the_saved_key_is_not_readable_on_windows(self):
        device = self.start(by_link=True)
        if bd.saved.encrypted():
            self.assertNotIn(device.key.encode(), self.file.read_bytes())
        bd.forget()
        self.assertFalse(self.file.exists())


if __name__ == "__main__":
    unittest.main()
