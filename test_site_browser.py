"""End-to-end check of saved-sign-in sites against a local stand-in site (needs Chrome or Edge)."""
import sys, threading, json, tempfile, pathlib
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import parse_qs
submitted = []
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send(self, body, extra=None):
        self.send_response(200); self.send_header('Content-Type', 'text/html')
        for k, v in (extra or {}).items(): self.send_header(k, v)
        self.end_headers(); self.wfile.write(body.encode())
    def signed(self): return 'sid=ok' in (self.headers.get('Cookie') or '')
    def do_GET(self):
        if self.path.startswith('/login'):
            return self.send('<html><body>Logged in</body></html>', {'Set-Cookie': 'sid=ok; Max-Age=86400; Path=/'})
        if not self.signed():
            return self.send('<html><title>Sign in</title><body><form><label>Email<input name=e></label><label>Password<input type=password name=p></label><button>Sign in</button></form></body></html>')
        if self.path.startswith('/dashboard'):
            return self.send('<html><title>Dashboard</title><body><h1>Dashboard</h1><a href="/reports">Reports</a>'
                '<button onclick="fetch(&quot;/deleted&quot;,{method:&quot;POST&quot;})">Delete account</button>'
                '<a href="https://elsewhere.example.org/">Partner site</a></body></html>')
        if self.path.startswith('/reports'):
            return self.send('<html><title>Reports</title><body><h1>Reports</h1><div role=tablist>'
                '<span role=tab tabindex=0 onclick="document.getElementById(&quot;v&quot;).textContent=&quot;Monthly revenue 1200&quot;">Monthly</span>'
                '</div><p id=v>Weekly revenue 300</p></body></html>')
        if self.path.startswith('/contact'):
            return self.send('<html><title>Contact</title><body><h1>Contact us</h1><form method=post action=/thanks>'
                '<label>Your name<input name=name required></label><label>Email address<input type=email name=email></label>'
                '<label>Message<textarea name=msg></textarea></label><button type=submit>Send message</button></form></body></html>')
        return self.send('<html><title>Account</title><body><h1>Account of Chris</h1><p>Balance 42</p></body></html>')
    def do_POST(self):
        if self.path.startswith('/deleted'):
            submitted.append('DELETED'); return self.send('gone')
        n = int(self.headers.get('Content-Length') or 0); data = parse_qs(self.rfile.read(n).decode())
        submitted.append(data); return self.send('<html><title>Thanks</title><body>Thanks, message received from ' + data.get('name', [''])[0] + '</body></html>')
import unittest
from sentienta_site_browser import SiteBrowser


class SiteBrowserFlow(unittest.TestCase):
    def test_view_prepare_and_approved_submit(self):
        try:
            from sentienta_browser_worker import _find_chrome
            _find_chrome()
        except Exception:
            self.skipTest("Chrome or Edge is not installed")
        srv = ThreadingHTTPServer(('127.0.0.1', 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.shutdown)
        root = pathlib.Path(tempfile.mkdtemp())
        w = SiteBrowser(profile_root=root / 'profiles', screenshot_root=root / 'shots'); w.allow_localhost = True
        B = 'http://127.0.0.1:%d' % srv.server_address[1]
        self.assertIn('Not signed in', w.dispatch('browser.site_view', {'urls': [B + '/account']})['pages'][0]['error'])
        w._approve('127.0.0.1')
        self.assertTrue(w.dispatch('browser.site_view', {'urls': [B + '/account']})['pages'][0]['signInNeeded'])
        s = w._open(B + '/login', '127.0.0.1', 'x'); w._close(s, 'x')  # stands in for the owner's own sign-in
        view = w.dispatch('browser.site_view', {'urls': [B + '/account', B + '/contact']})['pages']
        self.assertFalse(view[0]['signInNeeded']); self.assertIn('Balance 42', view[0]['text'])
        self.assertEqual([f['label'] for f in view[1]['form']['fields']], ['Your name', 'Email address', 'Message'])
        p = w.dispatch('browser.site_prepare', {'url': B + '/contact', 'fields': [{'field': 'Your name', 'value': 'Chris'},
                       {'field': 'email', 'value': 'c@example.com'}, {'field': 'Phone', 'value': '1'}]})
        self.assertEqual([m['label'] for m in p['matched']], ['Your name', 'Email address'])
        self.assertEqual(p['unmatched'][0]['field'], 'Phone')
        self.assertEqual(submitted, [])
        with self.assertRaises(Exception):
            w.dispatch('browser.site_submit', {'url': B + '/contact', 'fields': p['matched'], 'submit_label': 'Send message'})
        r = w.dispatch('browser.site_submit', {'url': B + '/contact', 'fields': p['matched'],
                       'submit_label': p['submitActions'][0]['label'], 'approval_id': 'ap1'})
        self.assertEqual(r['state'], 'submitted')
        self.assertEqual(submitted, [{'name': ['Chris'], 'email': ['c@example.com']}])
        self.assertIn('"approvalID": "ap1"', (root / 'site_actions.log').read_text())
        walk = w.dispatch('browser.site_walk', {'url': B + '/dashboard', 'steps': ['Reports', 'Monthly', 'Delete account']})
        steps = walk['steps']
        self.assertIn('Reports', [c['label'] for c in steps[0]['choices']])
        self.assertNotIn('Delete account', [c['label'] for c in steps[0]['choices']])
        self.assertIn('Weekly revenue 300', steps[1]['text'])
        self.assertIn('Monthly revenue 1200', steps[2]['text'])
        self.assertTrue(all(st.get('screenshotPath') for st in steps[:3]))
        self.assertIn('action', steps[3]['skipped'])
        self.assertNotIn('DELETED', submitted)
        off = w.dispatch('browser.site_walk', {'url': B + '/dashboard', 'steps': ['Partner site']})['steps']
        self.assertIn('leaves the approved site', off[1]['skipped'])


if __name__ == "__main__":
    unittest.main()
