"""Going through a setup with the owner, against local stand-in sites (needs Chrome or Edge).

127.0.0.1 plays the site being set up; localhost plays the other site that has to allow access.
"""
import pathlib, sys, tempfile, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch
import sentienta_site_guide as guide_module
from sentienta_browser_worker import _find_chrome
from sentienta_site_guide import GuidedSiteBrowser, OWNER_ONLY

state = {}


def page(title, body):
    return '<html><title>%s</title><body><h1>%s</h1>%s</body></html>' % (title, title, body)


class Site(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        path, other = self.path.split('?')[0], 'http://localhost:%d/allow' % self.server.server_address[1]
        state.setdefault('visits', []).append((self.headers['Host'].split(':')[0], path))
        code, body = 200, ''
        if path == '/refused':
            code, body = 403, 'No automated visitors'
        elif path == '/allow':
            body = page('Allow access', '<button>Grant access</button>')
        elif path == '/moved':
            self.send_response(302); self.send_header('Location', other); self.end_headers(); return
        elif path == '/stores':
            body = page('My stores', ('<p>Etsy: connected</p>' if state.get('linked') else '<p>No sales channel</p>')
                + '<form onsubmit="return false"><label>Store name<input name=n></label><label for=col>Colour</label><select id=col><option value=r>Red</option><option value=b>Blue</option></select>'
                  '<label><input type=checkbox id=tips>Show tips</label><label><input type=checkbox id=agree>I agree to the terms</label></form>'
                  '<button type=button onclick="location.href=\'/channels\'">Add a new store</button>'
                  '<button type=button onclick="fetch(\'/deleted\')">Delete store</button>')
        elif path == '/channels':
            body = page('Choose a channel', '<button type=button onclick="location.href=\'%s\'">Etsy</button>'
                        '<button type=button onclick="window.open(\'%s\')">Etsy in a new tab</button>'
                        '<button type=button onclick="document.body.append(Object.assign(document.createElement(\'p\'),{textContent:\'x\'}));document.title=\'Published\'">Publish</button>' % (other, other))
        elif path == '/cookies':
            body = page('Shop', '<button type=button>Next</button><div style="position:fixed;inset:0;background:#fff">We use cookies <button type=button>Continue to Site</button></div>')
        elif path == '/billing':
            body = page('Billing', '<form><label>Card number<input name=c></label><button>Continue</button></form>')
        self.send_response(code); self.send_header('Content-Type', 'text/html'); self.end_headers(); self.wfile.write(body.encode())


class Window:
    """Stands in for the ordinary window the owner uses; nothing may drive it."""
    opened = []
    def __init__(self, command, **kw): self.url, self.open = command[-1], True; Window.opened.append(self)
    def poll(self): return None if self.open else 0


class Guide(unittest.TestCase):
    def setUp(self):
        try: _find_chrome()
        except Exception: self.skipTest('Chrome or Edge is not installed')
        state.clear(); Window.opened = []
        server = ThreadingHTTPServer(('127.0.0.1', 0), Site)
        threading.Thread(target=server.serve_forever, daemon=True).start(); self.addCleanup(server.shutdown)
        root = pathlib.Path(tempfile.mkdtemp())
        self.b = GuidedSiteBrowser(profile_root=root / 'profiles', screenshot_root=root / 'shots')
        self.b.allow_localhost, self.b.visible = True, False
        self.addCleanup(self.b.close_all)
        self.base = 'http://127.0.0.1:%d' % server.server_address[1]
        self.enterContext(patch.object(guide_module.subprocess, 'Popen', self.popen)) if hasattr(self, 'enterContext') else None

    real = staticmethod(guide_module.subprocess.Popen)

    def popen(self, command, **kw):
        driven = any(str(c).startswith('--remote-debugging-port') for c in command)
        return self.real(command, **kw) if driven else Window(command)

    def go(self, action, **args):
        return self.b.dispatch('browser.site_guide', {'action': action, 'guide_id': 'g1', **args})

    def test_it_clicks_through_and_leaves_the_other_site_to_the_owner(self):
        first = self.go('open', url=self.base + '/stores', step_text='Name the store Wry Christmas, then choose Etsy.')
        self.assertEqual((first['state'], first['title']), ('page', 'My stores'))
        self.assertIn('Add a new store', first['buttons'])
        self.assertEqual(first['ownerButtons'], ['Delete store'])
        self.assertEqual(self.go('click', label='Delete store')['reason'], 'owner_only')
        self.assertEqual(self.go('type', field='Store name', value='Something else')['what'], 'value_not_in_step')
        self.assertEqual(self.go('type', field='Store name', value='Chris')['what'], 'value_not_in_step')   # not part of a word
        self.assertEqual(self.go('type', field='Store name', value='Wry Christmas')['state'], 'page')
        self.assertEqual(self.go('type', field='Colour', value='Blue')['state'], 'page')
        self.assertEqual(self.go('type', field='Show tips', value=True)['state'], 'page')
        self.assertEqual(self.go('type', field='I agree to the terms', value=True)['reason'], 'owner_only')
        s = self.b._guide_session()
        self.assertEqual(self.b._evaluate(s, "[document.querySelector('input[name=n]').value, document.querySelector('select').value, tips.checked, agree.checked]"),
                         ['Wry Christmas', 'b', True, False])
        self.assertEqual(self.go('click', label='Add a new store')['title'], 'Choose a channel')
        turn = self.go('click', label='Etsy')
        self.assertEqual((turn['state'], turn['where'], turn['host']), ('your_turn', 'window', 'localhost'))
        self.assertTrue(Window.opened[0].url.endswith('/allow'))
        self.assertEqual(self.b.sessions, {})                                        # nothing is driven meanwhile
        self.assertEqual(self.go('click', label='Grant access')['state'], 'waiting')
        self.assertEqual(self.go('wait')['state'], 'waiting')
        with self.assertRaisesRegex(Exception, 'going through a setup'):
            self.b._open(self.base + '/stores', '127.0.0.1', 'team')
        state['linked'] = True; Window.opened[0].open = False                        # the owner allowed it and closed the window
        back = self.go('wait')
        self.assertIn('Etsy: connected', back['text'])
        self.assertNotIn(('127.0.0.1', '/deleted'), state['visits'])
        self.assertEqual(self.go('close')['state'], 'closed')
        self.assertEqual(self.go('wait')['state'], 'closed')

    def test_a_new_tab_at_another_site_is_the_owners_too(self):
        self.go('open', url=self.base + '/channels', step_text='')
        self.assertEqual(self.go('click', label='Etsy in a new tab')['where'], 'window')
        self.assertTrue(Window.opened[0].url.endswith('/allow'))

    def test_the_owner_presses_what_is_theirs_and_it_carries_on(self):
        self.go('open', url=self.base + '/channels', step_text='')
        self.assertEqual(self.go('click', label='Publish')['reason'], 'owner_only')
        self.assertEqual(self.go('owner', say='Press Publish when you are ready.')['where'], 'page')
        self.assertTrue(self.b._evaluate(self.b._guide_session(), "!!document.getElementById('sentienta-guide-notice')"))
        self.assertEqual(self.go('wait')['state'], 'waiting')
        self.b._evaluate(self.b._guide_session(), "[...document.querySelectorAll('button')].find(b => b.textContent === 'Publish').click()")
        after = self.go('wait')
        self.assertEqual((after['state'], after['title']), ('page', 'Published'))
        self.assertNotIn('Your turn', after['text'])

    def test_a_button_under_a_cookie_notice_is_not_pressed_through_it(self):
        self.go('open', url=self.base + '/cookies', step_text='')
        self.assertEqual(self.go('click', label='Next')['what'], 'covered')

    def test_private_pages_refusals_redirects_and_a_closed_window(self):
        bill = self.go('open', url=self.base + '/billing', step_text='Card number 4242')
        self.assertEqual(bill['private'], 'Card number')
        self.assertEqual(self.go('type', field='Card number', value='4242')['reason'], 'owner_only')
        self.assertEqual(self.go('click', label='Continue')['reason'], 'owner_only')
        self.b._guide_session().browser_connection.call('Browser.close'); time.sleep(2)
        self.assertEqual(self.go('look')['state'], 'closed')
        self.assertEqual(self.go('open', url=self.base + '/refused', step_text='')['reason'], 'refused')
        Window.opened[-1].open = False
        self.go('close')
        self.assertEqual(self.go('open', url=self.base + '/moved', step_text='')['reason'], 'other_site')

    def test_what_only_the_owner_presses(self):
        for label in ('Pay now', 'Buy', 'Publish', 'Grant access', 'Allow Access', 'I agree', 'Sign in', 'Log in', 'Delete', 'Continue for $19.99',
                      'Start free trial', 'Submit', 'Create account', 'Authorize app', 'Place order', 'Confirm'):
            self.assertTrue(OWNER_ONLY.search(label), label)
        for label in ('Add a new store', 'Connect', 'Etsy', 'Next', 'Continue', 'Save', 'Manage my stores', 'My products', 'Orders', 'Listings', 'Skip for now'):
            self.assertFalse(OWNER_ONLY.search(label), label)


if __name__ == '__main__':
    unittest.main()
