import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sentienta_site_browser import SiteBrowser


class Response:
    status = 200
    def __enter__(self): return self
    def __exit__(self, *a): return False


class ScreenshotUploadTests(unittest.TestCase):
    def test_each_screenshot_uses_the_next_upload_link(self):
        root = Path(tempfile.mkdtemp())
        shot = root / 'a.jpg'; shot.write_bytes(b'\xff\xd8jpeg')
        w = SiteBrowser(profile_root=root / 'p', screenshot_root=root / 's')
        w._take_upload_slots({'screenshot_uploads': [{'url': 'https://s3.example/put1', 'key': 'screenshots/u/r/1.jpg'}]})
        sent = []
        def urlopen(request, timeout=0):
            sent.append((request.full_url, request.get_method(), request.data, request.headers.get('Content-type')))
            return Response()
        with patch('urllib.request.urlopen', urlopen):
            self.assertEqual(w._uploaded(str(shot)), {'screenshotKey': 'screenshots/u/r/1.jpg'})
            self.assertEqual(w._uploaded(str(shot)), {})  # no links left: the picture stays here
        self.assertEqual(sent, [('https://s3.example/put1', 'PUT', b'\xff\xd8jpeg', 'image/jpeg')])

    def test_a_failed_upload_keeps_the_picture_local(self):
        root = Path(tempfile.mkdtemp())
        shot = root / 'a.jpg'; shot.write_bytes(b'x')
        w = SiteBrowser(profile_root=root / 'p', screenshot_root=root / 's')
        w._take_upload_slots({'screenshot_uploads': [{'url': 'https://s3.example/put1', 'key': 'k'}]})
        def urlopen(request, timeout=0):
            raise OSError('network down')
        with patch('urllib.request.urlopen', urlopen):
            self.assertEqual(w._uploaded(str(shot)), {})
        w._take_upload_slots({'screenshot_uploads': [{'url': 'http://insecure.example', 'key': 'k'}]})
        self.assertEqual(w._uploaded(str(shot)), {})


if __name__ == '__main__':
    unittest.main()
