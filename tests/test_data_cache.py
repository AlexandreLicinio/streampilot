import inspect
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from streampilot.logger import LiveLogger


class DataCacheTests(unittest.TestCase):
    def setUp(self):
        with patch("streampilot.logger.LiveLogger"):
            from streampilot import server
        self.server = server
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db_patch = patch.object(server, "DB_PATH", Path(tmp.name) / "mini.db")
        db_patch.start()
        self.addCleanup(db_patch.stop)
        with patch("threading.Thread.start"):
            LiveLogger(server.DB_PATH)
        with server.connect_db() as db:
            db.execute("INSERT INTO devices VALUES(1,'test','https','offline',8896,NULL,'secret')")
            db.execute("INSERT INTO live_session(id,device_id,device_host,input_key,"
                       "input_index,started_at) VALUES(7,'1','offline','0',1,'2026-01-01')")
        response_patch = patch.object(server.cherrypy, "response", SimpleNamespace(headers={}))
        response_patch.start()
        self.addCleanup(response_patch.stop)
        self.poller = server.BackgroundPoller(server.DB_PATH, interval=0.01)
        poller_patch = patch.object(server, "POLLER", self.poller)
        poller_patch.start()
        self.addCleanup(poller_patch.stop)
        self.row = (1, "test", "https", "offline", 8896, None, "secret")

    def data(self, **selector):
        return json.loads(inspect.unwrap(self.server.App.data)(self.server.App(), **selector))

    def test_http_requests_do_not_wait_for_blocked_collection(self):
        entered, release = threading.Event(), threading.Event()

        def blocked_fetch(*args, **kwargs):
            entered.set()
            release.wait(2)
            return False, "ConnectTimeout: /?api_key=secret"

        with patch.object(self.server, "fetch_streamhub", side_effect=blocked_fetch) as fetch:
            self.poller.start()
            try:
                self.assertTrue(entered.wait(2))
                for selector in ({"id": "1"}, {"host": "offline"}, {"session_id": "7"}):
                    started = time.monotonic()
                    result = self.data(**selector)
                    self.assertLess(time.monotonic() - started, 0.1)
                    self.assertEqual(result["state"], "pending")
                    self.assertIsNone(result["timestamp"])
            finally:
                self.poller._stop.set()
                release.set()
                self.poller.stop()
            fetch.assert_called_once_with("https://offline:8896", "secret", timeout=5)
        failed = self.data(id="1")
        self.assertFalse(failed["ok"])
        self.assertEqual(failed["state"], "unavailable")
        self.assertNotIn("secret", json.dumps(failed))

    def test_cached_success_failure_recovery_and_changed_configuration(self):
        payload = {"inputs": {"0": {"status": "on"}}}
        with patch.object(self.server, "fetch_streamhub") as fetch:
            with patch.object(self.server.time, "time", return_value=123):
                self.poller._publish_snapshot(self.row, True, payload)
            result = self.data(id="1")
            self.assertEqual(result, {
                "ok": True, "payload": payload, "timestamp": 123000, "state": "available"
            })
            self.poller._publish_snapshot(self.row, False, "timeout")
            self.assertEqual(self.data(id="1")["state"], "unavailable")
            self.poller._publish_snapshot(self.row, True, payload)
            self.assertTrue(self.data(id="1")["ok"])
            with self.server.connect_db() as db:
                db.execute("UPDATE devices SET token='changed' WHERE id=1")
            self.assertEqual(self.data(id="1")["state"], "pending")
            self.assertEqual(self.data(id="999")["error"], "not found")
            fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
