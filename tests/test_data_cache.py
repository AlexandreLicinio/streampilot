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
                self.poller.interval = 10
                release.set()
                deadline = time.monotonic() + 2
                while self.data(id="1")["state"] == "pending" and time.monotonic() < deadline:
                    time.sleep(0.01)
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

    def test_healthy_device_refreshes_while_another_device_is_blocked(self):
        with self.server.connect_db() as db:
            db.execute("INSERT INTO devices VALUES(2,'healthy','https','healthy',8896,NULL,'secret')")
        blocked, release, healthy_twice = threading.Event(), threading.Event(), threading.Event()
        calls = []

        def fetch(base, token, timeout):
            calls.append(base)
            if "offline" in base:
                blocked.set()
                release.wait(5)
            elif calls.count("https://healthy:8896") >= 2:
                healthy_twice.set()
            return True, {"inputs": {}}

        with patch.object(self.server, "fetch_streamhub", side_effect=fetch), \
             patch.object(self.server, "LOGGER"), \
             patch("collect.scripts.streamhub.fetch_logs_structured", return_value=(True, [])):
            self.poller.start()
            try:
                self.assertTrue(blocked.wait(2))
                self.assertTrue(healthy_twice.wait(3))
                self.assertEqual(self.data(id="1")["state"], "pending")
                self.assertTrue(self.data(id="2")["ok"])
                self.assertEqual(calls.count("https://offline:8896"), 1)
            finally:
                release.set()
                self.poller.stop()

    def test_changed_device_discards_old_inflight_result(self):
        blocked, release, new_fetch = threading.Event(), threading.Event(), threading.Event()

        def fetch(base, token, timeout):
            if "offline" in base:
                blocked.set()
                release.wait(5)
                return True, {"host": "old"}
            new_fetch.set()
            return True, {"host": "new"}

        with patch.object(self.server, "fetch_streamhub", side_effect=fetch), \
             patch.object(self.server, "LOGGER"), \
             patch("collect.scripts.streamhub.fetch_logs_structured", return_value=(True, [])):
            self.poller.start()
            try:
                self.assertTrue(blocked.wait(2))
                with self.server.connect_db() as db:
                    db.execute("UPDATE devices SET host='new' WHERE id=1")
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    with self.poller._snapshot_lock:
                        if self.poller._devices.get(1, (None, None, None, None))[3] == "new":
                            break
                    time.sleep(0.01)
                else:
                    self.fail("Changed device configuration was not reloaded")
                release.set()
                self.assertTrue(new_fetch.wait(2))
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    result = self.data(id="1")
                    if result["ok"]:
                        break
                    time.sleep(0.01)
                self.assertEqual(result["payload"]["host"], "new")
            finally:
                release.set()
                self.poller.stop()

    def test_worker_count_is_bounded_and_no_device_is_polled_twice(self):
        with self.server.connect_db() as db:
            for did in range(2, 9):
                db.execute("INSERT INTO devices VALUES(?,?, 'https',?,8896,NULL,'secret')",
                           (did, f"device{did}", f"host{did}"))
        release, four_entered = threading.Event(), threading.Event()
        lock, calls = threading.Lock(), []

        def fetch(base, token, timeout):
            with lock:
                calls.append(base)
                if len(calls) == 4:
                    four_entered.set()
            release.wait(5)
            return True, {"inputs": {}}

        with patch.object(self.server, "fetch_streamhub", side_effect=fetch), \
             patch.object(self.server, "LOGGER"), \
             patch("collect.scripts.streamhub.fetch_logs_structured", return_value=(True, [])):
            self.poller.start()
            try:
                self.assertTrue(four_entered.wait(2))
                time.sleep(0.15)
                with lock:
                    self.assertEqual(len(calls), 4)
                    self.assertEqual(len(set(calls)), 4)
            finally:
                release.set()
                self.poller.stop()

    def test_collector_sessions_are_distinct_per_thread(self):
        from collect.scripts.streamhub import _http_session

        barrier = threading.Barrier(2)
        sessions = []

        def get_session():
            first = _http_session()
            barrier.wait(timeout=2)
            sessions.append((first, _http_session()))

        threads = [threading.Thread(target=get_session) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=3)
            self.assertFalse(thread.is_alive())
        self.assertEqual(len(sessions), 2)
        self.assertIs(sessions[0][0], sessions[0][1])
        self.assertIs(sessions[1][0], sessions[1][1])
        self.assertIsNot(sessions[0][0], sessions[1][0])

    def test_stop_does_not_wait_for_blocked_device_or_publish_its_result(self):
        entered, release = threading.Event(), threading.Event()

        def blocked_fetch(*args, **kwargs):
            entered.set()
            release.wait(5)
            return True, {"inputs": {}}

        with patch.object(self.server, "fetch_streamhub", side_effect=blocked_fetch), \
             patch.object(self.server, "LOGGER"):
            self.poller.start()
            worker = None
            try:
                self.assertTrue(entered.wait(2))
                with self.poller._snapshot_lock:
                    worker = self.poller._inflight[1][1]
                started = time.monotonic()
                self.poller.stop()
                self.assertLess(time.monotonic() - started, 2.5)
                self.assertTrue(worker.is_alive())
                release.set()
                worker.join(timeout=2)
                self.assertFalse(worker.is_alive())
                self.assertEqual(self.data(id="1")["state"], "pending")
                self.server.LOGGER.observe_payload.assert_not_called()
            finally:
                release.set()
                if worker:
                    worker.join(timeout=2)
                self.poller.stop()

    def test_restart_discards_result_from_old_worker(self):
        entered, release, next_fetch = threading.Event(), threading.Event(), threading.Event()
        calls = []

        def fetch(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                entered.set()
                release.wait(5)
                return True, {"source": "old"}
            next_fetch.set()
            return True, {"source": "new"}

        with patch.object(self.server, "fetch_streamhub", side_effect=fetch), \
             patch.object(self.server, "LOGGER"), \
             patch("collect.scripts.streamhub.fetch_logs_structured", return_value=(True, [])):
            self.poller.start()
            try:
                self.assertTrue(entered.wait(2))
                self.poller.stop()
                self.poller.start()
                release.set()
                self.assertTrue(next_fetch.wait(2))
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    result = self.data(id="1")
                    if result["ok"]:
                        break
                    time.sleep(0.01)
                self.assertEqual(result["payload"]["source"], "new")
            finally:
                release.set()
                self.poller.stop()


if __name__ == "__main__":
    unittest.main()
