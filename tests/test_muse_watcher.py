"""Offline checks for pre-dispatch claims and BTC-only decisions."""
import http.client
import importlib.util
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("muse", Path(__file__).resolve().parents[1] / "scripts/muse_watcher.py")
muse = importlib.util.module_from_spec(spec)
spec.loader.exec_module(muse)


class WatcherTests(unittest.TestCase):
    def test_timestamp_boundaries(self):
        now = datetime.now(timezone.utc)
        for invalid in (None, "yesterday", now.replace(tzinfo=None).isoformat(),
                        (now + timedelta(seconds=1)).isoformat(), (now - timedelta(seconds=601)).isoformat()):
            self.assertTrue(muse.is_stale({"issued_at": invalid}, now))
        for offset in (0, 600):
            self.assertFalse(muse.is_stale({"issued_at": (now - timedelta(seconds=offset)).isoformat()}, now))

    def test_durable_claims_survive_crash_and_replay(self):
        with tempfile.TemporaryDirectory() as root:
            file = Path(root) / "claims.db"
            db = sqlite3.connect(file)
            muse.initialize(db, {"last_decision_id": "old"})
            with patch.object(muse, "execute", side_effect=RuntimeError("crash")):
                with self.assertRaises(RuntimeError):
                    muse.process(db, {"id": "A"}, None)
            db.close()
            db = sqlite3.connect(file)
            with patch.object(muse, "execute", return_value={"status": "accepted"}) as send, patch.object(muse, "log"):
                for key in ("old", "A", "B", "A"):
                    muse.process(db, {"id": key}, None)
                self.assertEqual(send.call_count, 1)
            state, = db.execute("SELECT state FROM decisions WHERE id='A'").fetchone()
            self.assertEqual(json.loads(state)["last_result"]["status"], "unknown")
            db.close()

    def test_invalid_responses_are_uncertain_and_never_retried(self):
        for failure in (http.client.IncompleteRead(b"short"), ValueError("invalid JSON")):
            with patch.object(http.client, "HTTPConnection") as connection:
                client = connection.return_value
                client.getresponse.return_value.read.side_effect = failure
                self.assertEqual(muse.call_local_api(1, "Bearer test", "sell")["status"], "unknown")
                self.assertEqual(client.request.call_count, 1)

    def test_only_btc_can_reach_order_service(self):
        with patch.object(muse, "call_local_api") as send:
            for action in ("buy", "sell"):
                decision = {"id": "X", "action": action, "issued_at": muse.now_iso(), "symbol": "ETH"}
                self.assertEqual(muse.execute(decision, (1, "test"))["status"], "refused")
            send.assert_not_called()
