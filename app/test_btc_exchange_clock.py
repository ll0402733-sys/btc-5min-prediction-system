import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import btc_exchange_clock as clock


class ExchangeClockTests(unittest.TestCase):
    def status_file(self, folder: str, *, now: float, **changes) -> Path:
        value = {
            "updated_at": datetime.fromtimestamp(now, timezone.utc).isoformat(),
            "operational": True,
            "health_latency_ms": 140.0,
            "binance_server_time_offset_ms": 1400.0,
        }
        value.update(changes)
        path = Path(folder) / "status.json"
        path.write_text(json.dumps(value), encoding="utf-8")
        return path

    def test_exchange_time_applies_valid_binance_offset(self):
        now = 1_000_000.0
        with tempfile.TemporaryDirectory() as folder:
            path = self.status_file(folder, now=now)
            status = clock.exchange_clock_status(now, status_file=path)
            self.assertTrue(status["synced"])
            self.assertEqual(status["reason"], "ok")
            self.assertAlmostEqual(status["offset_ms"], 1400.0)
            old_path = clock.STATUS_FILE
            try:
                clock.STATUS_FILE = path
                self.assertAlmostEqual(
                    clock.exchange_time(now, require_sync=True), now + 1.4
                )
            finally:
                clock.STATUS_FILE = old_path

    def test_stale_or_unhealthy_clock_fails_closed(self):
        now = 1_000_000.0
        with tempfile.TemporaryDirectory() as folder:
            path = self.status_file(
                folder,
                now=now - clock.MAX_STATUS_AGE_SECONDS - 1,
            )
            status = clock.exchange_clock_status(now, status_file=path)
            self.assertFalse(status["synced"])
            self.assertEqual(status["reason"], "status_stale")

            path = self.status_file(folder, now=now, operational=False)
            status = clock.exchange_clock_status(now, status_file=path)
            self.assertFalse(status["synced"])
            self.assertEqual(status["reason"], "proxy_not_operational")


if __name__ == "__main__":
    unittest.main()
