"""Test the actual Flask scheduler API with dummy configuration; no scraping or database calls."""
import os
import unittest
from unittest.mock import patch, Mock

# Never inherit a real key or enable a live source in this test.
os.environ.update(
    SUPABASE_URL="https://example.invalid", SUPABASE_KEY="test-placeholder-not-a-secret",
    ENABLE_SCRAPING="false", ENABLED_SOURCES="", SCRAPE_ON_STARTUP="false",
    TRIGGER_SECRET="offline-test-trigger", ALLOWED_ORIGIN="",
)

with patch("supabase.create_client", return_value=Mock(name="offline_database")):
    import main_scheduler as scheduler


class SchedulerApiTests(unittest.TestCase):
    def setUp(self):
        scheduler._http_limiter = scheduler.RequestLimiter()
        self.client = scheduler.app.test_client()
        self.headers = {"X-Trigger-Secret": "offline-test-trigger"}
        scheduler.supabase.reset_mock()

    def tearDown(self):
        self.assertFalse(scheduler.supabase.mock_calls, "HTTP contract test must not touch database")

    def test_health(self):
        result = self.client.get("/")
        self.assertEqual(result.status_code, 200)
        self.assertFalse(result.json["scraping_enabled"])

    def test_protected_endpoints(self):
        for method, path in (("get", "/status"), ("post", "/scrape")):
            self.assertEqual(getattr(self.client, method)(path).status_code, 401)
        self.assertEqual(self.client.get("/status", headers=self.headers).status_code, 200)
        self.assertEqual(self.client.post("/scrape", headers=self.headers).status_code, 503)

    def test_enabled_trigger_contract_never_runs_connector(self):
        with patch.object(scheduler, "ENABLE_SCRAPING", True):
            with patch.object(scheduler, "_run_in_background", return_value=True) as start:
                self.assertEqual(self.client.post("/scrape", headers=self.headers).status_code, 202)
                start.assert_called_once_with(trigger="manual")
            with patch.object(scheduler, "_run_in_background", return_value=False):
                self.assertEqual(self.client.post("/scrape", headers=self.headers).status_code, 409)

    def test_request_limit_and_privacy_headers(self):
        for _ in range(30):
            self.assertEqual(self.client.get("/status").status_code, 401)
        response = self.client.get("/status")
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.headers["Retry-After"], "60")
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertTrue(response.headers["X-Request-ID"])
        self.assertEqual(self.client.get("/").status_code, 200)

    def test_empty_secret_fails_closed(self):
        with patch.object(scheduler, "TRIGGER_SECRET", ""):
            self.assertEqual(self.client.get("/status", headers=self.headers).status_code, 401)


if __name__ == "__main__":
    unittest.main()
