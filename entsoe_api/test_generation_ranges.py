import datetime as dt

from django.core.cache import cache
from django.test import TestCase

from .models import Country, CountryGenerationByType


class GenerationSnapshotRangeTests(TestCase):
    def setUp(self):
        cache.clear()
        Country.objects.create(iso_code="BG", name="Bulgaria")
        for timestamp, value in [
            ("2026-12-01T09:10:00+00:00", "100"),
            ("2026-12-02T09:22:58.345802+00:00", "1509.790"),
            ("2026-12-02T09:30:01+00:00", "1547.200"),
            ("2026-12-02T09:31:20+00:00", "1600"),
        ]:
            CountryGenerationByType.objects.create(
                country_id="BG", datetime_utc=dt.datetime.fromisoformat(timestamp),
                psr_type="B16", psr_name="Solar", generation_mw=value, resolution="snapshot",
            )

    def test_frontend_rolling_range_includes_current_hour_snapshots(self):
        for endpoint, country_param in [("range", "country"), ("bulk-range", "countries")]:
            with self.subTest(endpoint=endpoint):
                response = self.client.get(f"/api/generation/{endpoint}/", {
                    country_param: "BG", "psr": "B16",
                    "start": "2026-12-01T09:31:20.000Z", "end": "2026-12-02T09:31:20.000Z",
                })
                self.assertEqual(response.status_code, 200)
                body = response.json()
                data = body if endpoint == "range" else body["data"]["BG"]
                self.assertEqual(data["start_utc"], "2026-12-01T09:31:20Z")
                self.assertEqual(data["end_utc"], "2026-12-02T09:31:20Z")
                self.assertEqual([float(item["generation_mw"]) for item in data["items"]], [1509.79, 1547.2])

    def test_range_within_same_hour_is_valid_and_honors_fractional_boundary(self):
        response = self.client.get("/api/generation/range/", {
            "country": "BG", "start": "2026-12-02T09:22:58.345803Z",
            "end": "2026-12-02T09:30:02Z",
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual([float(item["generation_mw"]) for item in response.json()["items"]], [1547.2])

    def test_offset_range_preserves_observation_time_in_utc(self):
        response = self.client.get("/api/generation/range/", {
            "country": "BG", "start": "2026-12-02T11:20:00+02:00",
            "end": "2026-12-02T11:25:00+02:00",
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["end_utc"], "2026-12-02T09:25:00Z")
        self.assertEqual(float(response.json()["items"][0]["generation_mw"]), 1509.79)

    def test_daily_aggregation_uses_exact_requested_range(self):
        response = self.client.get("/api/generation/range/", {
            "country": "BG", "start": "2026-12-02T09:20:00Z",
            "end": "2026-12-02T09:31:20Z", "resolution": "d",
        })
        self.assertEqual(response.status_code, 200)
        self.assertAlmostEqual(float(response.json()["items"][0]["generation_mw"]), (1509.79 + 1547.2) / 2)
