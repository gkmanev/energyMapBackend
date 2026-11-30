import datetime as dt
from decimal import Decimal
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd
from django.core.management import call_command
from django.core.cache import cache
from django.test import SimpleTestCase, TestCase

from . import tasks
from .gb_data import (generation_records, price_records, forecast_records, NesoClient,
                       GENERATION_TYPES, PRICES, WIND_NAME)
from .helper import save_country_prices_df
from .management.commands.fetch_gb_data import save_generation, save_forecasts
from .models import Country, CountryGenerationByType, CountryPricePoint, CountryGenerationForecastByType, CountryResGenerationByType
from .tools import _exec_get_prices
from .views import _build_price_chart_panel, CHART_GENERATION_SERIES


def generation_sample():
    return {**{key: "10.0" for key in GENERATION_TYPES}, "DATETIME": "2026-11-29T00:00:00",
            "WIND": "100", "WIND_EMB": "20", "IMPORTS": "9999", "GENERATION": "19999"}


class GbSourceTests(SimpleTestCase):
    def test_prices_keep_gbp_and_gmt_without_summer_dst_shift(self):
        rows = price_records([{"Date": "2026-09-01", "Delivery Period": "23:00 - 00:00", "Price": "-5.25"}])
        self.assertEqual(rows[0]["datetime_utc"], dt.datetime(2026, 9, 1, 23, tzinfo=dt.timezone.utc))
        self.assertEqual(rows[0]["currency"], "GBP")
        self.assertEqual(rows[0]["price"], Decimal("-5.25"))
        with self.assertRaisesMessage(ValueError, "hourly"):
            price_records([{"Date": "2026-09-01", "Delivery Period": "00:00 - 00:30", "Price": 5}])

    def test_generation_excludes_imports_totals_and_preserves_combined_wind(self):
        rows = generation_records([generation_sample()])
        self.assertEqual(len(rows), 9)
        wind = next(row for row in rows if row["psr_type"] == "WIND")
        self.assertEqual(wind["generation_MW"], 120)
        self.assertEqual(wind["psr_name"], WIND_NAME)
        self.assertFalse(any(row["psr_type"] in ("B18", "B19") for row in rows))
        self.assertEqual(sum(row["generation_MW"] for row in rows), 200)
        self.assertIn("WIND", CHART_GENERATION_SERIES["wind"]["psr_types"])

    def test_missing_wind_component_does_not_create_a_partial_total(self):
        rows = generation_records([{**generation_sample(), "WIND_EMB": None}])
        self.assertFalse(any(row["psr_type"] == "WIND" for row in rows))

    def test_forecasts_add_metered_and_embedded_wind_at_same_utc_timestamp(self):
        wind = [{"Datetime_GMT": "2026-12-01T00:00:00", "Incentive_forecast": 100}]
        embedded = [{"DATE_GMT": "2026-12-01T00:00:00", "TIME_GMT": "00:00",
                     "EMBEDDED_WIND_FORECAST": 20, "EMBEDDED_SOLAR_FORECAST": 0}]
        rows = forecast_records(wind, embedded)
        self.assertEqual({r["psr_type"]: r["forecast_MW"] for r in rows}, {"WIND": 120, "B16": 0})

    def test_neso_errors_are_not_silently_treated_as_no_data(self):
        client = NesoClient()
        client.session = Mock()
        client.session.get.return_value.json.return_value = {"success": False, "error": "invalid query"}
        with self.assertRaisesMessage(ValueError, "invalid query"):
            list(client.dated_records(PRICES, "Date", dt.date(2026, 11, 29), dt.date(2026, 11, 30)))

    def test_scheduled_refresh_cleans_lock_up_after_failure(self):
        with patch("entsoe_api.tasks._flow_redis") as connect, patch("entsoe_api.tasks.call_command", side_effect=RuntimeError("source failure")):
            with self.assertRaises(RuntimeError):
                tasks.fetch_gb_data_task.run()
            connect.return_value.lock.return_value.release.assert_called_once()
            connect.return_value.close.assert_called_once()

    @patch("entsoe_api.management.commands.fetch_gb_data.NesoClient")
    def test_dry_run_never_saves(self, client):
        client.return_value.dated_records.return_value = []
        client.return_value.current_records.return_value = []
        with patch("entsoe_api.management.commands.fetch_gb_data.save_generation") as save:
            call_command("fetch_gb_data", start="2026-11-29", end="2026-11-30", dry_run=True, stdout=StringIO())
            save.assert_not_called()


class GbStorageTests(TestCase):
    def setUp(self):
        cache.clear()
        Country.objects.create(iso_code="GB", name="Great Britain")
        self.start = dt.datetime(2026, 11, 29, tzinfo=dt.timezone.utc)
        self.query = SimpleNamespace(countries=["GB"], country="GB", start_utc=self.start,
                                     end_utc=self.start + dt.timedelta(days=1), resolution="h", chart_type="line")

    def test_generation_import_updates_without_duplicate_rows(self):
        records = generation_records([generation_sample()])
        save_generation(records)
        records[0]["generation_MW"] = Decimal(15)
        save_generation(records)
        self.assertEqual(CountryGenerationByType.objects.count(), 9)
        self.assertEqual(CountryGenerationByType.objects.get(psr_type=records[0]["psr_type"]).generation_mw, 15)

    def test_forecasts_are_available_to_both_existing_forecast_endpoints(self):
        records = [{"datetime_utc": self.start, "psr_type": "WIND", "psr_name": WIND_NAME,
                    "forecast_MW": Decimal(120), "resolution": "PT30M"}]
        save_forecasts(records)
        save_forecasts(records)
        self.assertEqual(CountryGenerationForecastByType.objects.count(), 1)
        self.assertEqual(CountryResGenerationByType.objects.count(), 1)

    def test_price_api_chart_and_agent_keep_gbp_units(self):
        rows = price_records([{"Date": "2026-11-29", "Delivery Period": "00:00 - 01:00", "Price": "70"}])
        save_country_prices_df(pd.DataFrame(rows))
        save_country_prices_df(pd.DataFrame(rows))
        self.assertEqual(CountryPricePoint.objects.count(), 1)
        panel = _build_price_chart_panel(self.query)
        self.assertEqual(panel["unit"], "GBP/MWh")
        self.assertEqual(panel["series"][0]["unit"], "GBP/MWh")
        tool = _exec_get_prices({"countries": ["GB"], "start_utc": self.start.isoformat(),
                                 "end_utc": self.query.end_utc.isoformat()}, {})
        self.assertEqual(tool["unit"], "GBP/MWh")
        self.assertEqual(tool["rows"][0]["price_gbp_mwh"], 70)
        self.assertNotIn("price_eur_mwh", tool["rows"][0])
        api = self.client.get("/api/prices/range/", {"country": "GB", "start": self.start.isoformat(), "end": self.query.end_utc.isoformat()})
        self.assertEqual(api.status_code, 200)
        self.assertEqual(api.json()["items"][0]["currency"], "GBP")
