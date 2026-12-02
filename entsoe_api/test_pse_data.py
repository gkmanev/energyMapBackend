import datetime as dt
from io import StringIO
from unittest.mock import patch

import requests
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase, override_settings

from entsoe_api import tasks
from entsoe_api.models import CountryGenerationByType
from entsoe_api.pse_data import PseClient, generation_records


def sample():
    return {
        "status": "0", "timestamp": 1796208705766,
        "data": {"podsumowanie": {
            "zapotrzebowanie": 26055, "generacja": 26338,
            "wiatrowe": 2593, "morskiewiatrowe": 550, "ladowewiatrowe": 2043,
            "cieplne": 16670, "wodne": 78, "PV": 6972, "inne": 0,
        }},
    }


class PseTests(SimpleTestCase):
    def test_source_categories_and_timestamp_without_double_counting(self):
        rows = generation_records(sample())
        self.assertEqual({r["psr_type"] for r in rows}, {"THER", "HYDR", "B16", "B20", "B18", "B19"})
        self.assertEqual(sum(r["generation_MW"] for r in rows), 26313)
        # Published total is intentionally excluded from the component rows.
        self.assertTrue(all(r["datetime_utc"] == dt.datetime(
            2026, 12, 2, 10, 51, 45, 766000, tzinfo=dt.timezone.utc,
        ) for r in rows))
        self.assertTrue(all(r["resolution"] == "snapshot" and r["country"] == "PL" for r in rows))

    def test_combined_wind_when_split_is_unavailable(self):
        payload = sample()
        del payload["data"]["podsumowanie"]["morskiewiatrowe"]
        rows = generation_records(payload)
        wind = [r for r in rows if r["psr_type"] in {"WIND", "B18", "B19"}]
        self.assertEqual([(r["psr_type"], r["generation_MW"]) for r in wind], [("WIND", 2593)])

    def test_decimal_comma_and_whitespace(self):
        payload = sample()
        payload["data"]["podsumowanie"]["PV"] = "1\u00a0234,5"
        self.assertEqual(next(r for r in generation_records(payload) if r["psr_type"] == "B16")["generation_MW"], 1234.5)

    def test_invalid_or_missing_generation_fails_snapshot(self):
        for value in (None, True, "NaN", "inf", -1, "invalid"):
            with self.subTest(value=value):
                payload = sample()
                payload["data"]["podsumowanie"]["cieplne"] = value
                with self.assertRaises(ValueError):
                    generation_records(payload)

    def test_missing_source_time_is_never_replaced_by_fetch_time(self):
        payload = sample()
        del payload["timestamp"]
        with self.assertRaises(ValueError):
            generation_records(payload)

    def test_failed_status_is_rejected(self):
        payload = sample()
        payload["status"] = "1"
        with self.assertRaises(ValueError):
            generation_records(payload)

    @patch("entsoe_api.pse_data.requests.Session")
    def test_client_uses_timeout_and_cache_buster(self, session_class):
        session = session_class.return_value
        session.get.return_value.json.return_value = sample()
        client = PseClient(timeout=7)
        self.assertEqual(len(client.live()), 6)
        session.get.return_value.raise_for_status.assert_called_once()
        self.assertEqual(session.get.call_args.kwargs["timeout"], 7)
        self.assertIn("_", session.get.call_args.kwargs["params"])
        client.close()
        session.close.assert_called_once()

    @patch("entsoe_api.management.commands.fetch_generation_pse_pl.PseClient")
    @patch("entsoe_api.helper.save_generation_df")
    def test_dry_run_fetches_without_database_write(self, save, client_class):
        client_class.return_value.live.return_value = generation_records(sample())
        call_command("fetch_generation_pse_pl", dry_run=True, stdout=StringIO())
        save.assert_not_called()
        client_class.return_value.close.assert_called_once()

    @patch("entsoe_api.management.commands.fetch_generation_pse_pl.PseClient")
    def test_failed_fetch_raises_and_closes_session(self, client_class):
        client_class.return_value.live.side_effect = requests.HTTPError("HTTP 503")
        with self.assertRaisesMessage(CommandError, "HTTP 503"):
            call_command("fetch_generation_pse_pl", stdout=StringIO())
        client_class.return_value.close.assert_called_once()

    @override_settings(ENTSOE_COUNTRY_TO_EICS={"PL": "pl-eic", "RO": "ro-eic"})
    def test_shared_import_excludes_poland_and_keeps_mapping(self):
        import pandas as pd
        from django.conf import settings
        with patch.dict("os.environ", {"ENTSOE_TOKEN": "test"}), patch(
            "entsoe_api.management.commands.fetch_generation.Command.fetch_country_with_retry",
            return_value=pd.DataFrame(),
        ) as fetch:
            call_command("fetch_generation", delay=0, stdout=StringIO())
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(fetch.call_args.kwargs["country"], "RO")
        self.assertEqual(settings.ENTSOE_COUNTRY_TO_EICS["PL"], "pl-eic")

    def test_explicit_poland_request_points_to_pse(self):
        with patch.dict("os.environ", {"ENTSOE_TOKEN": "test"}):
            with self.assertRaisesMessage(CommandError, "fetch_generation_pse_pl"):
                call_command("fetch_generation", country="PL", stdout=StringIO())

    def test_scheduled_task_calls_pse_command(self):
        from django.conf import settings
        with patch("entsoe_api.tasks.call_command") as command:
            tasks.fetch_generation_pse_pl_quarter_hourly_task.run()
        command.assert_called_once_with("fetch_generation_pse_pl")
        schedule = settings.CELERY_BEAT_SCHEDULE["fetch_generation_pse_pl_quarter_hourly"]
        self.assertEqual(schedule["schedule"].minute, {0, 15, 30, 45})


class PsePersistenceTests(TestCase):
    @patch("entsoe_api.management.commands.fetch_generation_pse_pl.PseClient")
    def test_repeated_source_timestamp_upserts_instead_of_duplicating(self, client_class):
        records = generation_records(sample())
        client_class.return_value.live.return_value = records
        call_command("fetch_generation_pse_pl", stdout=StringIO())
        records[2]["generation_MW"] = 7000
        call_command("fetch_generation_pse_pl", stdout=StringIO())
        self.assertEqual(CountryGenerationByType.objects.filter(country_id="PL").count(), 6)
        solar = CountryGenerationByType.objects.get(country_id="PL", psr_type="B16")
        self.assertEqual(float(solar.generation_mw), 7000)
        self.assertEqual(solar.datetime_utc, records[2]["datetime_utc"])
        self.assertEqual(solar.resolution, "snapshot")
