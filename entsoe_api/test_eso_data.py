import datetime as dt
from io import StringIO
from unittest.mock import Mock, patch

import requests
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase

from .eso_data import EsoClient, GENERATION_TYPES, LIVE, PAGE, generation_records
from .models import CountryGenerationByType


NOW = dt.datetime(2026, 12, 2, 8, 21, 33, tzinfo=dt.timezone.utc)


def sample():
    return [[label + " 12,50%", "10,25"] for label in GENERATION_TYPES] + [
        ["Товар на РБ", 5000], ["Помпи", 150],
    ]


def response(status=200, payload=None):
    result = Mock(status_code=status)
    result.json.return_value = payload
    if status >= 400:
        result.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status}")
    return result


class EsoDataTests(SimpleTestCase):
    def test_snapshot_preserves_types_and_excludes_load_and_pumps(self):
        rows = generation_records(sample(), NOW)
        self.assertEqual(len(rows), 11)
        by_type = {row["psr_type"]: row for row in rows}
        self.assertEqual(set(by_type), {
            "B14", "TCON", "TCHP", "TIND", "B12", "B11", "B19", "B16", "B01", "B98", "B99",
        })
        self.assertEqual(by_type["B99"]["psr_name"], "BESS Charging")
        self.assertEqual(by_type["B98"]["psr_name"], "BESS Discharging")
        for row in rows:
            self.assertEqual(row["generation_mw"], 10.25)
            self.assertEqual(row["datetime_utc"], NOW)
            self.assertEqual(row["resolution"], "snapshot")

    def test_rejects_bad_data_instead_of_writing_partial_or_invalid_totals(self):
        for payload in (
            [], {}, [["Unknown", 10]], [["АЕЦ", "nan"]], [["АЕЦ", "inf"]],
            [["АЕЦ", True]], [["АЕЦ", 10], ["АЕЦ", 20]], [["АЕЦ"]],
            [["Товар на РБ", 100]],
        ):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                generation_records(payload, NOW)

    def test_zero_is_valid_and_missing_types_are_not_invented(self):
        rows = generation_records([["ФЕЦ 0.00%", 0]], NOW)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["generation_mw"], 0)
        self.assertEqual(rows[0]["psr_type"], "B16")

    @patch("entsoe_api.eso_data.requests.Session")
    def test_client_opens_session_and_recovers_once_after_expiry(self, session_class):
        session = session_class.return_value
        session.get.side_effect = [
            response(), response(204), response(403),
            response(), response(204), response(payload=[["ФЕЦ", 0]]),
        ]
        client = EsoClient(timeout=7)
        self.assertEqual(client.live()[0]["psr_type"], "B16")
        self.assertEqual(session.get.call_count, 6)
        calls = session.get.call_args_list
        self.assertEqual(calls[0].args, (PAGE,))
        self.assertIn(f"{LIVE}&start_live_session=1&_", calls[1].args[0])
        self.assertEqual(calls[0].kwargs["headers"]["Sec-Fetch-Mode"], "navigate")
        self.assertIsNone(calls[0].kwargs["headers"]["X-Requested-With"])
        self.assertEqual(session.headers.update.call_args.args[0]["Origin"], "https://www.eso.bg")
        self.assertEqual(calls[2].kwargs["timeout"], 7)
        client.close()
        session.close.assert_called_once()

    @patch("entsoe_api.eso_data.requests.Session")
    def test_failed_handshake_stops_before_reading_data(self, session_class):
        session_class.return_value.get.side_effect = [response(), response(403)]
        with self.assertRaises(requests.HTTPError):
            EsoClient().live()
        self.assertEqual(session_class.return_value.get.call_count, 2)

    @patch("entsoe_api.management.commands.fetch_generation_eso_bg.EsoClient")
    @patch("entsoe_api.helper.save_generation_df")
    def test_command_defaults_to_direct_eso(self, save, client_class):
        client_class.return_value.live.return_value = generation_records(sample(), NOW)
        with patch.dict("os.environ", {}, clear=True):
            call_command("fetch_generation_eso_bg", dry_run=True, stdout=StringIO())
        client_class.return_value.live.assert_called_once()
        save.assert_not_called()

    @patch("entsoe_api.management.commands.fetch_generation_eso_bg.EsoClient")
    @patch("entsoe_api.helper.save_generation_df")
    def test_command_dry_run_never_writes(self, save, client_class):
        client_class.return_value.live.return_value = generation_records(sample(), NOW)
        output = StringIO()
        call_command("fetch_generation_eso_bg", source="eso", dry_run=True, stdout=output)
        save.assert_not_called()
        client_class.return_value.close.assert_called_once()
        self.assertIn("Normalized 11 records", output.getvalue())

    @patch("entsoe_api.management.commands.fetch_generation_eso_bg.EsoClient")
    @patch("entsoe_api.helper.save_generation_df")
    def test_failed_live_fetch_is_command_error_and_closes_session(self, save, client_class):
        client_class.return_value.live.side_effect = requests.HTTPError("HTTP 403")
        with self.assertRaisesMessage(CommandError, "HTTP 403"):
            call_command("fetch_generation_eso_bg", source="eso", stdout=StringIO())
        save.assert_not_called()
        client_class.return_value.close.assert_called_once()


class EsoPersistenceTests(TestCase):
    @patch("entsoe_api.management.commands.fetch_generation_eso_bg.EsoClient")
    def test_snapshot_upserts_existing_rows_and_keeps_source_categories(self, client_class):
        client_class.return_value.live.return_value = generation_records(sample(), NOW)
        for _ in range(2):
            call_command("fetch_generation_eso_bg", source="eso", stdout=StringIO())
        self.assertEqual(CountryGenerationByType.objects.count(), 11)
        solar = CountryGenerationByType.objects.get(country_id="BG", psr_type="B16")
        self.assertEqual(solar.datetime_utc, NOW)
        self.assertEqual(float(solar.generation_mw), 10.25)
        self.assertEqual(solar.resolution, "snapshot")
