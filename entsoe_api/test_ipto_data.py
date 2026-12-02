from datetime import date, datetime, timedelta, timezone
from io import StringIO
from unittest.mock import patch

import pandas as pd
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase

from entsoe_api.ipto_data import (
    COLUMNS, WIND_SOLAR, fetch_hybrid_generation, generation_records,
    save_hybrid_generation,
)
from entsoe_api.models import Country, CountryGenerationByType


def ipto_row(hour=1, **values):
    row = {"Hour": hour, "Lignite": 300, "Gas": 2200, "Hydro": 400,
           "RES total": 3500, "RES (transmission)": 3000,
           "RES (distribution)": 500, "Storage": -100,
           "Pumping": -200, "Net imports": -1000, "Load": 5000}
    return {**row, **values}


class IptoNormalizationTests(SimpleTestCase):
    def test_hour_twelve_is_eleven_to_noon_and_no_combined_res_is_saved(self):
        records = generation_records(date(2026, 12, 2), [ipto_row(12)])
        self.assertEqual({r["datetime_utc"] for r in records},
                         {datetime(2026, 12, 2, 9, tzinfo=timezone.utc)})
        self.assertEqual({r["psr_type"]: r["generation_MW"] for r in records},
                         {"B02": 300, "B04": 2200, "HYDR": 400, "B98": 0, "B99": -100})

    def test_dst_days_have_distinct_utc_hours_and_correct_local_midnight(self):
        for day, count, first in [
            (date(2026, 3, 29), 23, datetime(2026, 3, 28, 22, tzinfo=timezone.utc)),
            (date(2026, 10, 25), 25, datetime(2026, 10, 24, 21, tzinfo=timezone.utc)),
        ]:
            with self.subTest(day=day):
                records = generation_records(day, [ipto_row(h) for h in range(1, count + 1)])
                stamps = sorted({r["datetime_utc"] for r in records})
                self.assertEqual(stamps, [first + timedelta(hours=h) for h in range(count)])

    def test_future_placeholders_are_skipped_but_real_zero_generation_is_kept(self):
        records = generation_records(date(2026, 12, 2), [
            ipto_row(1, Lignite=0), ipto_row(2, Load=0, **{"RES total": None}),
        ])
        self.assertEqual(len(records), 5)
        self.assertEqual(records[0]["generation_MW"], 0)

    def test_invalid_generation_aborts_instead_of_erasing_existing_data(self):
        for value in (None, float("nan"), float("inf"), -1):
            with self.subTest(value=value), self.assertRaises(CommandError):
                generation_records(date(2026, 12, 2), [ipto_row(Gas=value)])

    def test_entsoe_only_contributes_wind_and_solar_with_utc_timestamps(self):
        start = datetime(2026, 12, 2, tzinfo=timezone.utc)
        ipto = pd.DataFrame(generation_records(date(2026, 12, 2), [ipto_row(3)]))
        renewables = pd.DataFrame([
            {"country": "GR", "datetime_utc": datetime(2026, 12, 2),
             "psr_type": code, "psr_name": code, "generation_MW": value, "resolution": "PT15M"}
            for code, value in [("B16", 100), ("B19", 200), ("B18", 0), ("B02", 999)]
        ])
        with patch("entsoe_api.ipto_data.fetch_ipto_generation", return_value=ipto), patch(
            "entsoe_api.ipto_data.EntsoeGenerationByType.query_all_countries", return_value=renewables,
        ):
            df = fetch_hybrid_generation("token", "gr-eic", start, start + timedelta(days=1))
        self.assertEqual(df.loc[df["psr_type"] == "B02", "generation_MW"].tolist(), [300])
        self.assertEqual(set(df["psr_type"]) & WIND_SOLAR, WIND_SOLAR)
        self.assertEqual(str(df["datetime_utc"].dt.tz), "UTC")

    def test_solar_filter_does_not_fetch_ipto(self):
        from entsoe_api.ipto_data import fetch_ipto_generation
        start = datetime(2026, 12, 2, tzinfo=timezone.utc)
        with patch("entsoe_api.management.commands.fetch_generation_gr.fetch") as fetch:
            self.assertTrue(fetch_ipto_generation(start, start + timedelta(days=1), psr_type="B16").empty)
        fetch.assert_not_called()

    def test_existing_generation_command_routes_gr_through_hybrid_fetch(self):
        from entsoe_api.management.commands.fetch_generation import Command
        start = datetime(2026, 12, 2, tzinfo=timezone.utc)
        with patch("entsoe_api.management.commands.fetch_generation.fetch_hybrid_generation",
                   return_value=pd.DataFrame()) as fetch:
            Command().fetch_country_with_retry("GR", "gr-eic", "token", start,
                                              start + timedelta(days=1), None, True, 1)
        fetch.assert_called_once_with("token", "gr-eic", start, start + timedelta(days=1),
                                      psr_type=None, aggregate=True)

    def test_diagnostic_dry_run_never_saves(self):
        output = StringIO()
        with patch("entsoe_api.management.commands.fetch_generation_gr.fetch", return_value=[ipto_row(12)]), patch(
            "entsoe_api.ipto_data.save_hybrid_generation",
        ) as save:
            call_command("fetch_generation_gr", "2026-12-02", dry_run=True, stdout=output)
        save.assert_not_called()
        self.assertIn("2026-12-02 09:00:00+00:00", output.getvalue())
        self.assertIn("Dry run: 5 rows", output.getvalue())

    def test_scheduled_generation_entrypoint_uses_atomic_gr_replacement(self):
        frame = pd.DataFrame(generation_records(date(2026, 12, 2), [ipto_row(3)]))
        with patch.dict("os.environ", {"ENTSOE_TOKEN": "token"}), patch(
            "entsoe_api.management.commands.fetch_generation.fetch_hybrid_generation", return_value=frame,
        ), patch("entsoe_api.management.commands.fetch_generation.save_hybrid_generation",
                 return_value=len(frame)) as save, patch(
            "entsoe_api.management.commands.fetch_generation.save_generation_df",
        ) as standard_save:
            call_command("fetch_generation", country="GR", start="2026-12-02T00:00:00Z",
                         end="2026-12-03T00:00:00Z", stdout=StringIO())
        save.assert_called_once()
        self.assertIsNone(save.call_args.kwargs["psr_type"])
        standard_save.assert_not_called()


class IptoStorageTests(TestCase):
    def setUp(self):
        self.gr = Country.objects.create(iso_code="GR")
        self.start = datetime(2026, 12, 2, tzinfo=timezone.utc)

    def add(self, code, minutes=0, country=None):
        return CountryGenerationByType.objects.create(
            country=country or self.gr, datetime_utc=self.start + timedelta(minutes=minutes),
            psr_type=code, generation_mw=999, resolution="PT15M",
        )

    def frame(self):
        return pd.DataFrame(generation_records(date(2026, 12, 2), [ipto_row(3)]), columns=COLUMNS)

    def test_replacement_is_idempotent_preserves_wind_solar_and_unpublished_hours(self):
        for code in ("B02", "B04", "B10", "B11", "B12", "B01"):
            for minute in (0, 15, 30, 45):
                self.add(code, minute)
        preserved = [self.add(code, 15).pk for code in WIND_SOLAR]
        preserved += [self.add("B02", 60).pk, self.add("B02", -15).pk]
        preserved += [self.add("B02", country=Country.objects.create(iso_code="RO")).pk]
        for _ in range(2):
            self.assertEqual(save_hybrid_generation(self.frame()), 5)
            self.assertEqual(CountryGenerationByType.objects.filter(pk__in=preserved).count(), len(preserved))
            imported = CountryGenerationByType.objects.filter(country=self.gr, datetime_utc=self.start)
            self.assertEqual(set(imported.values_list("psr_type", flat=True)), {"B02", "B04", "HYDR", "B98", "B99"})
        self.assertEqual(CountryGenerationByType.objects.count(), len(preserved) + 5)

    def test_failed_write_rolls_back_replacement(self):
        old = self.add("B02", 15)
        with patch("entsoe_api.helper.save_generation_df", side_effect=RuntimeError("write failed")):
            with self.assertRaises(RuntimeError):
                save_hybrid_generation(self.frame())
        self.assertTrue(CountryGenerationByType.objects.filter(pk=old.pk).exists())

    def test_filtered_update_preserves_other_ipto_categories(self):
        old_gas = self.add("B04", 15)
        self.add("B02", 15)
        frame = self.frame().query("psr_type == 'B02'")
        save_hybrid_generation(frame, psr_type="B02")
        self.assertTrue(CountryGenerationByType.objects.filter(pk=old_gas.pk).exists())
        self.assertEqual(CountryGenerationByType.objects.filter(country=self.gr, psr_type="B02").count(), 1)

    def test_storage_sign_change_clears_previous_charging_value(self):
        save_hybrid_generation(self.frame())
        updated = pd.DataFrame(generation_records(date(2026, 12, 2), [ipto_row(3, Storage=200)]))
        save_hybrid_generation(updated)
        self.assertEqual(CountryGenerationByType.objects.get(country=self.gr, psr_type="B98").generation_mw, 200)
        self.assertEqual(CountryGenerationByType.objects.get(country=self.gr, psr_type="B99").generation_mw, 0)
