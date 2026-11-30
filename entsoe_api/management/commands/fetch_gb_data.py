"""Import GB N2EX auction prices, generation and renewable forecasts from NESO."""
import datetime as dt

import pandas as pd
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from entsoe_api.gb_data import (NesoClient, PRICES, GENERATION, WIND_FORECAST, EMBEDDED_FORECAST,
                                price_records, generation_records, forecast_records)
from entsoe_api.helper import save_country_prices_df
from entsoe_api.models import Country, CountryGenerationByType, CountryGenerationForecastByType, CountryResGenerationByType


def save_generation(records):
    if not records:
        return 0
    with transaction.atomic():
        country, _ = Country.objects.get_or_create(pk="GB", defaults={"name": "Great Britain"})
        objects = [CountryGenerationByType(country=country, datetime_utc=r["datetime_utc"],
                   psr_type=r["psr_type"], psr_name=r["psr_name"], generation_mw=r["generation_MW"],
                   resolution=r["resolution"]) for r in records]
        CountryGenerationByType.objects.bulk_create(objects, update_conflicts=True,
            unique_fields=["country", "psr_type", "datetime_utc"],
            update_fields=["psr_name", "generation_mw", "resolution"], batch_size=500)
    return len(objects)


def save_forecasts(records):
    if not records:
        return 0
    with transaction.atomic():
        country, _ = Country.objects.get_or_create(pk="GB", defaults={"name": "Great Britain"})
        unique = ["country", "psr_type", "datetime_utc"]
        common = [{"country": country, "datetime_utc": r["datetime_utc"], "psr_type": r["psr_type"],
                   "psr_name": r["psr_name"], "resolution": r["resolution"]} for r in records]
        CountryGenerationForecastByType.objects.bulk_create(
            [CountryGenerationForecastByType(**fields, forecast_mw=r["forecast_MW"]) for fields, r in zip(common, records)],
            update_conflicts=True, unique_fields=unique, update_fields=["psr_name", "forecast_mw", "resolution"], batch_size=500)
        CountryResGenerationByType.objects.bulk_create(
            [CountryResGenerationByType(**fields, generation_mw=r["forecast_MW"], unit="MW") for fields, r in zip(common, records)],
            update_conflicts=True, unique_fields=unique, update_fields=["psr_name", "generation_mw", "resolution", "unit"], batch_size=500)
    return len(records)


class Command(BaseCommand):
    help = "Import Great Britain NESO generation, N2EX day-ahead prices (GBP/MWh) and renewable forecasts."

    def add_arguments(self, parser):
        parser.add_argument("--start", help="First UTC date, inclusive (YYYY-MM-DD). Defaults to two days ago.")
        parser.add_argument("--end", help="Last UTC date, inclusive. Defaults to tomorrow, to capture day-ahead prices.")
        parser.add_argument("--datasets", default="prices,generation,forecasts", help="Comma-separated prices,generation,forecasts.")
        parser.add_argument("--dry-run", action="store_true")
        parser.add_argument("--timeout", type=int, default=45)

    def handle(self, *args, **options):
        today = dt.datetime.now(dt.timezone.utc).date()
        try:
            start = dt.date.fromisoformat(options["start"]) if options["start"] else today - dt.timedelta(days=2)
            end = dt.date.fromisoformat(options["end"]) if options["end"] else today + dt.timedelta(days=1)
        except ValueError as exc:
            raise CommandError("--start and --end must be YYYY-MM-DD.") from exc
        datasets = set(options["datasets"].split(","))
        if start > end or not datasets or datasets - {"prices", "generation", "forecasts"} or options["timeout"] <= 0:
            raise CommandError("Invalid dates, datasets or timeout.")
        client = NesoClient(timeout=options["timeout"])
        try:
            chunk = start
            while chunk <= end:
                stop = min(end + dt.timedelta(days=1), chunk + dt.timedelta(days=28))
                for dataset, resource, field, convert, save in [
                    ("prices", PRICES, "Date", price_records, lambda records: save_country_prices_df(pd.DataFrame(records))),
                    ("generation", GENERATION, "DATETIME", generation_records, save_generation),
                ]:
                    if dataset not in datasets:
                        continue
                    records = convert(client.dated_records(resource, field, chunk, stop))
                    count = len(records) if options["dry_run"] else save(records)
                    self.stdout.write(f"GB {dataset}: {'would save' if options['dry_run'] else 'saved'} {count} records for {chunk} to {stop} (exclusive)")
                chunk = stop
            if "forecasts" in datasets:
                records = forecast_records(list(client.current_records(WIND_FORECAST)), list(client.current_records(EMBEDDED_FORECAST)))
                count = len(records) if options["dry_run"] else save_forecasts(records)
                self.stdout.write(f"GB current renewable forecasts: {'would save' if options['dry_run'] else 'saved'} {count} records")
        except Exception as exc:
            raise CommandError(f"GB import failed: {exc}") from exc
        finally:
            client.close()
