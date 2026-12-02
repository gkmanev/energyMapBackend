"""Persist a current Polish generation snapshot directly from PSE."""

import json

import pandas as pd
import requests
from django.core.management.base import BaseCommand, CommandError

from entsoe_api.pse_data import PseClient


class Command(BaseCommand):
    help = ("Fetch PL actual generation from PSE's live map feed. "
            "Uses the source UTC timestamp; cannot backfill history. "
            "THER/HYDR/WIND represent combined source categories.")

    def add_arguments(self, parser):
        parser.add_argument("--timeout", type=int, default=30)
        parser.add_argument("--dry-run", action="store_true", help="Fetch without writing to the database.")
        parser.add_argument("--output", help="Optional normalized JSON output path.")

    def handle(self, *args, **options):
        from entsoe_api.helper import save_generation_df

        if options["timeout"] <= 0:
            raise CommandError("--timeout must be > 0.")
        client = PseClient(timeout=options["timeout"])
        try:
            records = client.live()
        except (requests.RequestException, ValueError, TypeError, OverflowError, OSError) as exc:
            raise CommandError(f"Failed to fetch PSE PL generation: {exc}") from exc
        finally:
            client.close()
        written = 0 if options["dry_run"] else save_generation_df(pd.DataFrame.from_records(records))
        if options.get("output"):
            with open(options["output"], "w", encoding="utf-8") as handle:
                json.dump(records, handle, ensure_ascii=False, indent=2, default=str)
        self.stdout.write(self.style.SUCCESS(
            f"PSE PL: normalized {len(records)} records at {records[0]['datetime_utc']}, "
            f"saved {written} rows." + (" Dry run; database write skipped." if options["dry_run"] else "")
        ))
