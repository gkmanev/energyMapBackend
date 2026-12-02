"""Display hourly Greek generation from the IPTO (ADMIE) Energy Balance feed."""

from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from django.core.management.base import BaseCommand, CommandError


URL = "https://www.admie.gr/production_fuel_hourly"
FIELDS = {
    "TOTAL LIGNITE": "Lignite",
    "TOTAL GAS": "Gas",
    "TOTAL HYDRO": "Hydro",
    "RES_PROD": "RES total",
    "RES_SYSTEM": "RES (transmission)",
    "RES_NETWORK": "RES (distribution)",
    "STORAGE": "Storage",
    "ΣΥΝΟΛΙΚΗ ΑΝΤΛΗΣΗ": "Pumping",
    "INTER_BALANCE": "Net imports",
    "TOTAL_LOAD": "Load",
}


def fetch(day, timeout=30):
    """Fetch one local day's values, preserving IPTO's hour labels and units."""
    try:
        response = requests.get(
            URL,
            params={"date_from": day.strftime("%Y%m%d")},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=timeout,
        )
        response.raise_for_status()
    except requests.RequestException as exc:
        raise CommandError(f"Failed to fetch IPTO generation: {exc}") from exc

    try:
        payload = response.json()
    except ValueError as exc:
        raise CommandError("IPTO did not return valid JSON.") from exc
    if not isinstance(payload, list):
        raise CommandError("Unexpected IPTO response: expected a list of hourly records.")

    rows = []
    for index, item in enumerate(payload, start=1):
        if (
            not isinstance(item, dict)
            or "hour" not in item
            or not isinstance(item.get("data"), dict)
        ):
            raise CommandError(f"Invalid IPTO record {index}: expected 'hour' and a 'data' object.")
        row = {"Hour": item["hour"]}
        row.update({name: item["data"].get(key) for key, name in FIELDS.items()})
        rows.append(row)
    return rows


class Command(BaseCommand):
    help = (
        "Display Greece's hourly generation from IPTO (ADMIE), in MWh per hour. "
        "Defaults to today in Europe/Athens. Prints results; --save stores IPTO "
        "categories other than wind/solar while retaining existing ENTSO-E wind and solar."
    )

    def add_arguments(self, parser):
        parser.add_argument("date", nargs="?", help="Greek-local date YYYY-MM-DD (default: today).")
        parser.add_argument("--timeout", type=int, default=30, help="HTTP timeout in seconds (default: 30).")
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--save", action="store_true", help="Save published IPTO generation (excluding combined RES) to the database.")
        mode.add_argument("--dry-run", action="store_true", help="Preview normalized UTC records without database writes.")

    def handle(self, *args, **options):
        if options["timeout"] <= 0:
            raise CommandError("--timeout must be greater than zero.")
        today = datetime.now(ZoneInfo("Europe/Athens")).date()
        if options["date"]:
            try:
                day = datetime.strptime(options["date"], "%Y-%m-%d").date()
            except ValueError as exc:
                raise CommandError("Invalid date. Use YYYY-MM-DD.") from exc
        else:
            day = today

        rows = fetch(day, timeout=options["timeout"])
        if not rows:
            raise CommandError(f"No IPTO generation data for {day}.")

        self.stdout.write(f"IPTO generation per technology, {day} (MWh/h)")
        if day == today:
            self.stdout.write("Current-day data is non-certified (provisional).")
        self.stdout.write("Net imports: negative values mean net exports.\n")
        columns = list(rows[0])
        self.stdout.write("".join(f"{column:>20}" for column in columns))
        for row in rows:
            self.stdout.write("".join(
                f"{'' if row[column] is None else str(row[column]):>20}"
                for column in columns
            ))

        # IPTO includes future hours with zero load and empty RES values.
        latest = next(
            (row for row in reversed(rows) if row["Load"] not in (None, "", 0, "0")),
            None,
        )
        if latest is None:
            self.stdout.write("\nNo populated hours returned by IPTO.")
            return
        self.stdout.write(f"\nLatest hour ({latest['Hour']}):")
        for column in columns[1:]:
            value = "" if latest[column] is None else latest[column]
            self.stdout.write(f"  {column:<20} {value}")

        if options["save"] or options["dry_run"]:
            import pandas as pd
            from entsoe_api.ipto_data import COLUMNS, generation_records, save_hybrid_generation

            df = pd.DataFrame(generation_records(day, rows), columns=COLUMNS)
            if df.empty:
                self.stdout.write("No published IPTO generation to save.")
                return
            self.stdout.write("\nIPTO generation excluding combined RES (UTC interval starts):")
            self.stdout.write(df.to_string(index=False))
            if options["save"]:
                written = save_hybrid_generation(df)
                self.stdout.write(self.style.SUCCESS(f"Saved {written} IPTO generation rows for GR."))
            else:
                self.stdout.write(f"Dry run: {len(df)} rows; no database writes.")
