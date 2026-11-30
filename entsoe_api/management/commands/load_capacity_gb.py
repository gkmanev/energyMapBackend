"""Load the user-supplied UK capacity estimates under the existing GB code.

These are manually maintained estimates, not an ENTSO-E A68 publication.
Ranges use their midpoints; the combined renewables category is kept intact
because no breakdown was supplied. The snapshot defaults to 2026 and is not
automatically rolled forward. Re-running upserts (country, psr_type, year).

    python manage.py load_capacity_gb --dry-run
    python manage.py load_capacity_gb --year 2026
"""

import pandas as pd
from django.core.management.base import BaseCommand, CommandError

from entsoe_api.helper import save_capacity_df


# User-supplied UK estimates in MW; total 112,400 MW.
# BESS is a local technology code, separate from B10 pumped hydro and B99 charging.
CAPACITY_MW = {
    "B04": 31_500,  # Gas: midpoint of 31-32 GW, including CCGT, OCGT and engines.
    "B16": 22_000,
    "B19": 16_500,
    "B18": 16_500,
    "BESS": 7_500,
    "B14": 5_900,
    "B20": 9_500,  # Midpoint of 9-10 GW; excludes separately listed pumped storage.
    "B10": 3_000,
}

CAPACITY_NAMES = {
    "B04": "Gas (CCGT, OCGT, engines)",
    "B16": "Solar PV",
    "B19": "Wind Onshore",
    "B18": "Wind Offshore",
    "BESS": "Battery storage (grid-scale)",
    "B14": "Nuclear",
    "B20": "Bioenergy, waste, hydro, other renewables",
    "B10": "Hydro Pumped Storage",
}


def capacity_frame(year):
    return pd.DataFrame([
        {
            "country": "GB",
            "psr_type": psr,
            "psr_name": CAPACITY_NAMES[psr],
            "installed_capacity_MW": float(mw),
            "year": year,
        }
        for psr, mw in CAPACITY_MW.items()
    ])


class Command(BaseCommand):
    help = "Load hand-maintained UK installed capacity estimates under GB."

    def add_arguments(self, parser):
        parser.add_argument("--year", type=int, default=2026, help="Snapshot year (default: 2026).")
        parser.add_argument("--dry-run", action="store_true", help="Show rows without writing to the database.")

    def handle(self, *args, **options):
        year = options["year"]
        if not 1 <= year <= 9999:
            raise CommandError("--year must be between 1 and 9999.")
        df = capacity_frame(year)
        self.stdout.write(df.to_string(index=False))
        self.stdout.write(f"Total: {df['installed_capacity_MW'].sum():,.0f} MW")
        if options["dry_run"]:
            self.stdout.write(f"Dry-run: {len(df)} rows would be saved (GB, {year}).")
            return
        written = save_capacity_df(df)
        self.stdout.write(self.style.SUCCESS(f"Saved {written} capacity rows (GB, {year})."))
