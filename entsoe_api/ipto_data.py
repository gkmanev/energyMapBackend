"""IPTO hourly generation used alongside ENTSO-E wind and solar for Greece."""
from datetime import datetime, time, timedelta, timezone
import math
from zoneinfo import ZoneInfo

import pandas as pd
from django.core.management.base import CommandError
from django.db import transaction

from entsoe_api.entsoe_data import EntsoeGenerationByType, PSRTYPE_MAPPINGS


ATHENS = ZoneInfo("Europe/Athens")
WIND_SOLAR = frozenset({"B16", "B18", "B19"})
# IPTO does not distinguish reservoir, river and pumped hydro generation.
IPTO_TYPES = {"Lignite": "B02", "Gas": "B04", "Hydro": "HYDR"}
IPTO_CODES = frozenset({*IPTO_TYPES.values(), "B98", "B99"})
COLUMNS = ["country", "datetime_utc", "psr_type", "psr_name", "generation_MW", "resolution"]


def generation_records(day, rows):
    """Map sequential local-day hours to UTC interval starts, including 23/25h days.

    MWh over a one-hour interval is numerically equal to its mean MW. RES total
    overlaps ENTSO-E wind/solar; load, imports and pumping are not generation.
    """
    start = datetime.combine(day, time(), ATHENS).astimezone(timezone.utc)
    end = datetime.combine(day + timedelta(days=1), time(), ATHENS).astimezone(timezone.utc)
    hours = int((end - start).total_seconds() // 3600)
    records, seen = [], set()
    for row in rows:
        try:
            hour = int(row["Hour"])
            if str(hour) != str(row["Hour"]) or not 1 <= hour <= hours or hour in seen:
                raise ValueError("invalid or duplicate hour")
            seen.add(hour)
            load = row["Load"]
            # IPTO preallocates all remaining hours with zero load.
            if load in (None, "") or float(load) == 0:
                continue
            if not math.isfinite(float(load)) or float(load) < 0:
                raise ValueError("invalid load")
            values = {}
            for name, code in IPTO_TYPES.items():
                value = float(row[name])
                if not math.isfinite(value) or value < 0:
                    raise ValueError(f"invalid {name}")
                values[code] = value
            if row.get("Storage") not in (None, ""):
                storage = float(row["Storage"])
                if not math.isfinite(storage):
                    raise ValueError("invalid storage")
                # Match the existing BG convention: charging is negative.
                values.update(B98=max(storage, 0), B99=min(storage, 0))
        except (KeyError, ValueError, TypeError, OverflowError) as exc:
            raise CommandError(f"Invalid IPTO generation for {day}, hour {row.get('Hour')}: {exc}") from exc
        for code, value in values.items():
            records.append({
                "country": "GR", "datetime_utc": start + timedelta(hours=hour - 1),
                "psr_type": code,
                "psr_name": {"HYDR": "Hydro total", "B98": "BESS Discharging"}.get(
                    code, PSRTYPE_MAPPINGS.get(code, code)),
                "generation_MW": value, "resolution": "PT60M",
            })
    return records


def fetch_ipto_generation(start, end, psr_type=None, timeout=30):
    # Import lazily to keep the original diagnostic command usable independently.
    from entsoe_api.management.commands.fetch_generation_gr import fetch

    if psr_type and psr_type not in IPTO_CODES:
        return pd.DataFrame(columns=COLUMNS)
    day = start.astimezone(ATHENS).date()
    last = (end - timedelta(microseconds=1)).astimezone(ATHENS).date()
    records = []
    while day <= last:
        records.extend(record for record in generation_records(day, fetch(day, timeout=timeout))
                       if start <= record["datetime_utc"] < end
                       and (not psr_type or record["psr_type"] == psr_type))
        day += timedelta(days=1)
    return pd.DataFrame(records, columns=COLUMNS)


def fetch_hybrid_generation(api_key, eics, start, end, psr_type=None, aggregate=True):
    frames = [fetch_ipto_generation(start, end, psr_type=psr_type)]
    if not psr_type or psr_type in WIND_SOLAR:
        renewable = EntsoeGenerationByType.query_all_countries(
            api_key=api_key, country_to_eics={"GR": eics}, start=start, end=end,
            psr_type=psr_type, aggregate_by_country=aggregate, skip_errors=False,
        )
        if not renewable.empty:
            renewable = renewable.loc[renewable["psr_type"].isin(WIND_SOLAR)].copy()
            renewable["datetime_utc"] = pd.to_datetime(renewable["datetime_utc"], utc=True)
            frames.append(renewable)
    return pd.concat(frames, ignore_index=True)


@transaction.atomic
def save_hybrid_generation(df, psr_type=None):
    """Replace old ENTSO-E categories other than wind/solar in published IPTO hours.

    Delete superseded 15-minute points as well as hydro subtypes to prevent
    mixing hourly IPTO totals with ENTSO-E values. Preserve wind/solar and any
    hours not covered by the new data. The replacement and upsert are atomic.
    """
    from entsoe_api.helper import save_generation_df
    from entsoe_api.models import CountryGenerationByType

    ipto = df.loc[df["psr_type"].isin(IPTO_CODES)]
    for stamp in ipto["datetime_utc"].unique():
        stamp = pd.Timestamp(stamp).to_pydatetime()
        old = CountryGenerationByType.objects.filter(
            country_id="GR", datetime_utc__gte=stamp,
            datetime_utc__lt=stamp + timedelta(hours=1),
        ).exclude(psr_type__in=WIND_SOLAR)
        if psr_type:
            codes = {psr_type} if psr_type != "HYDR" else {"HYDR", "B10", "B11", "B12"}
            old = old.filter(psr_type__in=codes)
        old.delete()
    return save_generation_df(df)
