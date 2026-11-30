"""Great Britain data from official NESO open data feeds.

Prices: N2EX day-ahead auction, GBP/MWh, delivery periods in GMT.
Generation: half-hourly GB mix, including embedded wind and solar estimates.
Wind is combined: the source does not separate onshore and offshore output.
Forecasts: embedded solar and combined metered/embedded wind where both exist.
Northern Ireland belongs to SEM and is not included in these GB datasets.
"""
import datetime as dt
from decimal import Decimal
import re
import time

import requests

BASE = "https://api.neso.energy/api/3/action/"
PRICES = "4f27eea5-7038-4f73-9740-e3e4ad47c26a"
GENERATION = "f93d1835-75bc-43e5-84ad-12472b180a98"
WIND_FORECAST = "b2f03146-f05d-4824-a663-3a4f36090c71"
EMBEDDED_FORECAST = "db6c038f-98af-4570-ab60-24d71ebd0ae5"
GENERATION_TYPES = {
    "GAS": ("B04", "Fossil Gas"), "COAL": ("B05", "Fossil Hard coal"),
    "NUCLEAR": ("B14", "Nuclear"), "HYDRO": ("B11", "Hydro Run-of-river and pondage"),
    "BIOMASS": ("B01", "Biomass"), "OTHER": ("B20", "Other"),
    "SOLAR": ("B16", "Solar (embedded estimate)"), "STORAGE": ("B10", "Hydro Pumped Storage"),
}
WIND_NAME = "Wind (onshore and offshore, including embedded)"


def number(value):
    if value is None or value == "":
        return None
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Non-finite NESO value")
    return result


def timestamp(value):
    parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    # NESO documents its timestamp columns as UTC, including timezone-less values.
    return parsed.replace(tzinfo=dt.timezone.utc) if parsed.tzinfo is None else parsed.astimezone(dt.timezone.utc)


class NesoClient:
    def __init__(self, timeout=45):
        self.timeout = timeout
        self.session = requests.Session()

    def close(self):
        self.session.close()

    def get(self, action, params):
        for attempt in range(3):
            try:
                response = self.session.get(BASE + action, params=params, timeout=self.timeout)
                response.raise_for_status()
                payload = response.json()
                if payload.get("success") is not True:
                    raise ValueError("NESO query failed: " + str(payload.get("error")))
                return payload["result"]
            except (requests.Timeout, requests.ConnectionError):
                if attempt == 2:
                    raise
            except requests.HTTPError as exc:
                if exc.response.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
                    raise
            time.sleep(2 ** attempt)

    def dated_records(self, resource, field, start, end):
        if resource not in (PRICES, GENERATION) or field not in ("Date", "DATETIME"):
            raise ValueError("Unsupported GB resource")
        offset = 0
        while True:
            sql = (f'SELECT * FROM "{resource}" WHERE "{field}" >= \'{start.isoformat()}\' '
                   f'AND "{field}" < \'{end.isoformat()}\' ORDER BY "{field}", "_id" LIMIT 5000 OFFSET {offset}')
            rows = self.get("datastore_search_sql", {"sql": sql})["records"]
            yield from rows
            if len(rows) < 5000:
                break
            offset += len(rows)

    def current_records(self, resource):
        offset = 0
        while True:
            result = self.get("datastore_search", {"resource_id": resource, "limit": 1000, "offset": offset})
            rows = result["records"]
            yield from rows
            offset += len(rows)
            if offset >= result["total"]:
                break
            if not rows:
                raise ValueError("NESO pagination ended before all records were returned")


def price_records(rows):
    result = {}
    for row in rows:
        value = number(row["Price"])
        if value is None:
            continue
        match = re.fullmatch(r"(\d{2}):(\d{2})\s*-\s*(\d{2}):(\d{2})", row["Delivery Period"].strip())
        if not match:
            raise ValueError("Unexpected NESO price delivery period")
        hour, minute, end_hour, end_minute = map(int, match.groups())
        if not (0 <= hour <= 23 and minute == 0 and end_minute == 0 and end_hour == (hour + 1) % 24):
            raise ValueError("Expected hourly GMT auction prices")
        stamp = dt.datetime.combine(dt.date.fromisoformat(row["Date"][:10]), dt.time(hour), tzinfo=dt.timezone.utc)
        result[stamp] = {"country": "GB", "datetime_utc": stamp, "price": value,
                         "currency": "GBP", "unit": "MWH", "resolution": "PT60M", "contract_type": "A01"}
    return list(result.values())


def generation_records(rows):
    result = {}
    for row in rows:
        stamp = timestamp(row["DATETIME"])
        values = [(code, name, number(row[column])) for column, (code, name) in GENERATION_TYPES.items()]
        wind, embedded = number(row["WIND"]), number(row["WIND_EMB"])
        values.append(("WIND", WIND_NAME, wind + embedded if wind is not None and embedded is not None else None))
        for code, name, value in values:
            if value is None:
                continue
            result[(stamp, code)] = {"country": "GB", "datetime_utc": stamp, "psr_type": code,
                                     "psr_name": name, "generation_MW": value, "resolution": "PT30M"}
    return list(result.values())


def forecast_records(wind_rows, embedded_rows):
    embedded = {}
    result = {}
    for row in embedded_rows:
        stamp = timestamp(str(row["DATE_GMT"])[:10] + "T" + row["TIME_GMT"])
        if stamp in embedded and embedded[stamp] != row:
            raise ValueError("Conflicting current embedded forecasts")
        embedded[stamp] = row
        solar = number(row["EMBEDDED_SOLAR_FORECAST"])
        if solar is not None:
            result[(stamp, "B16")] = {"country": "GB", "datetime_utc": stamp, "psr_type": "B16",
                "psr_name": "Solar (embedded forecast)", "forecast_MW": solar, "resolution": "PT30M"}
    for row in wind_rows:
        stamp = timestamp(row["Datetime_GMT"])
        additional = embedded.get(stamp)
        metered = number(row["Incentive_forecast"])
        distributed = number(additional["EMBEDDED_WIND_FORECAST"]) if additional else None
        if metered is not None and distributed is not None:
            result[(stamp, "WIND")] = {"country": "GB", "datetime_utc": stamp, "psr_type": "WIND",
                "psr_name": WIND_NAME, "forecast_MW": metered + distributed, "resolution": "PT30M"}
    return list(result.values())
