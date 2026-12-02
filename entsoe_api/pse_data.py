"""PSE's current generation snapshot; this feed cannot supply historical intervals."""

import datetime as dt
import math
import time

import requests

URL = "https://www.pse.pl/transmissionMapService"
HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Referer": "https://www.pse.pl/home",
    "X-Requested-With": "XMLHttpRequest",
}


def generation_records(payload):
    """Keep the source UTC timestamp and categories without inventing fuel splits.

    THER and HYDR are combined thermal/hydro categories. WIND is used only when
    the feed does not supply both wind components. Totals, load and flows are
    excluded. Missing or invalid generation fields fail the whole snapshot.
    """
    if not isinstance(payload, dict) or str(payload.get("status")) != "0":
        raise ValueError("PSE response has an invalid status")
    data = payload.get("data")
    summary = data.get("podsumowanie") if isinstance(data, dict) else None
    if not isinstance(summary, dict):
        raise ValueError("PSE response has no generation summary")
    summary = {str(key).lower(): value for key, value in summary.items()}
    timestamp = payload.get("timestamp")
    if isinstance(timestamp, bool) or timestamp is None:
        raise ValueError("PSE response has no valid source timestamp")
    timestamp = float(timestamp)
    observed_at = dt.datetime.fromtimestamp(
        timestamp / 1000 if timestamp > 1e11 else timestamp, tz=dt.timezone.utc,
    )
    fields = [
        ("cieplne", "THER", "Thermal"),
        ("wodne", "HYDR", "Hydro"),
        ("pv", "B16", "Solar"),
        ("inne", "B20", "Other"),
    ]
    if all(summary.get(key) is not None for key in ("morskiewiatrowe", "ladowewiatrowe")):
        fields.extend([
            ("morskiewiatrowe", "B18", "Wind Offshore"),
            ("ladowewiatrowe", "B19", "Wind Onshore"),
        ])
    else:
        fields.append(("wiatrowe", "WIND", "Wind"))
    records = []
    for key, code, name in fields:
        raw = summary.get(key)
        if raw is None or isinstance(raw, bool):
            raise ValueError(f"Missing or invalid PSE generation field: {key}")
        value = float("".join(str(raw).split()).replace(",", "."))
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"Invalid PSE generation value: {key}")
        records.append({
            "country": "PL", "datetime_utc": observed_at,
            "psr_type": code, "psr_name": name,
            "generation_MW": value, "resolution": "snapshot",
        })
    return records


class PseClient:
    def __init__(self, timeout=30):
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(HEADERS)

    def live(self):
        response = self.session.get(
            URL, params={"_": int(time.time() * 1000)}, timeout=self.timeout,
        )
        response.raise_for_status()
        return generation_records(response.json())

    def close(self):
        self.session.close()
