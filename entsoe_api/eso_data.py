"""Current generation from ESO's public dispatch page (not historical intervals)."""

import datetime as dt
import math
import re
import time

import requests

PAGE = "https://www.eso.bg/doc/?460"
BASE = "https://www.eso.bg"
LIVE = "https://www.eso.bg/api/rabota_na_EEC_json.php?tovar"
FORECAST = "https://www.eso.bg/api/load_plus_forecast.json.php"

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36")

# Headers for the XHR/API calls - mirrors what Chrome sends from the page.
HEADERS = {
    "User-Agent": UA,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "bg-BG,bg;q=0.9,en;q=0.8",
    "Accept-Encoding": "gzip, deflate",
    "X-Requested-With": "XMLHttpRequest",
    "Referer": PAGE,
    "Origin": BASE,
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
    "Connection": "keep-alive",
}

# Headers for the initial HTML page load.
PAGE_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
    "X-Requested-With": None,  # requests drops headers set to None
    "Origin": None,
    "Referer": None,
}


# ESO reports thermal plants by role, not fuel. Preserve that distinction with
# local four-character codes instead of inventing ENTSO-E fuel classifications.
GENERATION_TYPES = {
    "АЕЦ": ("B14", "Nuclear"),
    "Кондензационни ТЕЦ": ("TCON", "Thermal Condensing"),
    "Топлофикационни ТЕЦ": ("TCHP", "Thermal CHP"),
    "Заводски ТЕЦ": ("TIND", "Thermal Industrial"),
    "ВЕЦ": ("B12", "Hydro Water Reservoir"),
    "Малки ВЕЦ": ("B11", "Hydro Run-of-river and pondage"),
    "ВяЕЦ": ("B19", "Wind Onshore"),
    "ФЕЦ": ("B16", "Solar"),
    "Био ЕЦ": ("B01", "Biomass"),
    "ССЕБ - разреждане": ("B98", "BESS Discharging"),
    "ССЕБ - зареждане": ("B99", "BESS Charging"),
}
NON_GENERATION = {"Товар на РБ", "Помпи"}


def generation_records(payload, observed_at):
    """Normalize one snapshot; load/pumps are excluded, charging stays separate.

    Timestamp is the UTC observation time because the API has no source timestamp.
    Missing categories are not filled with zero. Unknown labels fail explicitly so
    a changed source cannot silently produce incomplete generation totals.
    """
    if not isinstance(payload, list) or not payload:
        raise ValueError("ESO live data must be a non-empty list of [label, MW] pairs")
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("ESO observation timestamp must be timezone aware")
    observed_at = observed_at.astimezone(dt.timezone.utc)
    records = []
    seen = set()
    for row in payload:
        if not isinstance(row, (list, tuple)) or len(row) != 2 or not isinstance(row[0], str):
            raise ValueError("Invalid ESO live row: expected [label, MW]")
        label = " ".join(row[0].split())
        label = re.sub(r"\s+\d+(?:[,.]\d+)?\s*%$", "", label)
        label = label.replace("–", "-").replace("—", "-")
        if label in NON_GENERATION:
            continue
        if label not in GENERATION_TYPES:
            raise ValueError(f"Unknown ESO generation label: {label}")
        code, name = GENERATION_TYPES[label]
        if code in seen:
            raise ValueError(f"Duplicate ESO generation category: {label}")
        seen.add(code)
        if isinstance(row[1], bool):
            raise ValueError(f"Invalid ESO MW value for {label}")
        value = float(str(row[1]).replace("\u00a0", "").replace(" ", "").replace(",", "."))
        if not math.isfinite(value):
            raise ValueError(f"Non-finite ESO MW value for {label}")
        records.append({
            "country_iso_code": "BG",
            "datetime_utc": observed_at,
            "psr_type": code,
            "psr_name": name,
            "generation_mw": value,
            "resolution": "snapshot",
        })
    if not records:
        raise ValueError("ESO response contains no generation categories")
    return records


class EsoLiveClient:
    """Shared HTTP session for both the diagnostic and database commands."""

    def __init__(self, timeout=30):
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(HEADERS)
        self._started = False

    def start_session(self):
        self._started = False
        response = self.session.get(PAGE, timeout=self.timeout, headers=PAGE_HEADERS)
        response.raise_for_status()
        response = self.session.get(
            f"{LIVE}&start_live_session=1&_={int(time.time() * 1000)}",
            timeout=self.timeout,
        )
        response.raise_for_status()
        self._started = True

    def live_rows(self):
        if not self._started:
            self.start_session()
        response = self.session.get(LIVE, timeout=self.timeout)
        if response.status_code == 403:
            self.start_session()
            response = self.session.get(LIVE, timeout=self.timeout)
        response.raise_for_status()
        return response.json()

    def forecast(self):
        response = self.session.get(FORECAST, timeout=self.timeout)
        response.raise_for_status()
        return response.json()

    def close(self):
        self.session.close()


class EsoClient(EsoLiveClient):
    def live(self):
        rows = self.live_rows()
        return generation_records(rows, dt.datetime.now(dt.timezone.utc))
