"""Current generation from ESO's public dispatch page (not historical intervals)."""

import datetime as dt
import math
import re
import time

import requests

PAGE = "https://www.eso.bg/doc/?460"
LIVE = "https://www.eso.bg/api/rabota_na_EEC_json.php?tovar"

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


class EsoClient:
    def __init__(self, timeout=30):
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
            ),
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "bg,en;q=0.8",
            "X-Requested-With": "XMLHttpRequest",
            "Referer": PAGE,
        })

    def start_session(self):
        response = self.session.get(PAGE, timeout=self.timeout)
        response.raise_for_status()
        response = self.session.get(
            LIVE,
            params={"start_live_session": "1", "_": int(time.time() * 1000)},
            timeout=self.timeout,
        )
        response.raise_for_status()

    def live(self):
        self.start_session()
        response = self.session.get(LIVE, timeout=self.timeout)
        if response.status_code == 403:
            self.start_session()
            response = self.session.get(LIVE, timeout=self.timeout)
        response.raise_for_status()
        return generation_records(response.json(), dt.datetime.now(dt.timezone.utc))

    def close(self):
        self.session.close()
