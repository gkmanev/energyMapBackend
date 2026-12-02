#!/usr/bin/env python3
"""
Scraper for ESO.BG real-time dispatching data (https://www.eso.bg/doc/?460).

Endpoints discovered by watching the page's network traffic:

  1. GET /api/rabota_na_EEC_json.php?tovar&start_live_session=1&_=<ms>
       -> 204, opens a "live session" (session cookie). Without this, step 2 returns 403.
  2. GET /api/rabota_na_EEC_json.php?tovar
       -> current generation mix + load, JSON list of [label, MW]
  3. GET /api/load_plus_forecast.json.php
       -> no session needed; hourly load (24 values/day) for ~10 past days + forecast days

Usage:
  python manage.py eso_live                 # one snapshot, printed
  python manage.py eso_live --poll 60       # append a row to eso_live.csv every 60 s
  python manage.py eso_live --forecast      # dump hourly load + forecast to eso_load_forecast.csv

Requires: pip install requests
"""
import csv
import os
import re
import sys
import time
from datetime import datetime, timezone

from django.core.management.base import BaseCommand, CommandError

import requests

from entsoe_api.eso_data import EsoLiveClient

# Bulgarian label -> column name
LABELS = {
    "АЕЦ": "nuclear",
    "Кондензационни ТЕЦ": "thermal_condensing",
    "Топлофикационни ТЕЦ": "thermal_chp",
    "Заводски ТЕЦ": "thermal_industrial",
    "ВЕЦ": "hydro",
    "Малки ВЕЦ": "small_hydro",
    "ВяЕЦ": "wind",
    "ФЕЦ": "solar",
    "Био ЕЦ": "bio",
    "ССЕБ - разреждане": "battery_discharge",
    "ССЕБ - зареждане": "battery_charge",
    "Товар на РБ": "load_bulgaria",
    "Помпи": "pumps",
}

class EsoClient(EsoLiveClient):
    def live(self):
        return parse_live(self.live_rows())


def parse_live(rows):
    """[["АЕЦ 26,40%", 2035.66], ...] -> {"nuclear": 2035.66, "nuclear_pct": 26.4, ...}"""
    out = {}
    for label, value in rows:
        m = re.match(r"^(.*?)\s+(\d+(?:,\d+)?)%$", label.strip())
        name, pct = (m.group(1), m.group(2)) if m else (label.strip(), None)
        key = LABELS.get(name, name)
        out[key] = float(str(value).replace(",", "."))
        if pct is not None:
            out[key + "_pct"] = float(pct.replace(",", "."))
    return out


def snapshot(client):
    data = client.live()
    data = {"timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"), **data}
    return data


def poll(client, interval, path):
    fields = None
    while True:
        try:
            row = snapshot(client)
            new = not os.path.exists(path)
            if fields is None:
                fields = list(row.keys())
            with open(path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
                if new:
                    w.writeheader()
                w.writerow(row)
            print(row["timestamp"], "load", row.get("load_bulgaria"), "MW", flush=True)
        except Exception as e:  # keep polling through transient errors
            print("error:", e, file=sys.stderr, flush=True)
        time.sleep(interval)


def dump_forecast(client, path):
    series = client.forecast()
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "hour", "load_mw"])
        for s in series:
            for h, v in enumerate(s["data"]):
                w.writerow([s["name"], h + 1, v])
    print(f"wrote {path} ({len(series)} days)")


class Command(BaseCommand):
    help = "Test ESO live generation and load, poll to CSV, or export load forecasts. No database writes."

    def add_arguments(self, parser):
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--poll", type=int, metavar="SECONDS", help="Append a snapshot to CSV every N seconds.")
        mode.add_argument("--forecast", action="store_true", help="Export hourly load and load forecasts to CSV.")
        parser.add_argument("--out", help="CSV output path (default: eso_live.csv or eso_load_forecast.csv).")

    def handle(self, *args, **options):
        interval = options.get("poll")
        if interval is not None and interval <= 0:
            raise CommandError("--poll must be greater than zero.")
        client = EsoClient()
        try:
            if options["forecast"]:
                dump_forecast(client, options.get("out") or "eso_load_forecast.csv")
            elif interval is not None:
                poll(client, interval, options.get("out") or "eso_live.csv")
            else:
                for key, value in snapshot(client).items():
                    self.stdout.write(f"{key:24} {value}")
        except KeyboardInterrupt:
            self.stdout.write("Stopped ESO polling.")
        except (requests.RequestException, RuntimeError, ValueError, TypeError, KeyError, OSError) as exc:
            raise CommandError(str(exc)) from exc
        finally:
            client.close()
