import json
import shlex
from concurrent.futures import ThreadPoolExecutor
import requests
from flow_remote import folder, run

probe = '''
import os,json,datetime as dt
os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings")
import django
django.setup()
from entsoe_api.gb_data import *
from entsoe_api.models import CountryPricePoint,CountryGenerationByType,CountryGenerationForecastByType,CountryResGenerationByType
client=NesoClient()
checks=[(price_records(client.dated_records(PRICES,"Date",dt.date(2026,11,29),dt.date(2026,12,2))),CountryPricePoint,"price","price"),(generation_records(client.dated_records(GENERATION,"DATETIME",dt.date(2026,11,29),dt.date(2026,12,2))),CountryGenerationByType,"generation_MW","generation_mw")]
forecasts=forecast_records(list(client.current_records(WIND_FORECAST)),list(client.current_records(EMBEDDED_FORECAST)))
checks += [(forecasts,CountryGenerationForecastByType,"forecast_MW","forecast_mw"),(forecasts,CountryResGenerationByType,"forecast_MW","generation_mw")]
for records,model,source,field in checks:
    rows=model.objects.filter(country_id="GB",datetime_utc__in={r["datetime_utc"] for r in records})
    key=lambda r:(r["datetime_utc"],r.get("psr_type","A01"))
    actual={key(r):r for r in rows.values()}
    errors=[]
    precision=Decimal("0.000001") if model==CountryPricePoint else Decimal("0.001")
    for record in records:
        saved=actual.get(key(record))
        if saved is None or saved[field] != record[source].quantize(precision): errors.append(str(key(record)))
        if model==CountryPricePoint and saved and saved["currency"]!="GBP": errors.append("wrong currency")
    print(json.dumps({"source_check":model.__name__,"records":len(records),"mismatches":len(errors),"examples":errors[:2]}),flush=True)
    assert not errors
client.close()
'''
run('cd ' + shlex.quote(folder()) + ' && docker compose exec -T web python -c ' + shlex.quote(probe))

def check(dataset):
    params={"country":"GB","period":"today","verification":"gb-4e07022"}
    if dataset=="generation-forecast":
        params.pop("period")
        params.update(start="2026-11-30T00:00:00Z",end="2026-12-02T00:00:00Z")
    response=requests.get("https://api.visualize.energy/api/"+dataset+"/range/",params=params,timeout=45)
    response.raise_for_status()
    payload=response.json()
    items=payload["items"]
    assert items,(dataset,payload)
    report={"api":dataset,"status":response.status_code,"rows":len(items),"sample":items[0]}
    if dataset=="prices": assert all(r["currency"]=="GBP" for r in items)
    print(json.dumps(report),flush=True)

with ThreadPoolExecutor(max_workers=3) as pool:
    list(pool.map(check,["prices","generation","generation-forecast","generation-res","generation-irradiance","generation-wind-speed"]))
