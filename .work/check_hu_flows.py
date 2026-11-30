"""Read-only comparison of HU web UI source, screenshot and public API."""
import concurrent.futures
import datetime as dt
import json
from pathlib import Path
import sys
from collections import defaultdict

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from entsoe_api.flows_ui import fetch_day, to_rows

HU='BZN|10YHU-MAVIR----U'
neighbors={'10YAT-APG------L':'AT','10YSK-SEPS-----K':'SK','10Y1001C--00003F':'UA',
           '10YRO-TEL------P':'RO','10YSI-ELES-----O':'SI','10YHR-HEP------M':'HR','10YCS-SERBIATSOV':'RS'}
target={'AT':200.41,'SK':1615.90,'UA':921.47,'RO':41.54,'SI':-434.69,'HR':-389.89,'RS':-321.12}


def source():
    data=fetch_day(dt.date(2026,11,30),[HU],timeout=60)
    Path('.work/hu_20261130_ui.json').write_text(json.dumps(data),encoding='utf-8')
    rows=list(to_rows(data))
    buckets=defaultdict(dict)
    for r in rows:
        if r['EXPORT_FLOW'] is None:
            continue
        incoming=r['to_area']==HU
        other=r['from_area'] if incoming else r['to_area']
        n=neighbors.get(other.split('|')[-1],other)
        b=buckets[r['utc_start']]
        b[n]=b.get(n,0)+(1 if incoming else -1)*r['EXPORT_FLOW']
    closest=sorted(buckets,key=lambda t:sum(abs(buckets[t].get(n,0)-v) for n,v in target.items()))[:3]
    print('SOURCE',json.dumps({'series':len(data['instanceList']),'resolutions':sorted({r['resolution'] for r in rows}),
                              'closest_screenshot_intervals':[{'utc_start':t,'net_imports':buckets[t]} for t in closest],
                              'latest':max(buckets) if buckets else None}),flush=True)


def api():
    r=requests.get('https://api.visualize.energy/api/flows/latest/',params={'country':'HU','neighbors':1},timeout=45)
    r.raise_for_status()
    data=r.json()
    Path('.work/hu_20261130_api.json').write_text(json.dumps(data),encoding='utf-8')
    print('PUBLIC_API',json.dumps(data),flush=True)


with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
    jobs=[pool.submit(source),pool.submit(api)]
    for job in jobs:
        job.result()
