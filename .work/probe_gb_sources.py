"""Inspect official GB source responses without importing data."""
import concurrent.futures
import json
from pathlib import Path
import requests

BASE='https://data.elexon.co.uk/bmrs/api/v1'
queries=[('AGPT',BASE+'/datasets/AGPT',{'settlementDateFrom':'2026-11-29','settlementDateTo':'2026-11-29','format':'json'}),
         ('DGWS',BASE+'/datasets/DGWS',{'settlementDateFrom':'2026-11-30','settlementDateTo':'2026-11-30','format':'json'}),
         ('DAG',BASE+'/datasets/DAG',{'settlementDateFrom':'2026-11-30','settlementDateTo':'2026-11-30','format':'json'}),
         ('IGCA',BASE+'/datasets/IGCA',{'year':2026,'format':'json'}),
         ('NESO_PRICES','https://api.neso.energy/api/3/action/datastore_search',{'resource_id':'4f27eea5-7038-4f73-9740-e3e4ad47c26a','limit':5}),
         ('SWAGGER','https://data.elexon.co.uk/bmrs/api/v1/swagger/v1/swagger.json',{})]

def probe(item):
    name,url,params=item
    try:
        r=requests.get(url,params=params,timeout=40)
        print(name,'HTTP',r.status_code,flush=True)
        if not r.ok: print(name,r.text[:400],flush=True);return
        data=r.json()
        Path('.work/gb_'+name.lower()+'.json').write_text(json.dumps(data),encoding='utf-8')
        if name=='NESO_PRICES': print(name,json.dumps(data)[:5000],flush=True)
        elif name=='SWAGGER': print(name,'keys',list(data),'paths',len(data.get('paths',{})),flush=True)
        else:
            rows=data.get('data',[]) if isinstance(data,dict) else data
            print(name,'COUNT',len(rows),'SAMPLE',json.dumps(rows[:2]),flush=True)
    except Exception as exc: print(name,type(exc).__name__,str(exc)[:200],flush=True)

with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
    list(pool.map(probe,queries))
