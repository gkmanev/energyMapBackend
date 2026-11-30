import concurrent.futures,json
from pathlib import Path
import requests

def resource(name,id):
    r=requests.get('https://api.neso.energy/api/3/action/datastore_search',params={'resource_id':id,'limit':2},timeout=40)
    d=r.json();Path('.work/gb_'+name+'.json').write_text(json.dumps(d),encoding='utf-8')
    print(name,r.status_code,json.dumps(d)[:7000],flush=True)

with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
    jobs=[pool.submit(resource,'embedded_forecast','db6c038f-98af-4570-ab60-24d71ebd0ae5'),pool.submit(resource,'wind_forecast','b2f03146-f05d-4824-a663-3a4f36090c71')]
    def capacity():
        r=requests.get('https://data.elexon.co.uk/bmrs/api/v1/datasets/IGCA',params={'publishDateTimeFrom':'2024-12-01T00:00:00Z','publishDateTimeTo':'2026-11-30T23:59:59Z','format':'json'},timeout=50)
        d=r.json();Path('.work/gb_capacity.json').write_text(json.dumps(d),encoding='utf-8')
        print('CAPACITY',r.status_code,'COUNT',len(d.get('data',[])),'SAMPLE',json.dumps(d.get('data',[])[:2]),flush=True)
    jobs.append(pool.submit(capacity))
    for j in jobs:j.result()
