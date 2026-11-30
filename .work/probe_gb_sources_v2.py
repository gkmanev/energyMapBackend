import concurrent.futures,json
from pathlib import Path
import requests

def probe(name,params):
    url='https://data.elexon.co.uk/bmrs/api/v1/datasets/'+name
    r=requests.get(url,params={**params,'format':'json'},timeout=50)
    print(name,'HTTP',r.status_code,flush=True)
    if not r.ok: print(name,r.text[:600],flush=True); return
    d=r.json();Path('.work/gb_'+name.lower()+'.json').write_text(json.dumps(d),encoding='utf-8')
    rows=d.get('data',[])
    print(name,'COUNT',len(rows),'KEYS',list(d),'SAMPLE',json.dumps(rows[:2]),flush=True)

with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
    jobs=[pool.submit(probe,n,{'publishDateTimeFrom':'2026-11-28T00:00:00Z','publishDateTimeTo':'2026-11-30T23:59:59Z'}) for n in ['AGPT','DGWS','DAG']]
    jobs.append(pool.submit(probe,'IGCA',{'publishDateTimeFrom':'2026-01-01T00:00:00Z','publishDateTimeTo':'2026-11-30T23:59:59Z'}))
    for j in jobs: j.result()
r=requests.get('https://api.neso.energy/api/3/action/datastore_search_sql',params={'sql':'SELECT * FROM "4f27eea5-7038-4f73-9740-e3e4ad47c26a" ORDER BY "Date" DESC, "Delivery Period" DESC LIMIT 2'},timeout=40)
print('NESO_LATEST',r.status_code,r.text[:2000],flush=True)
