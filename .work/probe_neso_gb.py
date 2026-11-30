import concurrent.futures,json
from pathlib import Path
import requests

def get(name,url,params):
    r=requests.get(url,params=params,timeout=50)
    print(name,'HTTP',r.status_code,flush=True)
    if not r.ok: print(name,r.text[:300],flush=True); return
    data=r.json();Path('.work/gb_'+name+'.json').write_text(json.dumps(data),encoding='utf-8')
    if name=='generation_mix': print(name,json.dumps(data)[:9000],flush=True)
    elif name=='fuelhh': print(name,json.dumps(data)[:3000],flush=True)
    elif name=='neso_packages': print(name,json.dumps([{'id':p.get('name'),'title':p.get('title'),'resources':[{'id':r.get('id'),'name':r.get('name')} for r in p.get('resources',[])]} for p in data.get('result',{}).get('results',[])])[:10000],flush=True)

with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
    jobs=[pool.submit(get,'generation_mix','https://api.neso.energy/api/3/action/datastore_search_sql',{'sql':'SELECT * FROM "f93d1835-75bc-43e5-84ad-12472b180a98" ORDER BY "DATETIME" DESC LIMIT 2'}),
          pool.submit(get,'fuelhh','https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELHH',{'settlementDateFrom':'2026-11-29','settlementDateTo':'2026-11-29','format':'json'}),
          pool.submit(get,'neso_packages','https://api.neso.energy/api/3/action/package_search',{'q':'wind solar forecast','rows':15})]
    for j in jobs:j.result()
