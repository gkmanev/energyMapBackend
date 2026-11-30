"""Compare frontend-facing latest response with the captured HU UI import."""
import shlex
from flow_remote import folder, run

probe='''
import os,json,time
from pathlib import Path
import requests
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from entsoe_api.flows_ui import to_rows
from entsoe_api.models import PhysicalFlow
from django.db.models import Q
import datetime as dt
rows=list(to_rows(json.loads(Path('/tmp/hu-ui-20261130-comparison.json').read_text())))
latest=max(r['utc_start'] for r in rows if r['EXPORT_FLOW'] is not None)
hu='BZN|10YHU-MAVIR----U'
codes={'10YAT-APG------L':'AT','10YSK-SEPS-----K':'SK','10Y1001C--00003F':'UA','10YRO-TEL------P':'RO','10YSI-ELES-----O':'SI','10YHR-HEP------M':'HR','10YCS-SERBIATSOV':'RS'}
expected={}
for r in rows:
    if r['utc_start']!=latest or r['EXPORT_FLOW'] is None: continue
    incoming=r['to_area']==hu
    code=(r['from_area'] if incoming else r['to_area']).split('|')[-1]
    if code not in codes: continue
    name=codes[code]
    expected[name]=expected.get(name,0)+(1 if incoming else -1)*r['EXPORT_FLOW']
response=requests.get('https://api.visualize.energy/api/flows/latest/',params={'country':'HU','neighbors':1,'_comparison':time.time_ns()},timeout=40)
response.raise_for_status()
data=response.json()
actual={r['neighbor']:r for r in data.get('neighbors',[])}
print('COMPARISON',json.dumps({'source_start_utc':latest,'api_start_utc':data.get('start_utc'),'source_net_imports_mw':round(sum(expected.values()),2),'api_totals':data.get('totals'),'borders':[{'neighbor':name,'source_net_imports_mw':round(value,2),'api_net_imports_mw':round(actual[name]['net_mw'],2) if name in actual else None} for name,value in sorted(expected.items())],'additional_api_borders':[value for name,value in actual.items() if name not in expected]}),flush=True)
t=dt.datetime.fromisoformat(latest.replace('Z','+00:00'))
q=PhysicalFlow.objects.filter(Q(country_from_id='HU')|Q(country_to_id='HU'))
same=list(q.filter(datetime_utc__gte=t,datetime_utc__lt=t+dt.timedelta(hours=1)).values('country_from_id','country_to_id','out_domain_eic','in_domain_eic','resolution','quantity_mw'))
totals={'in_mw':0,'out_mw':0}
for r in same: totals['out_mw' if r['country_from_id']=='HU' else 'in_mw']+=r['quantity_mw']
later=list(q.filter(datetime_utc__gte=t+dt.timedelta(hours=1)).values('datetime_utc','country_from_id','country_to_id','resolution','quantity_mw','created_at'))
print('SAME_HOUR_STORED_ROWS',json.dumps({'rows':same,'totals':totals}),flush=True)
print('LATER_STORED_ROWS',json.dumps(later,default=str),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
