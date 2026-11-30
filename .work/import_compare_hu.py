"""Run the authorized HU import and compare every saved point with that response."""
import shlex
from flow_remote import folder, run

verify='''
import os,json,datetime as dt
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db.models import Q
from entsoe_api.flows_ui import to_rows,to_flow_records
from entsoe_api.models import PhysicalFlow
data=json.loads(Path('/tmp/hu-ui-20261130-comparison.json').read_text())
records=to_flow_records(list(to_rows(data)))
mismatches=[]
for row in records:
    actual=PhysicalFlow.objects.filter(datetime_utc=row['datetime_utc'],out_domain_eic=row['out_domain_eic'],in_domain_eic=row['in_domain_eic']).values('quantity_mw','resolution').first()
    if not actual or actual['quantity_mw']!=row['quantity_mw'] or actual['resolution']!=row['resolution']:
        mismatches.append(str(row))
print('SOURCE_DATABASE_COMPARISON',json.dumps({'published_source_records':len(records),'mismatches':len(mismatches),'latest_utc':max((r['datetime_utc'] for r in records),default=None)},default=str),flush=True)
hu='10YHU-MAVIR----U'
neighbors={'AT':'10YAT-APG------L','SK':'10YSK-SEPS-----K','UA':'10Y1001C--00003F','RO':'10YRO-TEL------P','SI':'10YSI-ELES-----O','HR':'10YHR-HEP------M','RS':'10YCS-SERBIATSOV'}
hour=dt.datetime(2026,11,29,23,tzinfo=dt.timezone.utc)
summary=[]
for name,eic in neighbors.items():
    inbound=PhysicalFlow.objects.get(datetime_utc=hour,out_domain_eic=eic,in_domain_eic=hu).quantity_mw
    outbound=PhysicalFlow.objects.get(datetime_utc=hour,out_domain_eic=hu,in_domain_eic=eic).quantity_mw
    summary.append({'neighbor':name,'imports_mw':inbound,'exports_mw':outbound,'net_imports_mw':round(inbound-outbound,2)})
print('SCREENSHOT_HOUR_00_01_CET',json.dumps(summary),flush=True)
latest=max(r['datetime_utc'] for r in records)
rows=PhysicalFlow.objects.filter(Q(country_from_id='HU')|Q(country_to_id='HU'),datetime_utc__gte=latest,datetime_utc__lt=latest+dt.timedelta(hours=1))
print('LATEST_DATABASE_HOUR',json.dumps({'start_utc':str(latest),'total_stored_readings':rows.count(),'quarter_hour_readings':rows.filter(resolution='PT15M').count()}),flush=True)
assert not mismatches,'Imported database values differ from the saved UI response'
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python manage.py fetch_flows_ui --date 2026-11-30 --countries HU --timeout 60 --limit 0 --raw-output /tmp/hu-ui-20261130-comparison.json && docker compose exec -T web python -c '+shlex.quote(verify))
