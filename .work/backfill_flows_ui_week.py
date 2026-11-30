"""Launch the authorized Nov 24-30 all-area UI flow import on the VM."""
import shlex
from flow_remote import folder, run

job='''
import os,json,datetime as dt,time
from collections import Counter
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.core.management import call_command
from entsoe_api.flows_ui import day_request,to_rows,to_flow_records
from entsoe_api.models import PhysicalFlow
root=Path('/tmp/entsoe-ui-week-20261124-20261130')
root.mkdir(exist_ok=True)
results=[]
for offset in range(7):
    day=dt.date(2026,11,24)+dt.timedelta(days=offset)
    raw=root/(day.isoformat()+'.json')
    error=None
    for attempt in range(1,4):
        try:
            print('IMPORT_DAY',day,'attempt',attempt,flush=True)
            call_command('fetch_flows_ui',date=day.isoformat(),all_eu=True,timeout=90,limit=0,raw_output=str(raw))
            records=to_flow_records(list(to_rows(json.loads(raw.read_text()))))
            window=day_request(day,[])['dateTimeRange']
            stored={(r['datetime_utc'],r['out_domain_eic'],r['in_domain_eic']):(r['quantity_mw'],r['resolution']) for r in PhysicalFlow.objects.filter(datetime_utc__gte=window['from'],datetime_utc__lt=window['to']).values('datetime_utc','out_domain_eic','in_domain_eic','quantity_mw','resolution')}
            mismatch=sum(stored.get((r['datetime_utc'],r['out_domain_eic'],r['in_domain_eic']))!=(r['quantity_mw'],r['resolution']) for r in records)
            if mismatch: raise RuntimeError(str(mismatch)+' imported rows differ from source')
            result={'day':day.isoformat(),'verified_records':len(records),'resolutions':dict(Counter(r['resolution'] for r in records)),'directed_pairs':len({(r['out_domain_eic'],r['in_domain_eic']) for r in records}),'mismatches':mismatch}
            results.append(result)
            print('DAY_VERIFIED',json.dumps(result),flush=True)
            error=None
            break
        except Exception as exc:
            error=str(exc)
            print('DAY_ATTEMPT_FAILED',day,type(exc).__name__,error,flush=True)
            if attempt<3: time.sleep(attempt*3)
    if error: results.append({'day':day.isoformat(),'error':error})
    (root/'results.json').write_text(json.dumps(results,indent=2))
print('WEEK_SUMMARY',json.dumps(results),flush=True)
if any('error' in r for r in results): raise SystemExit(1)
'''
base='/tmp/entsoe-ui-week-20261124-20261130'
shell='docker compose exec -T web python -u -c '+shlex.quote(job)+' >'+base+'.log 2>&1'
shell='if '+shell+'; then touch '+base+'.ok; else touch '+base+'.failed; fi'
run('cd '+shlex.quote(folder())+' && nohup sh -c '+shlex.quote('cd '+shlex.quote(folder())+' && '+shell)+' >'+base+'.launcher.log 2>&1 </dev/null &')
