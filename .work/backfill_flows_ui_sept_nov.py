"""Backfill Sep 1-Nov 24 inclusive, with bounded parallelism and per-day checks."""
import shlex
from flow_remote import folder, run

job='''
import os,json,datetime as dt,time,concurrent.futures
from collections import Counter
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.conf import settings
from django.core.management import call_command
from django.db import close_old_connections
from redis import Redis
from entsoe_api.flows_ui import day_request,to_rows,to_flow_records
from entsoe_api.models import PhysicalFlow
root=Path('/tmp/entsoe-ui-history-20260901-20261124')
root.mkdir(exist_ok=True)
start,end=dt.date(2026,9,1),dt.date(2026,11,24)
days=[start+dt.timedelta(days=i) for i in range((end-start).days+1)]
redis=Redis.from_url(settings.CELERY_BROKER_URL,socket_timeout=10,socket_connect_timeout=10)
lock=redis.lock('entsoe:flows:ui:history:20260901:20261124',timeout=14400,blocking=False)
if not lock.acquire(blocking=False): raise RuntimeError('Historical backfill is already running')

def import_day(day):
    close_old_connections()
    try:
        raw=root/(day.isoformat()+'.json')
        error=None
        for attempt in range(1,4):
            try:
                print('IMPORT_DAY',day,'attempt',attempt,flush=True)
                call_command('fetch_flows_ui',date=day.isoformat(),all_eu=True,timeout=90,limit=0,raw_output=str(raw))
                records=to_flow_records(list(to_rows(json.loads(raw.read_text()))))
                window=day_request(day,[])['dateTimeRange']
                stored={(r['datetime_utc'],r['out_domain_eic'],r['in_domain_eic']):(r['quantity_mw'],r['resolution']) for r in PhysicalFlow.objects.filter(datetime_utc__gte=window['from'],datetime_utc__lt=window['to']).values('datetime_utc','out_domain_eic','in_domain_eic','quantity_mw','resolution')}
                mismatches=sum(stored.get((r['datetime_utc'],r['out_domain_eic'],r['in_domain_eic']))!=(r['quantity_mw'],r['resolution']) for r in records)
                if mismatches: raise RuntimeError(str(mismatches)+' rows differ from source')
                return {'day':day.isoformat(),'verified_records':len(records),'resolutions':dict(Counter(r['resolution'] for r in records)),'directed_pairs':len({(r['out_domain_eic'],r['in_domain_eic']) for r in records}),'mismatches':mismatches}
            except Exception as exc:
                error=str(exc)
                print('DAY_ATTEMPT_FAILED',day,type(exc).__name__,error,flush=True)
                if attempt<3: time.sleep(attempt*5)
        return {'day':day.isoformat(),'error':error}
    finally:
        close_old_connections()

try:
    results=json.loads((root/'results.json').read_text()) if (root/'results.json').exists() else []
    successful={r['day']:r for r in results if 'error' not in r}
    pending=[day for day in days if day.isoformat() not in successful]
    print('BACKFILL_START',json.dumps({'start':str(start),'end':str(end),'days':len(days),'pending':len(pending),'workers':3}),flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        for result in pool.map(import_day,pending):
            successful[result['day']]=result
            results=sorted(successful.values(),key=lambda r:r['day'])
            temp=root/'results.tmp'
            temp.write_text(json.dumps(results,indent=2))
            temp.replace(root/'results.json')
            print('DAY_RESULT',json.dumps(result),flush=True)
            print('PROGRESS',json.dumps({'completed':len(results),'total':len(days),'verified_records':sum(r.get('verified_records',0) for r in results),'failed_days':[r['day'] for r in results if 'error' in r]}),flush=True)
    failures=[r for r in results if 'error' in r]
    summary={'days':len(results),'expected_days':len(days),'verified_records':sum(r.get('verified_records',0) for r in results),'failed_days':failures,'empty_days':[r['day'] for r in results if r.get('verified_records')==0],'resolution_counts':dict(sum((Counter(r.get('resolutions',{})) for r in results),Counter()))}
    (root/'summary.json').write_text(json.dumps(summary,indent=2))
    print('BACKFILL_SUMMARY',json.dumps(summary),flush=True)
    if failures or len(results)!=len(days): raise SystemExit(1)
finally:
    lock.release()
    redis.close()
'''
base='/tmp/entsoe-ui-history-20260901-20261124'
shell='docker compose exec -T web python -u -c '+shlex.quote(job)
shell='cd '+shlex.quote(folder())+'\nif '+shell+'; then touch '+base+'.ok; else touch '+base+'.failed; fi'
run('cd '+shlex.quote(folder())+'\ndf -h .\nnohup sh -c '+shlex.quote(shell)+' >'+base+'.log 2>&1 </dev/null &\necho BACKFILL_PID=$!')
