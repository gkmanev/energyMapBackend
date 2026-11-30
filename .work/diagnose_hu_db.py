import shlex
from flow_remote import folder, run

probe='''
import os,json,datetime as dt,inspect
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from entsoe_api.models import PhysicalFlow
from entsoe_api import tasks
from django.db.models import Q,Max,Count
q=PhysicalFlow.objects.filter(Q(country_from_id='HU')|Q(country_to_id='HU'))
print('BORDER_COVERAGE',json.dumps(list(q.values('out_domain_eic','in_domain_eic','country_from_id','country_to_id').annotate(latest=Max('datetime_utc'))),default=str),flush=True)
for hour in ['2026-11-29T23:00:00+00:00','2026-11-30T07:00:00+00:00']:
    t=dt.datetime.fromisoformat(hour)
    rows=q.filter(datetime_utc__gte=t,datetime_utc__lt=t+dt.timedelta(hours=1)).values('datetime_utc','country_from_id','country_to_id','out_domain_eic','in_domain_eic','resolution','quantity_mw')
    print('DB_HOUR',hour,json.dumps(list(rows),default=str),flush=True)
task=getattr(tasks,'fetch_flow_border_task',None)
print('SCHEDULED_BORDER_TASK_USES_A11',bool(task and 'EntsoePhysicalFlows' in inspect.getsource(task.run)),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
