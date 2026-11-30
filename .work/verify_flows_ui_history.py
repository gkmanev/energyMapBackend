import shlex
from flow_remote import folder, run

probe='''
import os,json
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db.models import Count,Min,Max
from entsoe_api.models import PhysicalFlow
root=Path('/tmp/entsoe-ui-history-20260901-20261124')
summary=json.loads((root/'summary.json').read_text())
results=json.loads((root/'results.json').read_text())
assert summary['days']==85 and not summary['failed_days'],'Backfill incomplete'
assert all(r['mismatches']==0 for r in results),'Source mismatches'
coverage=PhysicalFlow.objects.aggregate(rows=Count('pk'),earliest=Min('datetime_utc'),latest=Max('datetime_utc'))
print('HISTORY_VERIFIED',json.dumps({'backfill':summary,'database':coverage,'quarterhour_rows':PhysicalFlow.objects.filter(resolution='PT15M').count()},default=str),flush=True)
'''
run('cd '+shlex.quote(folder())+' && test -f /tmp/entsoe-ui-history-20260901-20261124.ok && docker compose exec -T web python -c '+shlex.quote(probe))
