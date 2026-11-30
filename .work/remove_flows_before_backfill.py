"""Delete production flows older than the Nov 24 CET backfill boundary."""
import shlex
from flow_remote import folder, run

probe='''
import os,json,datetime as dt,uuid,gzip
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db import connection,transaction
from django.db.models import Min,Max,Count
from entsoe_api.models import PhysicalFlow
cutoff=dt.datetime(2026,11,23,23,tzinfo=dt.timezone.utc)
backup=Path('/tmp/flows-before-20261124CET-'+uuid.uuid4().hex+'.jsonl.gz')
with transaction.atomic():
    with connection.cursor() as cursor:
        cursor.execute("SET LOCAL lock_timeout = '15s'")
        cursor.execute('LOCK TABLE '+connection.ops.quote_name(PhysicalFlow._meta.db_table)+' IN SHARE ROW EXCLUSIVE MODE')
    preserved_before=PhysicalFlow.objects.filter(datetime_utc__gte=cutoff).aggregate(rows=Count('pk'),earliest=Min('datetime_utc'),latest=Max('datetime_utc'))
    targets=PhysicalFlow.objects.filter(datetime_utc__lt=cutoff)
    expected=targets.count()
    backed_up=0
    with gzip.open(backup,'wt',encoding='utf-8') as stream:
        for row in targets.order_by('pk').values().iterator(chunk_size=5000):
            stream.write(json.dumps(row,default=str)+'\\n')
            backed_up+=1
    if backed_up!=expected: raise RuntimeError('Backup count mismatch; deletion aborted')
    deleted,details=targets.delete()
    if deleted!=expected: raise RuntimeError('Deletion count mismatch; rolling back')
    if PhysicalFlow.objects.filter(datetime_utc__lt=cutoff).exists(): raise RuntimeError('Older rows remain; rolling back')
    preserved_after=PhysicalFlow.objects.filter(datetime_utc__gte=cutoff).aggregate(rows=Count('pk'),earliest=Min('datetime_utc'),latest=Max('datetime_utc'))
    if preserved_before!=preserved_after: raise RuntimeError('Recent data changed; rolling back')
print(json.dumps({'cutoff_utc':str(cutoff),'deleted':deleted,'backed_up':backed_up,'backup':str(backup),'preserved':preserved_after},default=str),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
