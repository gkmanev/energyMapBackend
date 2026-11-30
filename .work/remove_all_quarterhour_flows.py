"""Back up and remove all production PhysicalFlow rows with 15-minute resolution."""
import shlex
from flow_remote import folder, run

probe='''
import os,json,datetime as dt,uuid,gzip
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db import connection,transaction
from django.db.models import Count
from django.utils.dateparse import parse_duration
from entsoe_api.models import PhysicalFlow
backup=Path('/tmp/all-quarterhour-flows-'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-'+uuid.uuid4().hex+'.jsonl.gz')
with transaction.atomic():
    # Prevent writes between the backup and deletion, including late jobs.
    with connection.cursor() as cursor:
        cursor.execute('SET LOCAL lock_timeout = '+"'15s'")
        cursor.execute('LOCK TABLE '+connection.ops.quote_name(PhysicalFlow._meta.db_table)+' IN SHARE ROW EXCLUSIVE MODE')
    before=list(PhysicalFlow.objects.values('resolution').annotate(count=Count('pk')).order_by('resolution'))
    resolutions=[]
    for item in before:
        try: duration=parse_duration(item['resolution']) if item['resolution'] else None
        except (ValueError,TypeError,OverflowError): duration=None
        if duration==dt.timedelta(minutes=15): resolutions.append(item['resolution'])
    targets=PhysicalFlow.objects.filter(resolution__in=resolutions)
    expected=targets.count()
    backed_up=0
    with gzip.open(backup,'wt',encoding='utf-8') as stream:
        for row in targets.order_by('pk').values().iterator(chunk_size=5000):
            stream.write(json.dumps(row,default=str)+'\\n')
            backed_up+=1
    if backed_up!=expected:
        raise RuntimeError('Backup count mismatch; deletion aborted')
    deleted,details=targets.delete()
    if deleted!=expected:
        raise RuntimeError('Deletion count mismatch; rolling back')
    if PhysicalFlow.objects.filter(resolution__in=resolutions).exists():
        raise RuntimeError('Quarter-hour records remain; rolling back')
    after=list(PhysicalFlow.objects.values('resolution').annotate(count=Count('pk')).order_by('resolution'))
    preserved=[item for item in before if item['resolution'] not in resolutions]
    if preserved!=after:
        raise RuntimeError('Other resolutions changed; rolling back')
print(json.dumps({'deleted':deleted,'backed_up':backed_up,'quarterhour_resolution_codes':resolutions,'before':before,'after':after,'backup':str(backup),'backup_bytes':backup.stat().st_size}),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
