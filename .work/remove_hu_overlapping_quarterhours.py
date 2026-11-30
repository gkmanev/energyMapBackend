"""Remove only HU PT15M readings covered by the verified UI hourly import."""
import shlex
from flow_remote import folder, run

probe='''
import os,json,datetime as dt,uuid
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db import transaction
from django.db.models import Q
from entsoe_api.flows_ui import to_rows,to_flow_records
from entsoe_api.models import PhysicalFlow
source=json.loads(Path('/tmp/hu-ui-20261130-comparison.json').read_text())
records=to_flow_records(list(to_rows(source)))
if not records or any(r['resolution']!='PT60M' or '10YHU-MAVIR----U' not in (r['out_domain_eic'],r['in_domain_eic']) for r in records):
    raise RuntimeError('Expected a verified HU hourly-only import')
covered=Q(pk__in=[])
with transaction.atomic():
    for r in records:
        stored=PhysicalFlow.objects.select_for_update().get(datetime_utc=r['datetime_utc'],out_domain_eic=r['out_domain_eic'],in_domain_eic=r['in_domain_eic'])
        if stored.resolution!=r['resolution'] or stored.quantity_mw!=r['quantity_mw']:
            raise RuntimeError('Hourly source record changed; refusing deletion')
        covered |= Q(out_domain_eic=r['out_domain_eic'],in_domain_eic=r['in_domain_eic'],datetime_utc__gte=r['datetime_utc'],datetime_utc__lt=r['datetime_utc']+dt.timedelta(hours=1))
    candidates=PhysicalFlow.objects.select_for_update().filter(covered,resolution='PT15M')
    removed=list(candidates.values())
    backup=Path('/tmp/hu-quarterhour-backup-20261130-'+uuid.uuid4().hex+'.json')
    backup.write_text(json.dumps({'reason':'PT15M rows overlapping verified HU hourly UI readings','rows':removed},default=str),encoding='utf-8')
    ids=[r['id'] for r in removed]
    deleted,details=PhysicalFlow.objects.filter(pk__in=ids,resolution='PT15M').delete()
    if deleted!=len(ids):
        raise RuntimeError('Unexpected deletion count; rolling back')
    if PhysicalFlow.objects.filter(covered,resolution='PT15M').exists():
        raise RuntimeError('Overlapping PT15M readings remain; rolling back')
    for r in records:
        stored=PhysicalFlow.objects.get(datetime_utc=r['datetime_utc'],out_domain_eic=r['out_domain_eic'],in_domain_eic=r['in_domain_eic'])
        if stored.quantity_mw!=r['quantity_mw'] or stored.resolution!='PT60M':
            raise RuntimeError('Hourly reading changed; rolling back')
print(json.dumps({'deleted_quarterhour_readings':deleted,'hourly_readings_verified':len(records),'backup':str(backup),'scope':'HU borders and hours covered by the latest verified import'}),flush=True)
latest=max(r['datetime_utc'] for r in records)
rows=PhysicalFlow.objects.filter(Q(country_from_id='HU')|Q(country_to_id='HU'),datetime_utc__gte=latest,datetime_utc__lt=latest+dt.timedelta(hours=1))
print('LATEST_HOUR',json.dumps({'start_utc':str(latest),'rows':rows.count(),'PT15M':rows.filter(resolution='PT15M').count(),'PT60M':rows.filter(resolution='PT60M').count()}),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
