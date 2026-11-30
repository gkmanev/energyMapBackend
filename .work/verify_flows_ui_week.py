import shlex
from flow_remote import folder, run

probe='''
import os,json
from pathlib import Path
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from entsoe_api.models import PhysicalFlow
from entsoe_api.flows_ui import to_flow_records,to_rows
from entsoe_api.helper import _eic_to_country_iso_map
root=Path('/tmp/entsoe-ui-week-20261124-20261130')
results=json.loads((root/'results.json').read_text())
assert len(results)==7 and not any('error' in r for r in results),'Week not fully imported'
mapping=_eic_to_country_iso_map()
codes=set()
for path in root.glob('2026-11-*.json'):
    for r in to_flow_records(list(to_rows(json.loads(path.read_text())))):
        codes.update([r['out_domain_eic'],r['in_domain_eic']])
print(json.dumps({'days':len(results),'verified_source_records':sum(r['verified_records'] for r in results),'mismatches':sum(r['mismatches'] for r in results),'quarterhour_rows_in_database':PhysicalFlow.objects.filter(resolution='PT15M').count(),'source_area_codes_without_country_mapping':sorted(codes-mapping.keys()),'per_day':results}),flush=True)
'''
run('cd '+shlex.quote(folder())+' && test -f /tmp/entsoe-ui-week-20261124-20261130.ok && docker compose exec -T web python -c '+shlex.quote(probe))
