"""Read-only audit of configured countries and unmapped source flow areas."""
import shlex
from flow_remote import folder, run

probe='''
import os,json
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.conf import settings
from django.db import connection
from django.db.models import Q,Count,Min,Max
from entsoe_api.models import Country,PhysicalFlow
from entsoe_api.helper import _eic_to_country_iso_map
mapping=_eic_to_country_iso_map()
table=connection.ops.quote_name(PhysicalFlow._meta.db_table)
with connection.cursor() as c:
    c.execute('SELECT country,COUNT(*),MIN(datetime_utc),MAX(datetime_utc) FROM (SELECT country_from_id AS country,datetime_utc FROM '+table+' UNION ALL SELECT country_to_id AS country,datetime_utc FROM '+table+') AS f WHERE country IS NOT NULL GROUP BY country ORDER BY country')
    coverage={r[0]:{'endpoint_readings':r[1],'earliest':r[2],'latest':r[3]} for r in c.fetchall()}
countries=list(Country.objects.values('iso_code','name').order_by('iso_code'))
configured=set(settings.ENTSOE_COUNTRY_TO_EICS)
print('NO_LINKED_FLOW_DATA',json.dumps([{'country':r['iso_code'],'name':r['name'],'configured':r['iso_code'] in configured} for r in countries if r['iso_code'] not in coverage]),flush=True)
print('CONFIGURED_WITHOUT_COUNTRY_ROW',json.dumps(sorted(configured-{r['iso_code'] for r in countries})),flush=True)
unmapped={}
for codefield,countryfield in [('out_domain_eic','country_from_id'),('in_domain_eic','country_to_id')]:
    for r in PhysicalFlow.objects.filter(**{countryfield+'__isnull':True}).values(codefield).annotate(rows=Count('pk'),nonzero=Count('pk',filter=~Q(quantity_mw=0)),earliest=Min('datetime_utc'),latest=Max('datetime_utc')):
        code=r[codefield]
        info=unmapped.setdefault(code,{'endpoint_readings':0,'nonzero_readings':0,'earliest':r['earliest'],'latest':r['latest'],'settings_mapping':mapping.get(code)})
        info['endpoint_readings']+=r['rows'];info['nonzero_readings']+=r['nonzero']
        info['earliest']=min(info['earliest'],r['earliest']);info['latest']=max(info['latest'],r['latest'])
print('UNMAPPED_SOURCE_AREAS',json.dumps(unmapped,default=str),flush=True)
print('COUNTRY_COVERAGE',json.dumps(coverage,default=str),flush=True)
print('CONFIGURED_COUNTRIES',json.dumps(sorted(configured)),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
