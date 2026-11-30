"""Read-only historical coverage of production physical flows."""
import shlex
from flow_remote import folder, run

probe='''
import os,json
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db import connection
from django.db.models import Min,Max,Count
from entsoe_api.models import PhysicalFlow
print('OVERALL',json.dumps(PhysicalFlow.objects.aggregate(earliest=Min('datetime_utc'),latest=Max('datetime_utc'),rows=Count('pk')),default=str),flush=True)
table=connection.ops.quote_name(PhysicalFlow._meta.db_table)
with connection.cursor() as cursor:
    cursor.execute('SELECT country, MIN(datetime_utc), MAX(datetime_utc) FROM (SELECT country_from_id AS country, datetime_utc FROM '+table+' UNION ALL SELECT country_to_id AS country, datetime_utc FROM '+table+') AS flows WHERE country IS NOT NULL GROUP BY country ORDER BY MIN(datetime_utc), country')
    rows=[{'country':r[0],'earliest':r[1],'latest':r[2]} for r in cursor.fetchall()]
print('BY_COUNTRY',json.dumps(rows,default=str),flush=True)
earliest=list(PhysicalFlow.objects.order_by('datetime_utc','pk').values('datetime_utc','country_from_id','country_to_id','out_domain_eic','in_domain_eic','resolution','quantity_mw')[:5])
print('FIRST_READINGS',json.dumps(earliest,default=str),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
