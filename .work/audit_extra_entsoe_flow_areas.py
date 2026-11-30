"""Query omitted ENTSO-E areas and compare with stored data; no writes."""
import shlex
from flow_remote import folder, run

probe='''
import os,json,datetime as dt
from collections import Counter
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from entsoe_api.flows_ui import fetch_day,to_rows,day_request
from entsoe_api.models import PhysicalFlow,Country
areas={'DE_LU':'BZN|10Y1001A1001A82H','IE_SEM':'BZN|10Y1001A1001A59C','LU_CONTROL':'CTA|10YLU-CEGEDEL-NQ','IT_CALABRIA':'BZN|10Y1001C--00096J','IT_SACOAC':'BZN|10Y1001A1001A885','IT_SACODC':'BZN|10Y1001A1001A893','GB_IFA':'BZN|10Y1001C--00098F','GB_IFA2':'BZN|17Y0000009369493','GB_ELECLINK':'BZN|11Y0-0000-0265-K','UA_IPS':'BZN|10Y1001C--000182','RU':'BZN|10Y1001A1001A49F','AM':'BZN|10Y1001A1001B004','AZ':'BZN|10Y1001A1001B05V','BY':'BZN|10Y1001A1001A51S','CY':'BZN|10YCY-1001A0003J'}
day=dt.date(2026,11,29)
data=fetch_day(day,list(areas.values()),timeout=90)
rows=[r for r in to_rows(data) if r['EXPORT_FLOW'] is not None]
window=day_request(day,[])['dateTimeRange']
stored={(r['datetime_utc'],r['out_domain_eic'],r['in_domain_eic']) for r in PhysicalFlow.objects.filter(datetime_utc__gte=window['from'],datetime_utc__lt=window['to']).values('datetime_utc','out_domain_eic','in_domain_eic')}
source={}
for r in rows:
    key=(dt.datetime.fromisoformat(r['utc_start'].replace('Z','+00:00')),r['from_area'].split('|')[-1],r['to_area'].split('|')[-1])
    source[key]=r
missing={k:r for k,r in source.items() if k not in stored}
print('EXTRA_AREA_SOURCE_CHECK',json.dumps({'day':str(day),'requested_areas':len(areas),'returned_series':len(data['instanceList']),'published_readings':len(source),'readings_not_in_database':len(missing),'missing_pairs':dict(Counter(k[1]+' -> '+k[2] for k in missing)),'requested_area_coverage':{name:{'published_readings':sum(r['from_area']==area or r['to_area']==area for r in rows),'nonzero_readings':sum((r['from_area']==area or r['to_area']==area) and r['EXPORT_FLOW']!=0 for r in rows)} for name,area in areas.items()},'country_rows':{iso:Country.objects.filter(pk=iso).exists() for iso in ['DE','LU','IE','IT','GB','UA','RU','AM','AZ','BY','CY']}}),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
