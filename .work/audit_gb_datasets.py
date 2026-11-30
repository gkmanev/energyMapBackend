"""Inspect GB dataset coverage and missing country links without writes."""
import shlex
from flow_remote import folder, run

probe='''
import os,json
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.db.models import Count,Min,Max,Q
from entsoe_api import models
for name,field in [('CountryPricePoint','datetime_utc'),('CountryGenerationByType','datetime_utc'),('CountryResGenerationByType','datetime_utc'),('CountryGenerationForecastByType','datetime_utc'),('CountryCapacitySnapshot','valid_from_utc'),('CountryTiltedIrradiancePoint','datetime_utc'),('CountryWindSpeedPoint','datetime_utc')]:
    model=getattr(models,name)
    q=model.objects.filter(country_id='GB')
    report=q.aggregate(rows=Count('pk'),earliest=Min(field),latest=Max(field))
    if name=='CountryPricePoint': report['currencies']=list(q.values_list('currency',flat=True).distinct())
    if name in ['CountryGenerationByType','CountryResGenerationByType','CountryGenerationForecastByType']: report['types']=list(q.values_list('psr_type','psr_name').distinct())
    print(name,json.dumps(report,default=str),flush=True)
print('GB_FLOWS',json.dumps(models.PhysicalFlow.objects.filter(Q(country_from_id='GB')|Q(country_to_id='GB')).aggregate(rows=Count('pk'),earliest=Min('datetime_utc'),latest=Max('datetime_utc')),default=str),flush=True)
print('GB_COUNTRY',json.dumps(list(models.Country.objects.filter(iso_code__in=['GB','UK']).values())),flush=True)
'''
run('cd '+shlex.quote(folder())+' && docker compose exec -T web python -c '+shlex.quote(probe))
