set -e
test -f /tmp/entsoe-gb-4e07022-build.ok
docker compose up -d --no-deps --timeout 90 web celery_beat celery_gb_data
docker compose exec -T celery_gb_data python -c 'import os,json; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from django.conf import settings; from entsoe_api.tasks import fetch_gb_weather_task; assert settings.ENTSOE_A11_FLOWS_ENABLED is False; schedules={k:str(v["schedule"]) for k,v in settings.CELERY_BEAT_SCHEDULE.items() if k.startswith("fetch_gb_")}; assert len(schedules)==2; r=fetch_gb_weather_task.apply_async(); print(json.dumps({"schedules":schedules,"weather_task":r.id,"legacy_a11_enabled":settings.ENTSOE_A11_FLOWS_ENABLED}))'
docker compose ps web celery_beat celery_gb_data celery_flows_ui
