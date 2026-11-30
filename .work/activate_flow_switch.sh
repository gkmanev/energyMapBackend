set -e
test -f /tmp/entsoe-flow-switch-ebe58cc-build.ok
docker compose run --rm --no-deps web python -c 'import os; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from django.conf import settings; assert settings.ENTSOE_A11_FLOWS_ENABLED is False; assert not any(v.get("task")=="entsoe_api.tasks.fetch_flows_hourly_task" for v in settings.CELERY_BEAT_SCHEDULE.values()); print("Legacy A11 importer disabled in new image")'
docker compose up -d --no-deps --timeout 90 web celery_worker celery_beat
docker compose ps
