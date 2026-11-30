set -e
test -f /tmp/entsoe-ui-schedule-cba3b03-build.ok
docker compose up -d --no-deps --timeout 30 celery_flows_ui celery_beat
docker compose exec -T celery_flows_ui python -c 'import os,json; from pathlib import Path; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from django.conf import settings; from entsoe_api.tasks import fetch_flows_ui_task; s=settings.CELERY_BEAT_SCHEDULE["fetch_flows_ui_quarter_hourly"]; assert s["schedule"].minute=={0,15,30,45}; assert settings.ENTSOE_A11_FLOWS_ENABLED is False; r=fetch_flows_ui_task.apply_async(); Path("/tmp/ui-flow-schedule-test-task-id").write_text(r.id); print(json.dumps({"task_id":r.id,"queue":s["options"]["queue"],"minutes":sorted(s["schedule"].minute),"timezone":settings.CELERY_TIMEZONE,"legacy_a11_enabled":settings.ENTSOE_A11_FLOWS_ENABLED}))'
docker compose ps
