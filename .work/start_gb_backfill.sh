set -e
nohup sh -c 'if docker compose exec -T celery_gb_data python -u -c '\''import os; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from django.core.management import call_command; from entsoe_api.tasks import _flow_redis; r=_flow_redis(); lock=r.lock("entsoe:gb:data:refresh", timeout=1800, blocking_timeout=70); assert lock.acquire(), "GB refresh already active"; print("GB backfill lock acquired",flush=True)
try:
    call_command("fetch_gb_data", start="2026-09-01", end="2026-12-01")
finally:
    lock.release(); r.close()
'\'' >/tmp/entsoe-gb-4e07022-backfill.log 2>&1; then touch /tmp/entsoe-gb-4e07022-backfill.ok; else touch /tmp/entsoe-gb-4e07022-backfill.failed; fi' >/tmp/entsoe-gb-4e07022-backfill-launcher.log 2>&1 </dev/null &
echo BACKFILL_PID=$!
