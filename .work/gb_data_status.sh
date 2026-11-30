tail -n 15 /tmp/entsoe-gb-4e07022-backfill.log
for result in ok failed; do if test -f /tmp/entsoe-gb-4e07022-backfill.$result; then echo BACKFILL_RESULT=$result; fi; done
docker compose logs --tail 15 celery_gb_data
