set -e
mkdir -p "$HOME/flow-backups"
docker compose cp web:/tmp/flows-before-20261124CET-7f371c43f942403abd0523cc3ef181b7.jsonl.gz "$HOME/flow-backups/flows-before-20261124CET-7f371c43f942403abd0523cc3ef181b7.jsonl.gz"
gzip -t "$HOME/flow-backups/flows-before-20261124CET-7f371c43f942403abd0523cc3ef181b7.jsonl.gz"
ls -lh "$HOME/flow-backups/flows-before-20261124CET-7f371c43f942403abd0523cc3ef181b7.jsonl.gz"
docker compose exec -T web python -c 'import os; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from entsoe_api.models import PhysicalFlow; from django.db.models import Min; print("Older flow records remaining:",PhysicalFlow.objects.filter(datetime_utc__lt="2026-11-23T23:00:00Z").count()); print("Earliest retained:",PhysicalFlow.objects.aggregate(earliest=Min("datetime_utc")))'
