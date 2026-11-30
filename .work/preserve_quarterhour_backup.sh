set -e
mkdir -p "$HOME/flow-backups"
docker compose cp web:/tmp/all-quarterhour-flows-20261130T090743Z-b9da8156b3f9485e8b43645713ef8366.jsonl.gz "$HOME/flow-backups/all-quarterhour-flows-20261130T090743Z-b9da8156b3f9485e8b43645713ef8366.jsonl.gz"
gzip -t "$HOME/flow-backups/all-quarterhour-flows-20261130T090743Z-b9da8156b3f9485e8b43645713ef8366.jsonl.gz"
ls -lh "$HOME/flow-backups/all-quarterhour-flows-20261130T090743Z-b9da8156b3f9485e8b43645713ef8366.jsonl.gz"
docker compose exec -T web python -c 'import os; os.environ.setdefault("DJANGO_SETTINGS_MODULE","data_api.settings"); import django; django.setup(); from entsoe_api.models import PhysicalFlow; print("Quarter-hour rows remaining:",PhysicalFlow.objects.filter(resolution="PT15M").count()); print("Hourly rows:",PhysicalFlow.objects.filter(resolution="PT60M").count())'
