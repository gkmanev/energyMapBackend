set -e
git status --short --untracked-files=no
git pull --ff-only origin main
git log -1 --format='%h %s'
df -h .
nohup sh -c 'if docker compose build web celery_beat celery_gb_data >/tmp/entsoe-gb-4e07022-build.log 2>&1; then touch /tmp/entsoe-gb-4e07022-build.ok; else touch /tmp/entsoe-gb-4e07022-build.failed; fi' >/tmp/entsoe-gb-4e07022-launcher.log 2>&1 </dev/null &
echo BUILD_PID=$!
