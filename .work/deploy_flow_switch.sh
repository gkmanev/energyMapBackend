set -e
git status --short --untracked-files=no
git pull --ff-only origin main
git log -1 --format='%h %s'
nohup sh -c 'if docker compose build web celery_worker celery_beat >/tmp/entsoe-flow-switch-ebe58cc-build.log 2>&1; then touch /tmp/entsoe-flow-switch-ebe58cc-build.ok; else touch /tmp/entsoe-flow-switch-ebe58cc-build.failed; fi' >/tmp/entsoe-flow-switch-ebe58cc-launcher.log 2>&1 </dev/null &
echo BUILD_PID=$!
