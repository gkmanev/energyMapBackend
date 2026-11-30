set -e
git pull --ff-only origin main
git log -1 --format='%h %s'
nohup sh -c 'if docker compose build celery_flows_ui celery_beat >/tmp/entsoe-ui-schedule-cba3b03-build.log 2>&1; then touch /tmp/entsoe-ui-schedule-cba3b03-build.ok; else touch /tmp/entsoe-ui-schedule-cba3b03-build.failed; fi' >/tmp/entsoe-ui-schedule-cba3b03-launcher.log 2>&1 </dev/null &
echo BUILD_PID=$!
