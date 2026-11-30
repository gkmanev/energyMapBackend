"""Stop only the explicitly retired production A11 flow ingestion."""
import shlex
from flow_remote import folder, run

disable_schedule = '''
from pathlib import Path
p=Path('data_api/settings.py')
text=p.read_text()
marker='# A11 flow ingestion stopped explicitly on 2026-11-30'
if marker not in text:
    backup=p.with_name('settings.py.before-stop-a11-20261130')
    if not backup.exists(): backup.write_text(text)
    text += "\\n" + marker + "\\nENTSOE_A11_FLOWS_ENABLED = False\\nCELERY_BEAT_SCHEDULE = {k:v for k,v in CELERY_BEAT_SCHEDULE.items() if v.get('task') not in {'entsoe_api.tasks.fetch_flows_hourly_task','entsoe_api.tasks.fetch_flows_bg_task','entsoe_api.tasks.fetch_flow_border_task'}}\\n"
    compile(text,str(p),'exec')
    p.write_text(text)
print('Beat container: legacy flow schedule disabled')
'''
cleanup='''
import os,json
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from data_api.celery import app
from django.conf import settings
from redis import Redis
names={'entsoe_api.tasks.fetch_flows_hourly_task','entsoe_api.tasks.fetch_flow_border_task','entsoe_api.tasks.fetch_flows_bg_task'}
inspector=app.control.inspect(timeout=5)
revoked=set()
for state,items in [('active',inspector.active() or {}),('reserved',inspector.reserved() or {})]:
    for tasks in items.values():
        for task in tasks:
            if task.get('name') in names:
                app.control.revoke(task['id'],terminate=(state=='active'),signal='SIGTERM')
                revoked.add(task['id'])
print('Legacy tasks revoked:',len(revoked),flush=True)
redis=Redis.from_url(settings.CELERY_BROKER_URL,socket_timeout=10,socket_connect_timeout=10)
removed=0
for priority in [0,3,6,9]:
    key='celery' if priority==0 else 'celery'+chr(6)+chr(22)+str(priority)
    for raw in redis.lrange(key,0,-1):
        message=json.loads(raw)
        headers=message.get('headers',{})
        if headers.get('task') in names:
            app.control.revoke(headers['id'],terminate=True,signal='SIGTERM')
            removed+=redis.lrem(key,1,raw)
redis.close()
print('Legacy messages removed from shared queue:',removed,flush=True)
with app.connection_for_write() as connection:
    for name in ['flows','flows_dispatch']:
        queue=connection.SimpleQueue(name)
        try: print('Purged dedicated queue',name,queue.clear(),flush=True)
        finally: queue.close()
'''

verify='''
import os
os.environ.setdefault('DJANGO_SETTINGS_MODULE','data_api.settings')
import django
django.setup()
from django.conf import settings
print('Legacy flow schedules remaining:',[k for k,v in settings.CELERY_BEAT_SCHEDULE.items() if v.get('task') in {'entsoe_api.tasks.fetch_flows_hourly_task','entsoe_api.tasks.fetch_flow_border_task','entsoe_api.tasks.fetch_flows_bg_task'}])
'''

command = '\n'.join([
    'set -e',
    'cd '+shlex.quote(folder()),
    'docker compose ps',
    'flow_ids=$(docker compose ps -q celery_flows celery_flows_dispatch)',
    'if [ -n "$flow_ids" ]; then docker update --restart=no $flow_ids; fi',
    'docker compose stop -t 100 celery_flows_dispatch celery_flows',
    'docker compose exec -T -u root celery_beat python -c '+shlex.quote(disable_schedule),
    'docker compose restart celery_beat',
    'docker compose exec -T web python -c '+shlex.quote(cleanup),
    'docker compose exec -T celery_beat python -c '+shlex.quote(verify),
    'docker compose ps -a',
])
run(command)
