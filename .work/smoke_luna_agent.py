"""Live integration check; never prints API credentials or response internals."""
import datetime as dt
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'data_api.settings')
import django
django.setup()

from django.conf import settings
from entsoe_api.agent import run_energy_agent
from entsoe_api.chart_query import parse_chart_query, call_model_for_data_analysis

print('Configured model:', settings.OPENAI_CHAT_MODEL, flush=True)
try:
    now = dt.datetime(2026, 12, 2, 12, tzinfo=dt.timezone.utc)
    result = run_energy_agent('Plot Poland solar generation for yesterday as a line chart.', now_utc=now)
    assert len(result.charts) == 1, 'Expected one chart'
    assert result.charts[0]['countries'] == ['PL']
    assert result.charts[0]['chart_type'] == 'line'
    print('PASS: tool call and result round trip', flush=True)
    followup = run_energy_agent('Make it a bar chart.', history=result.new_messages, now_utc=now)
    assert followup.charts[0]['chart_type'] == 'bar'
    assert followup.charts[0]['countries'] == ['PL']
    assert followup.charts[0]['start_utc'] == result.charts[0]['start_utc']
    print('PASS: conversation follow-up', flush=True)
    parsed = parse_chart_query('Show solar generation for PL yesterday', now_utc=now)
    assert parsed.query is not None and parsed.query.country == 'PL'
    print('PASS: structured query analysis', flush=True)
    analysis = call_model_for_data_analysis(
        'What is the average of these two daily prices?',
        [{'date': '2026-12-01', 'price': 70}, {'date': '2026-12-02', 'price': 90}],
        data_description='Synthetic smoke-test prices in EUR/MWh; not actual market data.',
    )
    assert '80' in analysis
    print('PASS: data analysis', flush=True)
except Exception as exc:
    print('FAIL:', type(exc).__name__, str(exc) if isinstance(exc, (ValueError, AssertionError)) else 'Live check failed', flush=True)
    sys.exit(1)
