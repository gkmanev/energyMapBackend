import csv
import tempfile
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase

from .management.commands.eso_live import EsoClient, parse_live


class EsoLiveCommandTests(SimpleTestCase):
    def test_parser_keeps_generation_load_pumps_and_percentages(self):
        self.assertEqual(parse_live([
            ["АЕЦ 26,40%", "2035,66"], ["Товар на РБ", 5000], ["Помпи", 150],
        ]), {"nuclear": 2035.66, "nuclear_pct": 26.4, "load_bulgaria": 5000, "pumps": 150})

    @patch("entsoe_api.management.commands.eso_live.requests.Session")
    def test_session_uses_navigation_headers_then_recovers_expired_live_session(self, session_class):
        def response(status, payload=None):
            result = Mock(status_code=status)
            result.json.return_value = payload
            return result

        session = session_class.return_value
        session.get.side_effect = [
            response(200), response(204), response(403),
            response(200), response(204), response(200, [["ФЕЦ", 0]]),
        ]
        client = EsoClient()
        self.assertEqual(client.live(), {"solar": 0})
        self.assertEqual(session.get.call_args_list[0].kwargs["headers"]["Sec-Fetch-Mode"], "navigate")
        self.assertIn("?tovar&start_live_session=1&_", session.get.call_args_list[1].args[0])

    @patch("entsoe_api.management.commands.eso_live.EsoClient")
    def test_snapshot_prints_values_and_closes_session(self, client_class):
        client_class.return_value.live.return_value = {"solar": 125, "load_bulgaria": 5000}
        out = StringIO()
        call_command("eso_live", stdout=out)
        self.assertIn("solar", out.getvalue())
        self.assertIn("5000", out.getvalue())
        client_class.return_value.s.close.assert_called_once()

    @patch("entsoe_api.management.commands.eso_live.EsoClient")
    def test_forecast_writes_requested_csv(self, client_class):
        client_class.return_value.forecast.return_value = [{"name": "02.12.2026", "data": [100, 200]}]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "load.csv"
            call_command("eso_live", forecast=True, out=str(path), stdout=StringIO())
            with path.open(encoding="utf-8", newline="") as handle:
                self.assertEqual(list(csv.reader(handle)), [
                    ["date", "hour", "load_mw"], ["02.12.2026", "1", "100"], ["02.12.2026", "2", "200"],
                ])
        client_class.return_value.live.assert_not_called()
        client_class.return_value.s.close.assert_called_once()

    def test_invalid_poll_interval_is_rejected(self):
        with self.assertRaisesMessage(CommandError, "greater than zero"):
            call_command("eso_live", poll=0, stdout=StringIO())
