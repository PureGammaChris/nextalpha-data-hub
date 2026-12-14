import unittest
from unittest.mock import patch

from scripts import reconcile_wss_rest_klines as reconcile


class ReconcileIntervalTests(unittest.IsolatedAsyncioTestCase):
    async def test_monthly_and_minute_reach_distinct_consumers(self):
        argv = [
            "reconcile", "--intervals", " 1M, 1m ",
            "--symbols-1m", "AAA", "--symbols-1h", "BBB",
        ]
        with (
            patch("sys.argv", argv),
            patch.object(reconcile, "fetch_symbols", return_value=["AAA", "BBB"]),
            patch.object(reconcile, "fetch_server_time_offset", return_value={}),
            patch.object(reconcile, "consume_interval") as consume,
            patch("builtins.print"),
        ):
            await reconcile.main_async()

        self.assertEqual(
            [(call.args[1], call.args[2]) for call in consume.await_args_list],
            [("1M", ["BBB"]), ("1m", ["AAA"])],
        )

    def test_default_intervals_and_hour_alias(self):
        with patch("sys.argv", ["reconcile"]):
            self.assertEqual(reconcile.parse_args().intervals, ["1m", "1h"])
        with patch("sys.argv", ["reconcile", "--intervals", " 1H, ,5m "]):
            self.assertEqual(reconcile.parse_args().intervals, ["1h", "5m"])
