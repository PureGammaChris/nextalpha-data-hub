import unittest
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from nextalpha_market_watcher.app import App
from nextalpha_market_watcher.config import AppConfig, WebSocketPushConfig
from nextalpha_market_watcher.models import ClosedKline


HOUR_MS = 3_600_000


def candle(symbol: str, interval: str, close_ms: int, source: str) -> ClosedKline:
    price = Decimal("1")
    return ClosedKline(
        symbol=symbol,
        interval=interval,
        open_time_ms=close_ms - HOUR_MS + 1,
        close_time_ms=close_ms,
        open_price=price,
        high_price=price,
        low_price=price,
        close_price=price,
        volume=price,
        quote_volume=price,
        event_time_ms=close_ms + 1,
        ingest_time_ms=close_ms + 2,
        source=source,
    )


class FullMarketBatchTest(unittest.IsolatedAsyncioTestCase):
    async def test_restart_ignores_backfill_for_already_published_close(self):
        initial_close_ms = HOUR_MS - 1
        next_close_ms = initial_close_ms + HOUR_MS
        cfg = AppConfig(service_mode="klines", websocket=WebSocketPushConfig(klines_major_symbols=[]))
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)

        async def stream(symbols, *, interval, **_kwargs):
            after_refresh = "SUIUSDT" in symbols
            for symbol in symbols:
                yield candle(symbol, interval, initial_close_ms, "rest" if after_refresh else "ws")
            if after_refresh:
                for symbol in symbols:
                    yield candle(symbol, interval, next_close_ms, "ws")

        with patch.object(app._binance, "iter_closed_klines", stream):
            await app._run_ingestion(["ADAUSDT", "DOTUSDT"])
            await app._run_ingestion(["ADAUSDT", "SUIUSDT"])

        _, close_ms, rows, *_ = app._publish_queue.get_nowait()
        self.assertEqual(close_ms, initial_close_ms)
        self.assertEqual(set(rows), {"ADAUSDT", "DOTUSDT"})
        _, close_ms, rows, *_ = app._publish_queue.get_nowait()
        self.assertEqual(close_ms, next_close_ms)
        self.assertEqual(set(rows), {"ADAUSDT", "SUIUSDT"})
        self.assertTrue(app._publish_queue.empty())

    async def test_in_flight_rest_repair_cannot_complete_replacement_batch(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(klines_full_batch_only=True, klines_rest_repair_delay_ms=100),
        )
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        ws_row = candle("ADAUSDT", "1h", close_ms, "ws")
        await app._reset_full_klines_batch_state(["ADAUSDT", "DOTUSDT"])
        await app._add_full_topic_kline(ws_row)

        async def fetch_closed(_client, symbol, interval, close_time_ms):
            if symbol == "DOTUSDT":
                await app._reset_full_klines_batch_state(["ADAUSDT", "SUIUSDT"])
                await app._add_full_topic_kline(ws_row)
            return candle(symbol, interval, close_time_ms, "rest")

        with patch.object(app._binance, "fetch_exact_closed_kline_rest", side_effect=fetch_closed):
            await app._try_rest_repair_for_waiting_batches(ws_row.ingest_time_ms + 100)
            self.assertTrue(app._publish_queue.empty())
            await app._try_rest_repair_for_waiting_batches(ws_row.ingest_time_ms + 200)

        _, published_close, rows, *_ = app._publish_queue.get_nowait()
        self.assertEqual(published_close, close_ms)
        self.assertEqual(set(rows), {"ADAUSDT", "SUIUSDT"})
        self.assertTrue(app._publish_queue.empty())

    async def test_full_batch_repair_continues_past_the_normal_publish_ratio(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_full_batch_only=True,
                klines_min_publish_ratio=0.5,
                klines_rest_repair_delay_ms=100,
            ),
        )
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        symbols = ["ADAUSDT", "DOTUSDT", "SUIUSDT"]
        await app._reset_full_klines_batch_state(symbols)
        for symbol in symbols[:2]:
            ws_row = candle(symbol, "1h", close_ms, "ws")
            await app._add_full_topic_kline(ws_row)

        rest_row = candle("SUIUSDT", "1h", close_ms, "rest")
        with patch.object(app._binance, "fetch_exact_closed_kline_rest", return_value=rest_row) as fetch:
            await app._try_rest_repair_for_waiting_batches(rest_row.ingest_time_ms + 100)

        fetch.assert_awaited_once()
        _, published_close, rows, *_ = app._publish_queue.get_nowait()
        self.assertEqual(published_close, close_ms)
        self.assertEqual(set(rows), set(symbols))

    async def test_full_batch_repair_honors_timeout_before_allowing_missing_symbols(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_full_batch_only=True,
                klines_min_publish_ratio=0.5,
                klines_rest_repair_delay_ms=100,
                klines_full_batch_max_wait_ms=1_000,
                klines_max_missing_symbols=1,
            ),
        )
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        await app._reset_full_klines_batch_state(["ADAUSDT", "DOTUSDT", "ETHUSDT", "SUIUSDT"])
        ws_row = candle("ADAUSDT", "1h", close_ms, "ws")
        await app._add_full_topic_kline(ws_row)
        rest_rows = {"DOTUSDT": candle("DOTUSDT", "1h", close_ms, "rest")}

        async def fetch_closed(_client, symbol, _interval, _close_time_ms):
            return rest_rows.get(symbol)

        with patch.object(app._binance, "fetch_exact_closed_kline_rest", side_effect=fetch_closed):
            await app._try_rest_repair_for_waiting_batches(ws_row.ingest_time_ms + 100)
            self.assertTrue(app._publish_queue.empty())
            rest_rows["ETHUSDT"] = candle("ETHUSDT", "1h", close_ms, "rest")
            await app._try_rest_repair_for_waiting_batches(ws_row.ingest_time_ms + 1_000)

        _, published_close, rows, *_ = app._publish_queue.get_nowait()
        self.assertEqual(published_close, close_ms)
        self.assertEqual(set(rows), {"ADAUSDT", "DOTUSDT", "ETHUSDT"})
