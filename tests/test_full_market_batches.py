import asyncio
import unittest
from dataclasses import replace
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

    async def test_waited_tolerant_batch_flushes_during_slow_rest_repair(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_full_batch_only=True,
                klines_max_missing_symbols=1,
                klines_full_batch_max_wait_ms=1_000,
                klines_rest_repair_delay_ms=100,
            ),
        )
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        older_close_ms = HOUR_MS - 1
        later_close_ms = 2 * HOUR_MS - 1
        await app._reset_full_klines_batch_state(["ADAUSDT", "DOTUSDT", "SUIUSDT"])
        await app._add_full_topic_kline(candle("ADAUSDT", "1h", older_close_ms, "ws"))
        stop = asyncio.Event()
        ticks = asyncio.Queue()
        repair_started = asyncio.Event()
        repair_finished = asyncio.Event()

        async def wait_for_tick(_seconds):
            await ticks.get()

        async def fetch_closed(_client, _symbol, _interval, close_time_ms):
            self.assertEqual(close_time_ms, older_close_ms)
            repair_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                repair_finished.set()

        with (
            patch.object(asyncio, "sleep", wait_for_tick),
            patch.object(app._binance, "fetch_exact_closed_kline_rest", side_effect=fetch_closed),
        ):
            flush_task = asyncio.create_task(app._run_klines_stale_flush(stop))
            try:
                ticks.put_nowait(None)
                await asyncio.wait_for(repair_started.wait(), timeout=1)
                for symbol in ("ADAUSDT", "DOTUSDT"):
                    await app._add_full_topic_kline(candle(symbol, "1h", later_close_ms, "ws"))
                ticks.put_nowait(None)
                _, published_close, rows, *_ = await asyncio.wait_for(app._publish_queue.get(), timeout=1)
                self.assertEqual(published_close, later_close_ms)
                self.assertEqual(set(rows), {"ADAUSDT", "DOTUSDT"})
                self.assertFalse(repair_finished.is_set())

                stop.set()
                ticks.put_nowait(None)
                await asyncio.wait_for(flush_task, timeout=1)
                self.assertTrue(repair_finished.is_set())
            finally:
                flush_task.cancel()
                await asyncio.gather(flush_task, return_exceptions=True)

    async def test_stop_drains_a_repaired_batch_waiting_for_publish_capacity(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(klines_full_batch_only=True, klines_rest_repair_delay_ms=100),
        )
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        await app._reset_full_klines_batch_state(["ADAUSDT", "DOTUSDT"])
        await app._add_full_topic_kline(candle("ADAUSDT", "1h", close_ms, "ws"))
        rest_row = candle("DOTUSDT", "1h", close_ms, "rest")
        app._publish_queue = queue = asyncio.Queue(maxsize=1)
        queue.put_nowait("earlier batch")
        putting = asyncio.Event()
        stop = asyncio.Event()
        stopping = asyncio.Event()
        ticks = asyncio.Queue()
        put = queue.put

        async def wait_for_capacity(item):
            putting.set()
            await put(item)

        async def wait_for_tick(_seconds):
            await ticks.get()
            if stop.is_set():
                stopping.set()

        with (
            patch.object(asyncio, "sleep", wait_for_tick),
            patch.object(queue, "put", wait_for_capacity),
            patch.object(app._binance, "fetch_exact_closed_kline_rest", return_value=rest_row),
        ):
            flush_task = asyncio.create_task(app._run_klines_stale_flush(stop))
            try:
                ticks.put_nowait(None)
                await asyncio.wait_for(putting.wait(), timeout=1)
                stop.set()
                ticks.put_nowait(None)
                await asyncio.wait_for(stopping.wait(), timeout=1)
                self.assertEqual(queue.get_nowait(), "earlier batch")
                queue.task_done()
                await asyncio.wait_for(flush_task, timeout=1)
            finally:
                flush_task.cancel()
                await asyncio.gather(flush_task, return_exceptions=True)
        self.assertEqual(queue.qsize(), 1)
        _, published_close, rows, *_ = queue.get_nowait()
        self.assertEqual(published_close, close_ms)
        self.assertEqual(set(rows), {"ADAUSDT", "DOTUSDT"})
        queue.task_done()
        self.assertFalse(app._rest_repairing_batches)

    async def test_stop_drains_publish_then_latency_after_the_last_batch(self):
        cfg = AppConfig(service_mode="klines", websocket=WebSocketPushConfig(klines_major_symbols=[]))
        ws = AsyncMock()
        app = App(cfg, klines_ws=ws)
        stop = asyncio.Event()
        close_ms = HOUR_MS - 1
        event = {"close_time_ms": str(close_ms)}
        stages = []
        heartbeat_started = asyncio.Event()
        run_heartbeat = app._run_heartbeat

        async def serve(done):
            await done.wait()
            stages.append("closed")

        ws.serve_until_stop.side_effect = serve

        async def ingest(_symbols):
            await heartbeat_started.wait()
            stop.set()
            await asyncio.Event().wait()

        async def heartbeat(stopping):
            heartbeat_started.set()
            await run_heartbeat(stopping)

        async def finish_batch(_stop):
            await stop.wait()
            await app._enqueue_publish(close_ms, {"ADAUSDT": {}}, None)

        async def publish(*_args, **_kwargs):
            stages.append("published")
            await app._latency_write_queue.put(event)

        with (
            patch("nextalpha_market_watcher.app.start_metrics_server"),
            patch.object(app._binance, "fetch_symbols", return_value=["ADAUSDT"]),
            patch.object(app, "_run_ingestion", ingest),
            patch.object(app, "_run_heartbeat", heartbeat),
            patch.object(app, "_run_klines_stale_flush", finish_batch),
            patch.object(app, "_flush_close_time", side_effect=publish) as flush,
            patch.object(app._latency_redis, "pipeline") as pipeline,
        ):
            pipeline.return_value.execute = AsyncMock()
            await asyncio.wait_for(app.run(stop), timeout=3)

        flush.assert_awaited_once()
        self.assertEqual(stages, ["published", "closed"])
        self.assertEqual(flush.await_args.args[1], close_ms)
        pipeline.return_value.xadd.assert_called_once()
        self.assertEqual(pipeline.return_value.xadd.call_args.kwargs["fields"], event)
        pipeline.return_value.execute.assert_awaited_once()
        self.assertTrue(app._publish_queue.empty())
        self.assertTrue(app._latency_write_queue.empty())

    async def test_passthrough_waits_for_the_dedicated_and_regular_shards(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_passthrough_mode=True,
                klines_major_symbols=["BTCUSDT"],
                klines_ws_batch_size=2,
            ),
        )
        hub = AsyncMock()
        hub.broadcast_json.return_value = 1
        app = App(cfg, klines_ws=hub)
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        major_buffered = asyncio.Event()

        async def stream(symbols, *, interval, batch_size, stream_key):
            is_major_stream = symbols == ["BTCUSDT"]
            if not is_major_stream:
                await major_buffered.wait()
            batches = [symbols[start : start + batch_size] for start in range(0, len(symbols), batch_size)]
            for shard_index, batch in enumerate(batches):
                for symbol in batch:
                    yield replace(
                        candle(symbol, interval, close_ms, "ws"),
                        ws_shard_id=f"{stream_key}#{shard_index}",
                        ws_shard_symbol_count=len(batch),
                        ws_total_shards=len(batches),
                    )
            if is_major_stream:
                major_buffered.set()

        stop = asyncio.Event()
        stop.set()
        with (
            patch.object(app._binance, "iter_closed_klines", stream),
            patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock),
            patch.object(app, "_notify_kline_batch", new_callable=AsyncMock),
        ):
            await asyncio.wait_for(app._run_ingestion(["ADAUSDT", "BTCUSDT", "DOTUSDT", "SUIUSDT"]), timeout=1)
            close_ms += HOUR_MS
            await app._run_ingestion(["BTCUSDT"])
            await app._run_publish_worker(stop)

        full_market_payloads = [
            call.args[0] for call in hub.broadcast_json.await_args_list
            if call.kwargs["topic"] == "klines.all.1h"
        ]
        self.assertEqual(
            [[row["symbol"] for row in payload] for payload in full_market_payloads],
            [["BTCUSDT"], ["ADAUSDT", "DOTUSDT"], ["SUIUSDT"], ["BTCUSDT"]],
        )
        first_rows = [payload[0] for payload in full_market_payloads]
        self.assertEqual([row["batch_done"] for row in first_rows], [False, False, True, True])
        self.assertEqual([row["batch_sent_shards"] for row in first_rows], [1, 2, 3, 1])
        self.assertEqual([row["batch_total_shards"] for row in first_rows], [3, 3, 3, 1])

    async def test_passthrough_late_rows_do_not_complete_the_same_shard_again(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_passthrough_mode=True,
                klines_major_symbols=[],
                klines_ws_batch_size=2,
                klines_passthrough_shard_max_wait_ms=50,
            ),
        )
        hub = AsyncMock()
        app = App(cfg, klines_ws=hub)
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1
        first_flushed = asyncio.Event()
        stop = asyncio.Event()

        async def stream(symbols, *, interval, batch_size, stream_key):
            for symbol in symbols:
                yield replace(
                    candle(symbol, interval, close_ms, "ws"),
                    ws_shard_id=f"{stream_key}#0",
                    ws_shard_symbol_count=batch_size,
                    ws_total_shards=1,
                )
                await first_flushed.wait()

        async def broadcast(payload, *, topic):
            if first_flushed.is_set():
                stop.set()
            else:
                first_flushed.set()
            return 1

        hub.broadcast_json.side_effect = broadcast
        with (
            patch.object(app._binance, "iter_closed_klines", stream),
            patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock),
            patch.object(app, "_notify_kline_batch", new_callable=AsyncMock),
        ):
            await asyncio.wait_for(
                asyncio.gather(
                    app._run_ingestion(["ADAUSDT", "DOTUSDT"]),
                    app._run_passthrough_shard_flush(stop),
                    app._run_publish_worker(stop),
                ),
                timeout=2,
            )

        rows = [call.args[0][0] for call in hub.broadcast_json.await_args_list]
        self.assertEqual([row["symbol"] for row in rows], ["ADAUSDT", "DOTUSDT"])
        self.assertEqual([row["batch_done"] for row in rows], [True, False])
        self.assertEqual([row["batch_sent_shards"] for row in rows], [1, 1])

    async def test_shard_layout_refresh_keeps_one_completion_per_close(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_passthrough_mode=True, klines_major_symbols=[], klines_ws_batch_size=1,
            ),
        )
        hub = AsyncMock()
        hub.broadcast_json.return_value = 1
        app = App(cfg, klines_ws=hub)
        self.addAsyncCleanup(app._latency_redis.aclose)
        close_ms = HOUR_MS - 1

        async def stream(symbols, *, interval, batch_size, stream_key):
            closes = [close_ms] if len(symbols) == 1 else [close_ms, close_ms + HOUR_MS]
            for close in closes:
                for index, symbol in enumerate(symbols):
                    yield replace(
                        candle(symbol, interval, close, "ws"),
                        ws_shard_id=f"{stream_key}#{index}",
                        ws_shard_symbol_count=batch_size,
                        ws_total_shards=len(symbols),
                    )

        stop = asyncio.Event()
        stop.set()
        with (
            patch.object(app._binance, "iter_closed_klines", stream),
            patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock),
            patch.object(app, "_notify_kline_batch", new_callable=AsyncMock),
        ):
            # The first layout is still queued when the subscription changes.
            await app._run_ingestion(["ADAUSDT"])
            await app._run_ingestion(["ADAUSDT", "DOTUSDT"])
            await app._run_publish_worker(stop)

        rows = [call.args[0][0] for call in hub.broadcast_json.await_args_list]
        self.assertEqual([row["batch_total_shards"] for row in rows], [1, 2, 2, 2, 2])
        self.assertEqual([row["batch_done"] for row in rows], [True, False, False, False, True])
        self.assertEqual(
            [row["close_time_ms"] for row in rows if row["batch_done"]],
            [close_ms, close_ms + HOUR_MS],
        )

    async def test_passthrough_counts_rest_backfill_for_a_missing_shard(self):
        cfg = AppConfig(
            service_mode="klines",
            websocket=WebSocketPushConfig(
                klines_passthrough_mode=True,
                klines_major_symbols=["BTCUSDT"],
                klines_ws_batch_size=1,
            ),
        )
        hub = AsyncMock()
        hub.broadcast_json.return_value = 1
        app = App(cfg, klines_ws=hub)
        self.addAsyncCleanup(app._latency_redis.aclose)
        historical_close_ms = HOUR_MS - 1
        current_close_ms = 2 * HOUR_MS - 1
        major_buffered = asyncio.Event()

        async def stream(symbols, *, interval, batch_size, stream_key):
            self.assertEqual(batch_size, 1)
            is_major_stream = symbols == ["BTCUSDT"]
            if not is_major_stream:
                await major_buffered.wait()
            for shard_index, symbol in enumerate(symbols):
                yield replace(candle(symbol, interval, historical_close_ms, "rest"), event_time_ms=historical_close_ms)
                if is_major_stream:
                    yield replace(candle(symbol, interval, current_close_ms, "rest"), event_time_ms=current_close_ms)
                yield replace(
                    candle(symbol, interval, current_close_ms, "ws"),
                    ws_shard_id=f"{stream_key}#{shard_index}",
                    ws_shard_symbol_count=1,
                    ws_total_shards=len(symbols),
                )
            if is_major_stream:
                major_buffered.set()

        stop = asyncio.Event()
        stop.set()
        with (
            patch.object(app._binance, "iter_closed_klines", stream),
            patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock),
            patch.object(app, "_notify_kline_batch", new_callable=AsyncMock),
        ):
            await asyncio.wait_for(app._run_ingestion(["ADAUSDT", "BTCUSDT", "DOTUSDT"]), timeout=2)
            await app._run_publish_worker(stop)

        rows = [
            row for call in hub.broadcast_json.await_args_list if call.kwargs["topic"] == "klines.all.1h"
            for row in call.args[0]
        ]
        historical = [row for row in rows if row["close_time_ms"] == historical_close_ms]
        current = [row for row in rows if row["close_time_ms"] == current_close_ms]
        self.assertEqual([row["source"] for row in historical], ["rest", "rest", "rest"])
        self.assertTrue(all(not row["batch_done"] for row in historical))
        self.assertEqual([row["symbol"] for row in current], ["BTCUSDT", "ADAUSDT", "DOTUSDT"])
        self.assertEqual([row["source"] for row in current], ["rest", "ws", "ws"])
        self.assertEqual(current[0]["ws_shard_id"], "")
        self.assertEqual(current[0]["exchange_event_ms"], current_close_ms)
        self.assertEqual([row["batch_done"] for row in current], [False, False, True])
        self.assertEqual([row["batch_sent_shards"] for row in current], [1, 2, 3])

    async def test_passthrough_uses_regular_shards_for_majors_kept_in_the_regular_stream(self):
        symbols = ["ADAUSDT", "BTCUSDT", "DOTUSDT"]
        close_ms = HOUR_MS - 1
        for major_sends in (True, False):
            with self.subTest(major_sends=major_sends):
                cfg = AppConfig(
                    service_mode="klines",
                    websocket=WebSocketPushConfig(
                        klines_passthrough_mode=True,
                        klines_exclude_major_symbols=False,
                        klines_major_symbols=["BTCUSDT"],
                        klines_ws_batch_size=1,
                    ),
                )
                hub = AsyncMock()
                hub.broadcast_json.return_value = 1
                app = App(cfg, klines_ws=hub)
                self.addAsyncCleanup(app._latency_redis.aclose)

                async def stream(stream_symbols, *, interval, batch_size, stream_key):
                    self.assertEqual(batch_size, 1)
                    if stream_key == app._major_1h_stream_key and not major_sends:
                        return
                    for shard_index, symbol in enumerate(stream_symbols):
                        yield replace(
                            candle(symbol, interval, close_ms, "ws"),
                            ws_shard_id=f"{stream_key}#{shard_index}",
                            ws_shard_symbol_count=1,
                            ws_total_shards=len(stream_symbols),
                        )

                stop = asyncio.Event()
                stop.set()
                with (
                    patch.object(app._binance, "iter_closed_klines", stream),
                    patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock),
                    patch.object(app, "_notify_kline_batch", new_callable=AsyncMock),
                ):
                    await app._run_ingestion(symbols)
                    await app._run_publish_worker(stop)

                market_rows = [
                    row for call in hub.broadcast_json.await_args_list if call.kwargs["topic"] == "klines.all.1h"
                    for row in call.args[0]
                ]
                major_rows = [
                    row for call in hub.broadcast_json.await_args_list if call.kwargs["topic"] == "klines.majors.1h"
                    for row in call.args[0]
                ]
                self.assertEqual([row["symbol"] for row in market_rows], symbols)
                self.assertEqual([row["batch_done"] for row in market_rows], [False, False, True])
                self.assertEqual([row["batch_total_shards"] for row in market_rows], [3, 3, 3])
                self.assertEqual([row["symbol"] for row in major_rows], ["BTCUSDT"] if major_sends else [])
