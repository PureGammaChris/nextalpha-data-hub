import asyncio
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from nextalpha_market_watcher import fastapi_server
from nextalpha_market_watcher.binance_client import BinanceClient


CONFIG = Path(__file__).resolve().parents[1] / "config.example.yaml"


class FastAPIShutdownTest(unittest.IsolatedAsyncioTestCase):
    def create_app_with_runtime(self, run):
        runtime = Mock(run=run)
        with patch.object(fastapi_server, "App", return_value=runtime):
            return fastapi_server.create_app(str(CONFIG), service_mode="klines")

    async def test_lifespan_drains_last_batch_through_real_publish_worker(self):
        producer_ready = asyncio.Event()
        close_ms = 3_599_999

        async def ingest(runtime, symbols):
            await asyncio.Event().wait()

        async def finish_batch(runtime, stop):
            producer_ready.set()
            await stop.wait()
            # A pending repair may complete after the stop request.
            await asyncio.sleep(0)
            await runtime._enqueue_topic_publish(
                "klines.all.1h", close_ms,
                {"ADAUSDT": {"symbol": "ADAUSDT", "close_time_ms": close_ms}},
                first_ingest_ms=None, notify_summary=False, track_latency=False,
            )

        with (
            patch.object(BinanceClient, "fetch_symbols", return_value=["ADAUSDT"]),
            patch.object(fastapi_server.App, "_run_ingestion", ingest),
            patch.object(fastapi_server.App, "_run_klines_stale_flush", finish_batch),
            patch.object(fastapi_server.FastAPIWsHub, "broadcast_json", return_value=1) as broadcast,
        ):
            app = fastapi_server.create_app(str(CONFIG), service_mode="klines")
            async with app.router.lifespan_context(app):
                await asyncio.wait_for(producer_ready.wait(), timeout=2)

        broadcast.assert_awaited_once()
        self.assertEqual(broadcast.await_args.kwargs["topic"], "klines.all.1h")
        rows = broadcast.await_args.args[0]
        self.assertEqual([(row["symbol"], row["close_time_ms"]) for row in rows], [("ADAUSDT", close_ms)])

    async def test_lifespan_allows_runtime_to_finish_graceful_shutdown(self):
        for fail_after_drain in (False, True):
            with self.subTest(fail_after_drain=fail_after_drain):
                started = asyncio.Event()
                drained = asyncio.Event()

                async def run(stop):
                    started.set()
                    await stop.wait()
                    await asyncio.sleep(0)
                    drained.set()
                    if fail_after_drain:
                        raise RuntimeError("cleanup failed")

                app = self.create_app_with_runtime(run)
                async with app.router.lifespan_context(app):
                    await asyncio.wait_for(started.wait(), timeout=1)

                self.assertTrue(drained.is_set())

    async def test_lifespan_bounds_wait_for_stuck_runtime(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()
        allow_exit = asyncio.Event()
        runtime_task = None

        async def run(stop):
            nonlocal runtime_task
            runtime_task = asyncio.current_task()
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.assertTrue(stop.is_set())
                cancelled.set()
                await allow_exit.wait()

        app = self.create_app_with_runtime(run)

        async def run_lifespan():
            async with app.router.lifespan_context(app):
                await asyncio.wait_for(started.wait(), timeout=1)

        try:
            with (
                patch.object(fastapi_server, "_SHUTDOWN_GRACE_SECONDS", 0.02),
                patch.object(fastapi_server, "_SHUTDOWN_CANCEL_SECONDS", 0.02),
                self.assertLogs(fastapi_server.__name__, level="WARNING") as messages,
            ):
                await asyncio.wait_for(run_lifespan(), timeout=1)
            self.assertTrue(cancelled.is_set())
            self.assertFalse(runtime_task.done())
            self.assertTrue(any("runtime.shutdown.cancel_timeout" in message for message in messages.output))
        finally:
            allow_exit.set()
            if runtime_task is not None:
                await asyncio.gather(runtime_task, return_exceptions=True)
