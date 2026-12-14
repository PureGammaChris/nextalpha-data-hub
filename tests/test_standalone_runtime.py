import asyncio
import errno
import json
import socket
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

import websockets

from nextalpha_market_watcher.app import App
from nextalpha_market_watcher.config import AppConfig


@unittest.skipUnless(hasattr(socket, "AF_UNIX"), "requires Unix sockets")
class StandaloneRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_listener_bind_error_stops_ingestion_and_other_listeners(self):
        for mode in ("alerts", "klines", "all"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                cfg = AppConfig(service_mode=mode)
                cfg.metrics.enabled = False
                cfg.webhook.enabled = False
                app = App(cfg)
                busy = Path(directory) / "busy.sock"
                # A regular file prevents asyncio from removing a stale socket.
                busy.touch()
                sibling_ready = asyncio.Event()
                sibling_closed = asyncio.Event()
                ingestion_stopped = asyncio.Event()

                @asynccontextmanager
                async def serve(handler, _host, port):
                    if mode == "all" and port == cfg.websocket.alerts_port:
                        try:
                            async with websockets.unix_serve(handler, str(Path(directory) / "alerts.sock")):
                                sibling_ready.set()
                                yield
                        finally:
                            sibling_closed.set()
                    else:
                        if mode == "all":
                            await sibling_ready.wait()
                        async with websockets.unix_serve(handler, str(busy)):
                            yield

                async def ingest(_symbols):
                    try:
                        await asyncio.Event().wait()
                    finally:
                        ingestion_stopped.set()

                with (
                    patch("nextalpha_market_watcher.ws_push.websockets.serve", serve),
                    patch.object(app._binance, "fetch_symbols", return_value=["ADAUSDT"]),
                    patch.object(app, "_run_ingestion", ingest),
                    patch.object(app._latency_redis, "aclose") as close,
                    self.assertRaises(OSError) as error,
                ):
                    await asyncio.wait_for(app.run(), timeout=2)

                self.assertEqual(error.exception.errno, errno.EADDRINUSE)
                self.assertTrue(ingestion_stopped.is_set())
                if mode == "all":
                    self.assertTrue(sibling_closed.is_set())
                close.assert_awaited_once()

    async def test_listener_returning_before_shutdown_fails_runtime(self):
        cfg = AppConfig(service_mode="alerts")
        cfg.metrics.enabled = False
        cfg.webhook.enabled = False
        app = App(cfg, alerts_ws=AsyncMock())

        async def ingest(_symbols):
            await asyncio.Event().wait()

        with (
            patch.object(app._binance, "fetch_symbols", return_value=["ADAUSDT"]),
            patch.object(app, "_run_ingestion", ingest),
            self.assertRaisesRegex(RuntimeError, "alerts WebSocket listener exited before shutdown"),
        ):
            await asyncio.wait_for(app.run(), timeout=2)

    async def test_reconnect_replays_last_batch_then_drains_live_push_before_shutdown(self):
        cfg = AppConfig(service_mode="klines")
        cfg.metrics.enabled = False
        cfg.webhook.enabled = False
        cfg.websocket.klines_passthrough_mode = False
        app = App(cfg)
        stop = asyncio.Event()
        ready = asyncio.Event()
        topic = "klines.all.1h"

        @asynccontextmanager
        async def serve(handler, _host, _port):
            async with websockets.unix_serve(handler, path):
                ready.set()
                yield

        async def ingest(_symbols):
            await asyncio.Event().wait()

        async def enqueue(close_ms):
            await app._enqueue_topic_publish(
                topic, close_ms,
                {"ADAUSDT": {"symbol": "ADAUSDT", "close_time_ms": close_ms}},
                first_ingest_ms=None, notify_summary=False, track_latency=False,
            )

        async def finish_batch(stopping):
            await stopping.wait()
            await enqueue(7_199_999)

        with (
            tempfile.TemporaryDirectory() as directory,
            patch("nextalpha_market_watcher.ws_push.websockets.serve", serve),
            patch.object(app._binance, "fetch_symbols", return_value=["ADAUSDT"]),
            patch.object(app, "_run_ingestion", ingest),
            patch.object(app, "_run_klines_stale_flush", finish_batch),
        ):
            path = str(Path(directory) / "klines.sock")
            task = asyncio.create_task(app.run(stop))
            try:
                async with asyncio.timeout(5):
                    await ready.wait()
                    async with websockets.unix_connect(path) as first:
                        await enqueue(3_599_999)
                        self.assertEqual(json.loads(await first.recv())[0]["close_time_ms"], 3_599_999)
                    async with websockets.unix_connect(path) as second:
                        replay = json.loads(await second.recv())[0]
                        self.assertTrue(replay["replay"])
                        self.assertEqual(replay["close_time_ms"], 3_599_999)
                        stop.set()
                        self.assertEqual(json.loads(await second.recv())[0]["close_time_ms"], 7_199_999)
                        await second.wait_closed()
                    await task
                self.assertEqual(await app._klines_ws.client_count(), 0)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
