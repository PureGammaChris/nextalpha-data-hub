import asyncio
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx

from nextalpha_market_watcher.fastapi_server import App, create_app


class RuntimeHealthTests(unittest.IsolatedAsyncioTestCase):
    async def check_health(self, outcome, expected_status, expected_detail):
        running = asyncio.Event()
        finish = asyncio.Event()

        async def run(_runtime, stop):
            try:
                running.set()
                await finish.wait()
                if outcome == "failure":
                    raise RuntimeError("internal diagnostic")
                if outcome == "cancel":
                    raise asyncio.CancelledError
            finally:
                # App.run sets this same event whenever ingestion exits.
                stop.set()

        with TemporaryDirectory() as directory, patch.object(App, "run", new=run):
            path = Path(directory) / "config.yaml"
            path.write_text("service_mode: klines\n", encoding="utf-8")
            app = create_app(str(path))
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.get("/healthz")
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.json()["status"], "starting")

                async with app.router.lifespan_context(app):
                    await running.wait()
                    response = await client.get("/healthz")
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json(), {"status": "ok", "mode": "klines"})

                    finish.set()
                    await asyncio.sleep(0)
                    response = await client.get("/healthz")
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json(), {
                        "status": expected_status, "mode": "klines", "detail": expected_detail,
                    })

    async def test_worker_crash_is_unhealthy(self):
        await self.check_health("failure", "failed", "RuntimeError")

    async def test_unexpected_completion_is_unhealthy(self):
        with self.assertLogs("nextalpha_market_watcher.fastapi_server", level="ERROR") as logs:
            await self.check_health("exit", "stopped", "runtime task exited")
        self.assertIn("runtime.task.exited_unexpectedly", logs.records[0].getMessage())

    async def test_cancelled_worker_is_unhealthy(self):
        with self.assertLogs("nextalpha_market_watcher.fastapi_server", level="WARNING") as logs:
            await self.check_health("cancel", "stopped", "runtime task cancelled")
        self.assertIn("runtime.task.cancelled_unexpectedly", logs.records[0].getMessage())

    async def test_each_lifespan_starts_with_a_fresh_stop_signal(self):
        initial_states = []
        started = asyncio.Event()

        async def run(_runtime, stop):
            initial_states.append(stop.is_set())
            started.set()
            await stop.wait()

        with TemporaryDirectory() as directory, patch.object(App, "run", new=run):
            path = Path(directory) / "config.yaml"
            path.write_text("service_mode: klines\n", encoding="utf-8")
            app = create_app(str(path))
            with self.assertNoLogs("nextalpha_market_watcher.fastapi_server", level="WARNING"):
                for _ in range(2):
                    started.clear()
                    async with app.router.lifespan_context(app):
                        await started.wait()

        self.assertEqual(initial_states, [False, False])
