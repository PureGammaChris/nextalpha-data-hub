import asyncio
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from nextalpha_market_watcher import fastapi_server


CONFIG = Path(__file__).resolve().parents[1] / "config.example.yaml"


class FastAPIShutdownTest(unittest.IsolatedAsyncioTestCase):
    def create_app_with_runtime(self, run):
        runtime = Mock(run=run)
        with patch.object(fastapi_server, "App", return_value=runtime):
            return fastapi_server.create_app(str(CONFIG), service_mode="klines")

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
