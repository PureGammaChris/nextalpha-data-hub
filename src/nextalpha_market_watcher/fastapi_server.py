from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import JSONResponse, Response

from .app import App
from .config import ServiceMode, load_config
from .fastapi_ws_hub import FastAPIWsHub
from .logging_utils import setup_logging


logger = logging.getLogger(__name__)
_SHUTDOWN_GRACE_SECONDS = 5.0
_SHUTDOWN_CANCEL_SECONDS = 1.0


def _consume_runtime_result(task: asyncio.Task[None]) -> None:
    if not task.cancelled():
        task.exception()


async def _wait_for_runtime_shutdown(task: asyncio.Task[None]) -> None:
    try:
        done, _ = await asyncio.wait((task,), timeout=_SHUTDOWN_GRACE_SECONDS)
        if done:
            return
        logger.warning("runtime.shutdown.grace_timeout seconds=%s", _SHUTDOWN_GRACE_SECONDS)
        task.cancel()
        done, _ = await asyncio.wait((task,), timeout=_SHUTDOWN_CANCEL_SECONDS)
        if not done:
            logger.error("runtime.shutdown.cancel_timeout seconds=%s", _SHUTDOWN_CANCEL_SECONDS)
    except asyncio.CancelledError:
        task.cancel()
        raise
    finally:
        # A task that finishes after the cancellation deadline can still fail.
        if task.done():
            _consume_runtime_result(task)
        else:
            task.add_done_callback(_consume_runtime_result)


def create_app(config_path: str, service_mode: ServiceMode | None = None) -> FastAPI:
    cfg = load_config(config_path, service_mode=service_mode)
    # FastAPI exposes /metrics itself; disable standalone prometheus HTTP listener.
    cfg.metrics.enabled = False
    setup_logging(cfg.log_level)
    klines_interval = cfg.websocket.klines_interval.strip() or "1h"
    klines_default_topic = cfg.websocket.klines_all_topic.strip() or f"klines.all.{klines_interval}"

    alerts_hub = FastAPIWsHub(name="alerts")
    klines_hub = FastAPIWsHub(name="klines", default_topic=klines_default_topic)
    app_runtime = App(cfg, alerts_ws=alerts_hub, klines_ws=klines_hub)
    # Reuse existing replay behavior when new client connects.
    klines_hub._on_client_connected = app_runtime._on_klines_client_connected
    klines_hub._on_client_message = app_runtime._on_klines_client_message

    runtime_task: asyncio.Task[None] | None = None

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        nonlocal runtime_task
        stop_event = asyncio.Event()
        shutting_down = False

        async def run_runtime() -> None:
            try:
                await app_runtime.run(stop_event)
            except asyncio.CancelledError:
                if not shutting_down:
                    logger.warning("runtime.task.cancelled_unexpectedly")
                raise
            except Exception:
                logger.exception("runtime.task.failed")
                raise
            if not shutting_down:
                logger.error("runtime.task.exited_unexpectedly")

        runtime_task = asyncio.create_task(run_runtime())
        try:
            yield
        finally:
            shutting_down = True
            stop_event.set()
            if runtime_task is not None:
                await _wait_for_runtime_shutdown(runtime_task)

    app = FastAPI(title="nextalpha-market-watcher", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        status, detail = runtime_task_status(runtime_task)
        body: dict[str, str] = {"status": status, "mode": cfg.service_mode}
        if detail:
            body["detail"] = detail
        return JSONResponse(body, status_code=200 if status == "ok" else 503)

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.websocket("/ws/alerts")
    async def ws_alerts(ws: WebSocket) -> None:
        await alerts_hub.connect(ws)
        try:
            await alerts_hub.hold_until_disconnect(ws)
        finally:
            await alerts_hub.disconnect(ws)

    @app.websocket("/ws/klines")
    async def ws_klines(ws: WebSocket) -> None:
        await klines_hub.connect(ws)
        try:
            await klines_hub.hold_until_disconnect(ws)
        finally:
            await klines_hub.disconnect(ws)

    @app.websocket("/ws/klines/{topic}")
    async def ws_klines_topic(ws: WebSocket, topic: str) -> None:
        await klines_hub.connect(ws, topics=[topic])
        try:
            await klines_hub.hold_until_disconnect(ws)
        finally:
            await klines_hub.disconnect(ws)

    return app


def runtime_task_status(task: asyncio.Task[None] | None) -> tuple[str, str]:
    """Return (status, detail) for the background runtime task."""
    if task is None:
        return "starting", "runtime task not started"
    if not task.done():
        return "ok", ""
    if task.cancelled():
        return "stopped", "runtime task cancelled"
    exc = task.exception()
    if exc is not None:
        # Only expose the exception type; full details go to the logs.
        return "failed", type(exc).__name__
    return "stopped", "runtime task exited"
