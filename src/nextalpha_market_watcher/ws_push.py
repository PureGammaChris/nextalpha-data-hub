from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol

import orjson
import websockets

from .ws_fanout import send_to_recipients

logger = logging.getLogger(__name__)


class StandaloneConnection(Protocol):
    """Operations shared by legacy and asyncio websockets server connections."""

    async def send(self, message: str, /) -> None: ...
    async def close(self) -> None: ...
    async def wait_closed(self) -> None: ...


class WsBroadcaster:
    def __init__(
        self,
        host: str,
        port: int,
        name: str,
        on_client_connected: Callable[[StandaloneConnection], Awaitable[None]] | None = None,
        default_topic: str | None = None,
        *,
        send_timeout_s: float = 5.0,
    ) -> None:
        self._host = host
        self._port = port
        self._name = name
        self._on_client_connected = on_client_connected
        self._default_topic = default_topic
        self._send_timeout_s = max(0.1, float(send_timeout_s))
        self._clients: set[StandaloneConnection] = set()
        self._lock = asyncio.Lock()
        self._broadcast_lock = asyncio.Lock()

    async def serve_until_stop(self, stop: asyncio.Event) -> None:
        async def _handler(ws: StandaloneConnection) -> None:
            async with self._lock:
                self._clients.add(ws)
            logger.info("ws.client.connected name=%s clients=%s", self._name, len(self._clients))
            try:
                if self._on_client_connected is not None:
                    try:
                        await self._on_client_connected(ws)
                    except Exception:
                        logger.exception("ws.client.bootstrap.failed name=%s", self._name)
                await ws.wait_closed()
            finally:
                async with self._lock:
                    self._clients.discard(ws)
                logger.info("ws.client.disconnected name=%s clients=%s", self._name, len(self._clients))

        async with websockets.serve(_handler, self._host, self._port):
            logger.info("ws.listen name=%s host=%s port=%s", self._name, self._host, self._port)
            await stop.wait()

    async def broadcast_json(self, payload: object, topic: str | None = None) -> int:
        message = orjson.dumps(payload).decode("utf-8")
        async with self._broadcast_lock:
            async with self._lock:
                clients = tuple(self._clients)

            async def send_one(ws: StandaloneConnection) -> bool:
                try:
                    async with asyncio.timeout(self._send_timeout_s):
                        await ws.send(message)
                    return True
                except Exception as exc:
                    async with self._lock:
                        self._clients.discard(ws)
                    logger.warning("ws.client.send_failed name=%s error=%s", self._name, type(exc).__name__)
                    try:
                        async with asyncio.timeout(1.0):
                            await ws.close()
                    except Exception:
                        pass
                    return False

            return await send_to_recipients(clients, send_one)

    async def client_count(self, topic: str | None = None) -> int:
        async with self._lock:
            return len(self._clients)

    async def topics_for(self, _ws: StandaloneConnection) -> set[str]:
        return {self._default_topic} if self._default_topic else set()
