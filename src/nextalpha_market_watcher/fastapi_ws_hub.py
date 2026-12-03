from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from urllib.parse import unquote

import orjson
from fastapi import WebSocket

logger = logging.getLogger(__name__)
_MAX_FANOUT_WORKERS = 32


class FastAPIWsHub:
    """
    WebSocket hub backed by FastAPI's WebSocket connections.

    It mirrors the minimal broadcaster interface used by App:
    - serve_until_stop(stop)
    - broadcast_json(payload)
    - client_count()
    """

    def __init__(
        self,
        name: str,
        on_client_connected: Callable[[WebSocket], Awaitable[None]] | None = None,
        on_client_message: Callable[[WebSocket, str], Awaitable[None]] | None = None,
        default_topic: str | None = None,
        send_timeout_s: float = 5.0,
    ) -> None:
        self._name = name
        self._send_timeout_s = max(0.1, float(send_timeout_s))
        self._broadcast_lock = asyncio.Lock()
        self._on_client_connected = on_client_connected
        self._on_client_message = on_client_message
        self._default_topic = default_topic
        self._clients: set[WebSocket] = set()
        self._client_topics: dict[WebSocket, set[str]] = {}
        self._lock = asyncio.Lock()

    async def serve_until_stop(self, stop: asyncio.Event) -> None:
        # FastAPI/uvicorn owns the listening socket; we only block until stop.
        await stop.wait()

    def _normalize_topics(self, topics: object) -> set[str]:
        raw_items: list[str] = []
        if isinstance(topics, str):
            raw_items = [topics]
        elif isinstance(topics, list | tuple | set):
            raw_items = [str(item) for item in topics]
        elif topics is not None:
            raw_items = [str(topics)]

        normalized: set[str] = set()
        for item in raw_items:
            for part in item.split(","):
                topic = unquote(part).strip()
                if topic:
                    normalized.add(topic)
        if not normalized and self._default_topic:
            normalized.add(self._default_topic)
        return normalized

    def _topics_from_query(self, ws: WebSocket) -> set[str]:
        raw: list[str] = []
        topic = ws.query_params.get("topic")
        topics = ws.query_params.get("topics")
        if topic:
            raw.append(topic)
        if topics:
            raw.append(topics)
        return self._normalize_topics(raw)

    async def connect(self, ws: WebSocket, topics: object = None) -> None:
        await ws.accept()
        client_topics = self._normalize_topics(topics) if topics is not None else self._topics_from_query(ws)
        async with self._lock:
            self._clients.add(ws)
            self._client_topics[ws] = client_topics
            clients = len(self._clients)
        logger.info("ws.client.connected name=%s clients=%s topics=%s", self._name, clients, sorted(client_topics))
        if self._on_client_connected is not None:
            try:
                await self._on_client_connected(ws)
            except asyncio.CancelledError:
                await self.disconnect(ws)
                raise
            except Exception:
                logger.exception("ws.client.bootstrap.failed name=%s", self._name)

    async def disconnect(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(ws)
            self._client_topics.pop(ws, None)
            clients = len(self._clients)
        logger.info("ws.client.disconnected name=%s clients=%s", self._name, clients)

    async def hold_until_disconnect(self, ws: WebSocket) -> None:
        """
        Keep the websocket alive until peer disconnects.
        """
        try:
            while True:
                message = await ws.receive_text()
                if self._on_client_message is None:
                    continue
                try:
                    await self._on_client_message(ws, message)
                except Exception:
                    logger.exception("ws.client.message.failed name=%s", self._name)
        except Exception:
            return

    async def topics_for(self, ws: WebSocket) -> set[str]:
        async with self._lock:
            topics = set(self._client_topics.get(ws) or set())
        if not topics and self._default_topic:
            topics.add(self._default_topic)
        return topics

    async def set_topics(self, ws: WebSocket, topics: object) -> set[str]:
        client_topics = self._normalize_topics(topics)
        async with self._lock:
            if ws in self._clients:
                self._client_topics[ws] = client_topics
        logger.info("ws.client.topics_set name=%s topics=%s", self._name, sorted(client_topics))
        return client_topics

    async def add_topics(self, ws: WebSocket, topics: object) -> set[str]:
        add = self._normalize_topics(topics)
        async with self._lock:
            current = set(self._client_topics.get(ws) or set())
            current.update(add)
            if ws in self._clients:
                self._client_topics[ws] = current
        logger.info("ws.client.topics_add name=%s topics=%s", self._name, sorted(add))
        return add

    async def remove_topics(self, ws: WebSocket, topics: object) -> set[str]:
        remove = self._normalize_topics(topics)
        async with self._lock:
            current = set(self._client_topics.get(ws) or set())
            current.difference_update(remove)
            if not current and self._default_topic:
                current.add(self._default_topic)
            if ws in self._clients:
                self._client_topics[ws] = current
        logger.info("ws.client.topics_remove name=%s topics=%s", self._name, sorted(remove))
        return remove

    async def broadcast_json(self, payload: object, topic: str | None = None) -> int:
        message = orjson.dumps(payload).decode("utf-8")
        # Preserve broadcast order for subscribers shared by multiple topics.
        async with self._broadcast_lock:
            async with self._lock:
                clients = [
                    ws for ws, subscriptions in self._client_topics.items()
                    if topic is None or topic in subscriptions or "*" in subscriptions
                ]
            if not clients:
                return 0

            # Each worker takes the next recipient before its next await. This
            # bounds concurrent sends without creating a task for every socket.
            recipients = iter(clients)

            async def send_remaining() -> int:
                sent = 0
                for ws in recipients:
                    try:
                        async with asyncio.timeout(self._send_timeout_s):
                            await ws.send_text(message)
                        sent += 1
                    except Exception as exc:
                        logger.warning("ws.client.send_failed name=%s error=%s", self._name, type(exc).__name__)
                        await self.disconnect(ws)
                        try:
                            async with asyncio.timeout(1.0):
                                await ws.close()
                        except Exception:
                            pass
                return sent

            worker_count = min(_MAX_FANOUT_WORKERS, len(clients))
            workers = [asyncio.create_task(send_remaining()) for _ in range(worker_count)]
            try:
                return sum(await asyncio.gather(*workers))
            except (asyncio.CancelledError, Exception):
                # A cancelled child does not cancel its gather siblings. Finish
                # their cleanup before releasing the broadcast-order lock.
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                raise

    async def client_count(self, topic: str | None = None) -> int:
        async with self._lock:
            if topic is None:
                return len(self._clients)
            return sum(
                1
                for ws in self._clients
                if topic in self._client_topics.get(ws, set()) or "*" in self._client_topics.get(ws, set())
            )
