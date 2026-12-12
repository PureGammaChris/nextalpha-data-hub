from unittest.mock import AsyncMock

from fastapi import WebSocket

from nextalpha_market_watcher.fastapi_ws_hub import FastAPIWsHub


async def test_broadcast_with_no_clients():
    hub = FastAPIWsHub(name="empty")
    assert await hub.broadcast_json({"x": 1}) == 0


async def test_broadcast_delivers_only_to_matching_subscribers():
    hub = FastAPIWsHub(name="topics")
    hourly = AsyncMock(spec=WebSocket)
    minute = AsyncMock(spec=WebSocket)
    wildcard = AsyncMock(spec=WebSocket)
    await hub.connect(hourly, topics="klines.all.1h")
    await hub.connect(minute, topics="klines.majors.1m")
    await hub.connect(wildcard, topics="*")

    assert await hub.broadcast_json({"x": 1}, topic="klines.all.1h") == 2
    hourly.send_text.assert_awaited_once_with('{"x":1}')
    wildcard.send_text.assert_awaited_once_with('{"x":1}')
    minute.send_text.assert_not_awaited()
