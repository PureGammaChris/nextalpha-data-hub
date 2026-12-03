import asyncio
import unittest
from unittest.mock import AsyncMock

from nextalpha_market_watcher.fastapi_ws_hub import FastAPIWsHub


def client(send=None):
    ws = AsyncMock()
    if send:
        ws.send_text.side_effect = send
    return ws


class WebsocketFanoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_stalled_client_is_retired_without_losing_topic_filters(self):
        active = asyncio.Event()
        slow_saw_fast = asyncio.Event()

        async def slow_send(_message):
            await active.wait()
            slow_saw_fast.set()
            await asyncio.Event().wait()

        async def fast_send(_message):
            active.set()

        slow, fast, other = client(slow_send), client(fast_send), client()
        hub = FastAPIWsHub("klines", send_timeout_s=0.1)
        for ws, topic in [(slow, "market"), (fast, "*"), (other, "other")]:
            await hub.connect(ws, topics=topic)

        sent = await asyncio.wait_for(hub.broadcast_json(1, topic="market"), timeout=2)
        self.assertEqual(sent, 1)
        self.assertTrue(slow_saw_fast.is_set())
        slow.close.assert_awaited_once()
        self.assertEqual(await hub.topics_for(slow), set())
        self.assertEqual(await hub.client_count("market"), 1)
        self.assertEqual(await hub.client_count(), 2)
        self.assertEqual(await hub.broadcast_json(2, topic="other"), 2)
        self.assertEqual([call.args[0] for call in fast.send_text.await_args_list], ["1", "2"])
        self.assertEqual([call.args[0] for call in other.send_text.await_args_list], ["2"])

    async def test_overlapping_broadcasts_preserve_order_for_each_client(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        delivered = []

        async def send(message):
            if message == "1":
                entered.set()
                await release.wait()
            delivered.append(message)

        ws = client(send)
        hub = FastAPIWsHub("klines")
        await hub.connect(ws, topics="market")
        first = asyncio.create_task(hub.broadcast_json(1, topic="market"))
        await entered.wait()
        second = asyncio.create_task(hub.broadcast_json(2, topic="market"))
        await asyncio.sleep(0)
        release.set()
        self.assertEqual(await asyncio.gather(first, second), [1, 1])
        self.assertEqual(delivered, ["1", "2"])

    async def test_fanout_caps_inflight_sends(self):
        release = asyncio.Event()
        started = asyncio.Event()
        inflight = peak = 0

        async def send(_message):
            nonlocal inflight, peak
            inflight += 1
            peak = max(peak, inflight)
            started.set()
            await release.wait()
            inflight -= 1

        hub = FastAPIWsHub("klines")
        for _ in range(40):
            await hub.connect(client(send), topics="market")
        delivery = asyncio.create_task(hub.broadcast_json(1, topic="market"))
        await asyncio.wait_for(started.wait(), timeout=1)
        await asyncio.sleep(0)
        release.set()
        self.assertEqual(await delivery, 40)
        self.assertGreater(peak, 1)
        self.assertLessEqual(peak, 32)
