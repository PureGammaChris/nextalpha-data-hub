import asyncio
import unittest
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock, patch

from nextalpha_market_watcher.ws_push import WsBroadcaster


class StandaloneWebsocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_bootstrap_unregisters_the_standalone_socket(self):
        entered = asyncio.Event()

        async def bootstrap(_ws):
            entered.set()
            await asyncio.Event().wait()

        ws = Mock(spec_set=["send", "wait_closed"], send=AsyncMock(), wait_closed=AsyncMock())
        hub = WsBroadcaster("localhost", 0, "klines", on_client_connected=bootstrap)
        stop = asyncio.Event()

        @asynccontextmanager
        async def serve(handler, _host, _port):
            connecting = asyncio.create_task(handler(ws))
            try:
                await asyncio.wait_for(entered.wait(), timeout=1)
                self.assertEqual(await hub.client_count(), 1)
                connecting.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await connecting
                stop.set()
                yield
            finally:
                connecting.cancel()
                await asyncio.gather(connecting, return_exceptions=True)

        with patch("nextalpha_market_watcher.ws_push.websockets.serve", serve):
            await hub.serve_until_stop(stop)

        self.assertEqual(await hub.client_count(), 0)
        self.assertEqual(await hub.broadcast_json(1), 0)
        ws.send.assert_not_awaited()

    async def test_failed_send_retires_only_its_recipient(self):
        # Modern websockets server connections have send(), but no closed flag.
        active = Mock(spec_set=["send"], send=AsyncMock())
        failed = Mock(
            spec_set=["send", "close"], send=AsyncMock(side_effect=ConnectionError("peer left")), close=AsyncMock()
        )
        hub = WsBroadcaster("localhost", 0, "klines")
        hub._clients.update((active, failed))

        self.assertEqual(await hub.broadcast_json(1), 1)
        self.assertEqual(await hub.client_count(), 1)
        self.assertEqual(await hub.broadcast_json(2), 1)
        self.assertEqual([call.args[0] for call in active.send.await_args_list], ["1", "2"])
        failed.send.assert_awaited_once_with("1")
        failed.close.assert_awaited_once()

    async def test_stalled_standalone_send_does_not_block_healthy_recipient_or_next_frame(self):
        socket_started = asyncio.Event()
        healthy_sent = asyncio.Event()

        async def slow_send(_message):
            socket_started.set()
            await asyncio.Event().wait()

        async def fast_send(_message):
            await socket_started.wait()
            healthy_sent.set()

        hub = WsBroadcaster("localhost", 0, "klines", send_timeout_s=0.1)
        stalled = Mock(spec_set=["send", "close"], send=AsyncMock(side_effect=slow_send), close=AsyncMock())
        active = Mock(spec_set=["send"], send=AsyncMock(side_effect=fast_send))
        hub._clients.update((stalled, active))

        self.assertEqual(await asyncio.wait_for(hub.broadcast_json(1), timeout=1), 1)
        self.assertTrue(healthy_sent.is_set())
        self.assertEqual(await hub.client_count(), 1)
        self.assertEqual(await hub.broadcast_json(2), 1)
        self.assertEqual([call.args[0] for call in active.send.await_args_list], ["1", "2"])
        stalled.send.assert_awaited_once_with("1")
        stalled.close.assert_awaited_once()

    async def test_standalone_broadcasts_preserve_recipient_order(self):
        started = asyncio.Event()
        release = asyncio.Event()
        received = []

        async def send(message):
            if message == "1":
                started.set()
                await release.wait()
            received.append(message)

        hub = WsBroadcaster("localhost", 0, "klines")
        hub._clients.add(Mock(spec_set=["send"], send=AsyncMock(side_effect=send)))
        first = asyncio.create_task(hub.broadcast_json(1))
        await asyncio.wait_for(started.wait(), timeout=1)
        second = asyncio.create_task(hub.broadcast_json(2))
        # A loop turn schedules the second broadcast and another schedules its
        # sends if it has not waited at the order lock.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        release.set()

        self.assertEqual(await asyncio.wait_for(asyncio.gather(first, second), timeout=1), [1, 1])
        self.assertEqual(received, ["1", "2"])

    async def test_standalone_caps_concurrent_sends(self):
        started = asyncio.Event()
        release = asyncio.Event()
        inflight = peak = 0

        async def send(_message):
            nonlocal inflight, peak
            inflight += 1
            peak = max(peak, inflight)
            started.set()
            try:
                await release.wait()
            finally:
                inflight -= 1

        hub = WsBroadcaster("localhost", 0, "klines")
        for _ in range(40):
            hub._clients.add(Mock(spec_set=["send"], send=AsyncMock(side_effect=send)))
        delivery = asyncio.create_task(hub.broadcast_json(1))
        await asyncio.wait_for(started.wait(), timeout=1)
        release.set()

        self.assertEqual(await asyncio.wait_for(delivery, timeout=1), 40)
        self.assertGreater(peak, 1)
        self.assertLessEqual(peak, 32)
