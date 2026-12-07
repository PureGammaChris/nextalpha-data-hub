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
        failed = Mock(spec_set=["send"], send=AsyncMock(side_effect=ConnectionError("peer left")))
        hub = WsBroadcaster("localhost", 0, "klines")
        hub._clients.update((active, failed))

        self.assertEqual(await hub.broadcast_json(1), 1)
        self.assertEqual(await hub.client_count(), 1)
        self.assertEqual(await hub.broadcast_json(2), 1)
        self.assertEqual([call.args[0] for call in active.send.await_args_list], ["1", "2"])
        failed.send.assert_awaited_once_with("1")
