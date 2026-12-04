import unittest
from unittest.mock import AsyncMock, Mock

from nextalpha_market_watcher.ws_push import WsBroadcaster


class StandaloneWebsocketTests(unittest.IsolatedAsyncioTestCase):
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
