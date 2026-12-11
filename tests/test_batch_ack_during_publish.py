import unittest
from unittest.mock import AsyncMock, patch

import orjson

from nextalpha_market_watcher.app import App
from nextalpha_market_watcher.config import AppConfig, RedisConfig


class BatchAckDuringPublishTest(unittest.IsolatedAsyncioTestCase):
    async def test_batch_ack_is_recorded_before_broadcast_finishes(self):
        hub = AsyncMock()
        app = App(AppConfig(service_mode="klines"), klines_ws=hub)
        self.addAsyncCleanup(app._latency_redis.aclose)
        client = object()
        close_time_ms = 3_599_999
        topic = "klines.all.1h"

        async def broadcast(payload, *, topic):
            row = payload[0]
            self.assertTrue(row["batch_done"])
            await app._on_klines_client_message(
                client,
                orjson.dumps(
                    {
                        "type": "batch_ack",
                        "topic": topic,
                        "close_time_ms": row["close_time_ms"],
                        "batch_push_done_ms": row["batch_push_done_ms"],
                    },
                ).decode(),
            )
            return 1

        hub.broadcast_json.side_effect = broadcast
        await app._flush_close_time(
            topic,
            close_time_ms,
            {"BTCUSDT": {"symbol": "BTCUSDT", "close_time_ms": close_time_ms}},
            notify_summary=False,
            track_latency=False,
            publish_derived=False,
        )

        batch_key = (topic, close_time_ms)
        self.assertEqual(app._batch_ack_clients_by_close.get(batch_key), {id(client)})
        self.assertEqual(len(app._batch_done_to_ack_by_close.get(batch_key, [])), 1)

    async def test_latency_eviction_discards_the_matching_batch_lookup(self):
        cfg = AppConfig(service_mode="klines", redis=RedisConfig(pending_latency_max=2))
        app = App(cfg, klines_ws=AsyncMock())
        self.addAsyncCleanup(app._latency_redis.aclose)
        topic = "klines.all.1h"
        close_ms = 3_599_999
        event_ids = ["ADAUSDT:1h:0", "DOTUSDT:1h:0", "SUIUSDT:1h:0"]
        payload = [{"event_id": event_id, "close_time_ms": close_ms} for event_id in event_ids]

        with patch.object(app, "_notify_ack_summary_later", new_callable=AsyncMock):
            await app._record_published_latency_state(payload, topic, send_ack_summary=False)

        retained_events = {(topic, event_id) for event_id in event_ids[1:]}
        self.assertEqual(set(app._pending_latency), retained_events)
        self.assertEqual(app._event_close_time, {key: (topic, close_ms) for key in retained_events})
