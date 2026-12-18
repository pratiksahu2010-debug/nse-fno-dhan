import asyncio

import pytest

from bot.kotak_feed import KotakFeed


def test_wait_until_subscribed_does_not_confuse_connected_with_subscribed():
    async def scenario():
        feed = KotakFeed(object(), [], asyncio.Queue())
        feed.connected.set()

        waiter = asyncio.create_task(feed.wait_until_subscribed(timeout=1, poll_interval=0.01))
        await asyncio.sleep(0.04)
        assert not waiter.done(), "connected must not be treated as subscription completion"

        feed.subscription_requested.set()
        result = await waiter
        assert result["subscription_requested"] is True

    asyncio.run(scenario())


def test_wait_until_subscribed_surfaces_sdk_error():
    async def scenario():
        feed = KotakFeed(object(), [], asyncio.Queue())
        feed.subscription_error = "SubscriptionError: broker rejected token"
        with pytest.raises(RuntimeError, match="broker rejected token"):
            await feed.wait_until_subscribed(timeout=0.2)

    asyncio.run(scenario())


def test_sfeed_uses_one_batched_stock_call_and_separate_index_call():
    async def scenario():
        class FakeWebSocket:
            def __init__(self):
                self.stock_calls = []
                self.index_calls = []
                self.trading_symbols = {f"nse_cm|{i}": f"S{i}-EQ" for i in range(98)}
                self.subscription_count = 100

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def subscribe_scrips(self, tokens):
                self.stock_calls.append(list(tokens))

            async def subscribe_index(self, tokens):
                self.index_calls.append(list(tokens))

            def __aiter__(self):
                return self

            async def __anext__(self):
                await asyncio.sleep(3600)
                raise StopAsyncIteration

        class FakeClient:
            def __init__(self, websocket):
                self.websocket = websocket

            def create_websocket(self):
                return self.websocket

        instruments = [
            {
                "symbol": f"NSE:S{i}-EQ",
                "security_id": str(i),
                "exchange_segment": "nse_cm",
                "instrument_type": "EQ",
            }
            for i in range(98)
        ]
        instruments.extend([
            {
                "symbol": "NSE:NIFTY50-INDEX",
                "security_id": "26000",
                "exchange_segment": "nse_cm",
                "instrument_type": "INDEX",
                "underlying": "NIFTY",
            },
            {
                "symbol": "NSE:NIFTYBANK-INDEX",
                "security_id": "26009",
                "exchange_segment": "nse_cm",
                "instrument_type": "INDEX",
                "underlying": "BANKNIFTY",
            },
        ])

        websocket = FakeWebSocket()
        feed = KotakFeed(FakeClient(websocket), instruments, asyncio.Queue())
        feed._loop = asyncio.get_running_loop()
        task = asyncio.create_task(feed._consume())
        try:
            metrics = await feed.wait_until_subscribed(timeout=1)
            assert len(websocket.stock_calls) == 1
            assert len(websocket.stock_calls[0]) == 98
            assert len(websocket.index_calls) == 1
            assert len(websocket.index_calls[0]) == 2
            assert metrics["subscription_ack_count"] == 98
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


def test_feed_health_requires_a_real_first_tick():
    feed = KotakFeed(object(), [], asyncio.Queue())
    feed.connected.set()
    feed.subscription_ack_status = "ack_received"
    feed.subscription_ack_count = 100
    feed.last_tick_epoch = 1_800_000_000
    assert not feed.is_healthy(now=1_800_000_000)

    feed.first_tick_count = 1
    assert feed.is_healthy(now=1_800_000_000)


def test_epoch_accepts_sdk_iso_timestamp():
    from datetime import datetime, timezone

    stamp = datetime(2026, 12, 18, 4, 0, tzinfo=timezone.utc).isoformat()
    assert KotakFeed._epoch(stamp) == datetime(2026, 12, 18, 4, 0, tzinfo=timezone.utc).timestamp()
