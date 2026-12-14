from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import TypeVar

_Recipient = TypeVar("_Recipient")
_MAX_FANOUT_WORKERS = 32


async def send_to_recipients(
    recipients: Sequence[_Recipient], send_one: Callable[[_Recipient], Awaitable[bool]]
) -> int:
    """Return the successful send count, using at most one task per worker."""
    remaining = iter(recipients)

    async def send_remaining() -> int:
        sent = 0
        for recipient in remaining:
            sent += await send_one(recipient)
        return sent

    workers = [asyncio.create_task(send_remaining()) for _ in range(min(_MAX_FANOUT_WORKERS, len(recipients)))]
    try:
        return sum(await asyncio.gather(*workers))
    except (asyncio.CancelledError, Exception):
        # A cancelled child does not stop its gather siblings. Finish cleanup
        # before the caller can release its broadcast-order lock.
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        raise
