"""Tests for the send queue worker and the per-user debounce buffer."""

from __future__ import annotations

import asyncio
import time

import pytest
from mautrix.errors import MatrixConnectionError
from mautrix.errors.request import MLimitExceeded
from mautrix.types import UserID

from matrix_inbox_bot.sendqueue import DebounceBuffer, SendQueue, call_with_retry

BOB = UserID("@bob:example.org")
ALICE = UserID("@alice:example.org")


async def test_sendqueue_executes_in_order() -> None:
    """Enqueued sends run one by one in FIFO order."""
    queue = SendQueue(rate_per_second=10_000.0)
    executed: list[int] = []

    async def send(n: int) -> None:
        executed.append(n)

    queue.start()
    for n in range(5):
        queue.enqueue(lambda n=n: send(n))
    await asyncio.sleep(0.05)
    await queue.stop()
    assert executed == [0, 1, 2, 3, 4]


async def test_sendqueue_survives_failing_send() -> None:
    """One failing send is logged and does not kill the worker."""
    queue = SendQueue(rate_per_second=10_000.0)
    executed: list[str] = []

    async def boom() -> None:
        raise RuntimeError("send failed")

    async def ok() -> None:
        executed.append("ok")

    queue.start()
    queue.enqueue(boom)
    queue.enqueue(ok)
    await asyncio.sleep(0.05)
    await queue.stop()
    assert executed == ["ok"]


async def test_debounce_coalesces_items_per_user() -> None:
    """Items added within the window arrive as one flush per user."""
    flushes: list[tuple[UserID, set[int]]] = []

    async def flush(user_id: UserID, items: set[int]) -> None:
        flushes.append((user_id, items))

    buffer = DebounceBuffer(debounce_seconds=0.05, flush_fn=flush)
    buffer.add(BOB, 1)
    buffer.add(BOB, 2)
    buffer.add(ALICE, 3)
    await asyncio.sleep(0.15)
    assert sorted(flushes) == [(ALICE, {3}), (BOB, {1, 2})]


async def test_flush_all_flushes_immediately() -> None:
    """flush_all (shutdown path) does not wait for the debounce window."""
    flushes: list[set[int]] = []

    async def flush(user_id: UserID, items: set[int]) -> None:
        flushes.append(items)

    buffer = DebounceBuffer(debounce_seconds=60.0, flush_fn=flush)
    buffer.add(BOB, 1)
    await buffer.flush_all()
    assert flushes == [{1}]
    # The cancelled timer must not flush a second time afterwards.
    await asyncio.sleep(0.01)
    assert flushes == [{1}]


async def test_throttle_paces_calls_within_a_single_task() -> None:
    """plan.md 10: throttle() must pace every individual write, not just per task.

    A queued task like send_new makes several homeserver writes; each one calling
    throttle() itself is what fixes the un-paced-burst-inside-one-slot bug.
    """
    queue = SendQueue(rate_per_second=20.0)  # 50ms min interval
    start = time.monotonic()
    await queue.throttle()
    await queue.throttle()
    await queue.throttle()
    elapsed = time.monotonic() - start
    assert elapsed >= 0.1  # two waits of ~50ms between three calls


async def test_call_with_retry_retries_transient_errors() -> None:
    """A rate limit or dropped connection is retried, not surfaced immediately."""
    attempts = 0

    async def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise MLimitExceeded(429, "slow down")
        return "ok"

    async def fast_sleep(_seconds: float) -> None:
        return None

    orig_sleep = asyncio.sleep
    asyncio.sleep = fast_sleep  # type: ignore[assignment]
    try:
        result = await call_with_retry(flaky)
    finally:
        asyncio.sleep = orig_sleep  # type: ignore[assignment]

    assert result == "ok"
    assert attempts == 3


async def test_call_with_retry_gives_up_after_max_attempts() -> None:
    """A persistently rate-limited call eventually raises instead of retrying forever."""

    async def always_fails() -> None:
        raise MatrixConnectionError()

    async def fast_sleep(_seconds: float) -> None:
        return None

    orig_sleep = asyncio.sleep
    asyncio.sleep = fast_sleep  # type: ignore[assignment]
    try:
        with pytest.raises(MatrixConnectionError):
            await call_with_retry(always_fails)
    finally:
        asyncio.sleep = orig_sleep  # type: ignore[assignment]


async def test_call_with_retry_does_not_retry_non_transient_errors() -> None:
    """A real error (not rate-limit/connection) fails fast on the first attempt."""
    attempts = 0

    async def boom() -> None:
        nonlocal attempts
        attempts += 1
        raise RuntimeError("not a homeserver error")

    with pytest.raises(RuntimeError):
        await call_with_retry(boom)
    assert attempts == 1
