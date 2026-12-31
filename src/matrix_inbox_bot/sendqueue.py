"""Outbound send scheduling (plan.md 7.1).

Two pieces:
- SendQueue: single worker that executes send callables under a global rate limit.
  Everything the bot sends to the homeserver goes through here.
- DebounceBuffer: per-user set of "dirty" unread-item IDs. Items sit in the buffer
  for the debounce window so bursts coalesce; on flush the engine looks at the
  *current* DB state of each item and sends whatever is actually needed (which
  makes a buffered send that got superseded a natural no-op).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from mautrix.errors import MatrixConnectionError
from mautrix.errors.request import MLimitExceeded
from mautrix.types import UserID

logger = logging.getLogger(__name__)

SendFn = Callable[[], Awaitable[None]]
FlushFn = Callable[[UserID, set[int]], Awaitable[None]]

# Only these are worth retrying (plan.md 10): a burst-triggered rate limit or a
# dropped connection are transient by nature. Anything else (auth, bad request,
# not-in-room, ...) is a real problem — retrying it would just delay the failure
# and mask it from reconciliation, which is the actual safety net for those.
_RETRYABLE_ERRORS = (MLimitExceeded, MatrixConnectionError)
_MAX_ATTEMPTS = 5
_RETRY_BASE_DELAY_S = 1.0


async def call_with_retry[T](fn: Callable[[], Awaitable[T]]) -> T:
    """Retry a single homeserver write with exponential backoff on transient errors."""
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        try:
            return await fn()
        except _RETRYABLE_ERRORS:
            if attempt == _MAX_ATTEMPTS:
                raise
            delay = _RETRY_BASE_DELAY_S * (2 ** (attempt - 1))
            logger.warning(
                f"Transient homeserver error, retrying in {delay:.1f}s"
                f" (attempt {attempt}/{_MAX_ATTEMPTS})"
            )
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")  # loop above always returns or raises


class SendQueue:
    def __init__(self, rate_per_second: float) -> None:
        self._min_interval = 1.0 / rate_per_second
        self._queue: asyncio.Queue[SendFn] = asyncio.Queue()
        self._task: asyncio.Task | None = None
        self._last_send = 0.0
        self._throttle_lock = asyncio.Lock()

    def start(self) -> None:
        self._task = asyncio.create_task(self._worker())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def enqueue(self, fn: SendFn) -> None:
        self._queue.put_nowait(fn)

    async def throttle(self) -> None:
        """Block until the global outbound rate limit allows the next homeserver write.

        This is called around every individual homeserver write, not just once per
        queued task (plan.md 10 fix): a queued task like `send_new` makes several
        writes (message + reactions), and those were previously un-paced against
        each other, which is exactly what let Synapse's own rate limiter reject one
        of them mid-burst.
        """
        async with self._throttle_lock:
            wait = self._min_interval - (time.monotonic() - self._last_send)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_send = time.monotonic()

    async def _worker(self) -> None:
        while True:
            fn = await self._queue.get()
            try:
                await fn()
            except Exception:
                logger.exception("Send task failed")


class DebounceBuffer:
    def __init__(self, debounce_seconds: float, flush_fn: FlushFn) -> None:
        self._debounce = debounce_seconds
        self._flush_fn = flush_fn
        self._pending: dict[UserID, set[int]] = {}
        self._timers: dict[UserID, asyncio.Task] = {}

    def add(self, user_id: UserID, item_id: int) -> None:
        self._pending.setdefault(user_id, set()).add(item_id)
        # The timer starts with the first dirty item and is NOT extended by later
        # ones, so a steady message stream still flushes every debounce window.
        if user_id not in self._timers:
            self._timers[user_id] = asyncio.create_task(self._flush_later(user_id))

    async def _flush_later(self, user_id: UserID) -> None:
        try:
            await asyncio.sleep(self._debounce)
        finally:
            self._timers.pop(user_id, None)
        items = self._pending.pop(user_id, set())
        if items:
            try:
                await self._flush_fn(user_id, items)
            except Exception:
                logger.exception(f"Flush for {user_id} failed")

    async def flush_all(self) -> None:
        """Flush everything immediately (shutdown)."""
        for task in list(self._timers.values()):
            task.cancel()
        self._timers.clear()
        pending, self._pending = self._pending, {}
        for user_id, items in pending.items():
            try:
                await self._flush_fn(user_id, items)
            except Exception:
                logger.exception(f"Flush for {user_id} failed")
