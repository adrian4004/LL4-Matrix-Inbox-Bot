"""Bot wiring: mautrix client, startup reconciliation, gap backfill, periodic jobs."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from mautrix.client import Client
from mautrix.client.syncer import EventHandler
from mautrix.errors import MatrixRequestError, MUnknownToken
from mautrix.types import (
    JSON,
    EventID,
    EventType,
    PaginationDirection,
    ReactionEvent,
    RoomID,
    SyncToken,
    UserID,
)
from mautrix.util.async_db import Database

from .admin import SynapseAdmin
from .config import Config
from .db import Store, now_ms, upgrade_table
from .engine import Engine
from .inbox import INBOX_META_KEY, InboxManager
from .receipts import reconcile_receipts
from .sendqueue import SendQueue
from .tutorial import TutorialManager

logger = logging.getLogger(__name__)

# The sweep only queries SQLite, so it can run often enough for the done retention to
# hold (plan.md 11); the reconciliation jobs stay on their own slower schedule.
CLEANUP_INTERVAL_S = 60
RECONCILE_INTERVAL_S = 30 * 60
BACKFILL_PAGE_SIZE = 100
BACKFILL_PAGE_PAUSE_S = 1.0

# Touched after every processed sync batch; HEALTHCHECK in the Dockerfile checks its
# age to catch a hung /sync loop (process alive, sync dead) that restart:unless-stopped
# alone wouldn't notice.
HEARTBEAT_PATH = Path(".heartbeat")


class InboxClient(Client):
    """mautrix Client with three sync-loop adjustments (plan.md 9.1/9.2/9.4):

    - the sync token is committed to the DB only after the whole batch has been
      handled (mautrix itself stores it before handling),
    - limited timelines ("gaps") are detected and handed to the gap handler,
    - a batch's receipts are dispatched after its other events and gaps, so that
      they cannot overtake the entries they cover.
    """

    inbox_store: Store
    # Both set by Bot after Engine construction.
    gap_handler: Any = None
    batch_done_handler: Any = None

    def handle_sync(self, data: JSON) -> list[asyncio.Task]:
        return [asyncio.create_task(self._process_batch(data))]

    async def _process_batch(self, data: JSON) -> None:
        # Read before dispatching: the batch's own messages move the checkpoint past
        # the gap, and backfill would no longer find the point where it has to stop.
        gaps = [
            (room_id, prev_batch, await self.inbox_store.get_last_processed(room_id))
            for room_id, prev_batch in self._find_gaps(data)
        ]
        receipts = {
            room_id: {"ephemeral": room_data.pop("ephemeral")}
            for room_id, room_data in self._joined_rooms(data).items()
            if "ephemeral" in room_data
        }
        await asyncio.gather(*super().handle_sync(data), return_exceptions=True)
        for room_id, prev_batch, last_processed in gaps:
            if self.gap_handler:
                try:
                    await self.gap_handler(room_id, prev_batch, last_processed)
                except Exception:
                    logger.exception(f"Gap handling for {room_id} failed")
        late = {"rooms": {"join": receipts}}
        await asyncio.gather(*super().handle_sync(late), return_exceptions=True)
        if self.batch_done_handler:
            self.batch_done_handler()
        await self.inbox_store.commit_next_batch()
        HEARTBEAT_PATH.touch()

    @staticmethod
    def _joined_rooms(data: JSON) -> dict[str, Any]:
        """Joined rooms of an incremental batch; an initial one is never handled."""
        if data.get("net.maunium.mautrix", {}).get("is_initial", False):
            return {}
        return data.get("rooms", {}).get("join", {})

    @classmethod
    def _find_gaps(cls, data: JSON) -> list[tuple[RoomID, SyncToken]]:
        gaps: list[tuple[RoomID, SyncToken]] = []
        for room_id, room_data in cls._joined_rooms(data).items():
            timeline = room_data.get("timeline", {})
            if timeline.get("limited") and timeline.get("prev_batch"):
                gaps.append((RoomID(room_id), SyncToken(timeline["prev_batch"])))
        return gaps


class Bot:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.db = Database.create(
            config.database, upgrade_table=upgrade_table, log=logging.getLogger("db")
        )
        self.store = Store(self.db)
        self.admin = SynapseAdmin(config.homeserver.address, config.admin_api.access_token)
        self.client = InboxClient(
            mxid=UserID(config.bot.user_id),
            base_url=config.homeserver.address,
            token=config.bot.access_token,
            sync_store=self.store,
        )
        self.client.inbox_store = self.store
        self.client.ignore_initial_sync = True  # never flood entries from history
        self.queue = SendQueue(config.tuning.send_rate_per_second)
        self.inbox = InboxManager(
            client=self.client,
            store=self.store,
            admin=self.admin,
            room_name=config.inbox_room_name,
            server_domain=config.homeserver.domain,
            queue=self.queue,
        )
        self.tutorial = TutorialManager(client=self.client, store=self.store, queue=self.queue)
        self.inbox.on_dm_created = self.tutorial.start
        self.engine = Engine(
            client=self.client,
            store=self.store,
            inbox=self.inbox,
            queue=self.queue,
            config=self.config,
            tutorial=self.tutorial,
        )
        self.client.gap_handler = self._handle_gap
        self.client.batch_done_handler = self.engine.forget_gated_messages
        self._register_handlers()

    def _register_handlers(self) -> None:
        e = self.engine
        handlers: list[tuple[EventType, EventHandler]] = [
            (EventType.ROOM_MESSAGE, e.on_message),
            (EventType.ROOM_ENCRYPTED, e.on_message),
            (EventType.RECEIPT, e.on_receipt),
            (EventType.REACTION, e.on_reaction),
            (EventType.ROOM_MEMBER, e.on_member),
            (EventType.ROOM_NAME, lambda evt: self._on_room_name(evt.room_id)),
            (EventType.ROOM_ENCRYPTION, lambda evt: self._on_encryption(evt.room_id)),
        ]
        for event_type, handler in handlers:
            # Without wait_sync, mautrix runs the handler in the background and the
            # sync token would be committed before it has finished (plan.md 9.1).
            self.client.add_event_handler(event_type, handler, wait_sync=True)

    async def _on_room_name(self, room_id: RoomID) -> None:
        self.inbox.invalidate_room_name(room_id)

    async def _on_encryption(self, room_id: RoomID) -> None:
        if await self.store.get_room_kind(room_id) == "watched":
            await self.store.upsert_room(room_id, kind="watched", encrypted=True)

    # ------------------------------------------------------------------
    # Startup
    # ------------------------------------------------------------------

    async def run(self) -> None:
        await self.db.start()
        try:
            await self.admin.start()
            await self._run_started()
        finally:
            # Reason: an open database thread keeps the process alive after a startup
            # error (e.g. homeserver unreachable), so the container would neither exit nor
            # be restarted by its restart policy.
            await self.admin.stop()
            await self.client.api.session.close()
            await self.db.stop()

    async def _run_started(self) -> None:
        whoami = await self.client.whoami()
        if whoami.user_id != self.config.bot.user_id:
            raise RuntimeError(
                f"Access token belongs to {whoami.user_id}, config says {self.config.bot.user_id}"
            )
        logger.info(f"Running as {whoami.user_id}")

        self.queue.start()
        await self._reconcile_rooms()
        await self._reconcile_unsent_items()
        await self._reconcile_all_receipts()
        # The immediate first run of each periodic job doubles as its startup pass
        # (plan.md 9.5/10).
        periodic_tasks = self._start_periodic_jobs()

        try:
            await self._sync_forever()
        finally:
            for task in periodic_tasks:
                task.cancel()
            await self.engine.buffer.flush_all()
            await self.queue.stop()

    async def _sync_forever(self) -> None:
        while True:
            try:
                await self.client.start(None)
            except MUnknownToken:
                # Plan.md 9.1: stored token rejected → fresh initial sync
                # (ignore_initial_sync keeps history from flooding the inboxes).
                logger.warning("Sync token rejected by server, falling back to initial sync")
                await self.store.clear_next_batch()
                continue
            return

    async def _reconcile_rooms(self) -> None:
        """Compare actually-joined rooms against the DB (covers missed member events)."""
        joined = set(await self.client.get_joined_rooms())
        for room_id in joined:
            if await self.store.get_room_kind(room_id) is not None:
                continue
            create_evt = await self.client.get_state_event(
                room_id, EventType.ROOM_CREATE, format="event"
            )
            if create_evt.sender == self.client.mxid:
                # A room we created ourselves but that isn't in the DB can only
                # be an inbox DM orphaned by a crash mid-creation — abandon it.
                logger.warning(f"Leaving orphaned self-created room {room_id}")
                await self.client.leave_room(room_id)
            else:
                await self.engine.register_watched_room(room_id)
        for room_id in await self.store.get_rooms("watched"):
            if room_id not in joined:
                logger.info(f"No longer joined to {room_id}, dropping")
                await self.store.delete_room(room_id)

    async def _reconcile_unsent_items(self) -> None:
        """Plan.md 9.6: intent rows without an inbox event — sent or not?"""
        items = await self.store.get_unsent_items()
        if not items:
            return
        logger.info(f"Reconciling {len(items)} unsent inbox entries")
        tail_cache: dict[RoomID, dict[int, EventID]] = {}
        for item in items:
            dm_room_id = await self.store.get_dm_room(item.user_id)
            found: EventID | None = None
            if dm_room_id is not None:
                if dm_room_id not in tail_cache:
                    tail_cache[dm_room_id] = await self._scan_inbox_tail(dm_room_id)
                found = tail_cache[dm_room_id].get(item.id)
            if found is not None:
                await self.store.set_inbox_event(item.id, found)
                await self.store.set_shown_done(item.id, False)
            else:
                self.engine.enqueue_sync(item.user_id, item.id)

    async def _reconcile_all_receipts(self) -> None:
        """Plan.md 9.2: close entries whose receipt no sync will deliver (again)."""
        for room_id in await self.store.get_rooms("watched"):
            try:
                await reconcile_receipts(self.client, self.store, self.engine, room_id)
            except Exception:
                logger.exception(f"Receipt reconciliation for {room_id} failed")

    async def _reconcile_reaction_gaps(self) -> None:
        """Heal entries whose message sent but a button reaction got rate-limited.

        plan.md 10: send_new/send_edit make several un-atomic homeserver writes; a
        transient failure partway through can leave a sent entry missing a button
        with no automatic recovery. Runs at startup and every RECONCILE_INTERVAL_S
        so a stuck entry heals without requiring a bot restart.
        """
        items = await self.store.get_items_needing_reaction_repair()
        if not items:
            return
        logger.info(f"Repairing {len(items)} inbox entries with missing button reactions")
        for item in items:
            self.engine.enqueue_reaction_repair(item.user_id, item.id)

    async def _scan_inbox_tail(self, dm_room_id: RoomID) -> dict[int, EventID]:
        """Map item_id → event_id for recent bot messages in an inbox DM."""
        result: dict[int, EventID] = {}
        try:
            page = await self.client.get_messages(
                dm_room_id, PaginationDirection.BACKWARD, limit=50
            )
        except MatrixRequestError:
            return result
        for evt in page.events or []:
            content = getattr(evt, "content", None)
            meta = content.get(INBOX_META_KEY, None) if content is not None else None
            if isinstance(meta, dict) and isinstance(meta.get("item_id"), int):
                result.setdefault(meta["item_id"], evt.event_id)
        return result

    # ------------------------------------------------------------------
    # Gap backfill (plan.md 9.3 / 9.4)
    # ------------------------------------------------------------------

    async def _handle_gap(
        self, room_id: RoomID, prev_batch: SyncToken, last_processed: EventID | None
    ) -> None:
        kind = await self.store.get_room_kind(room_id)
        if kind == "watched":
            try:
                await self._backfill(
                    room_id,
                    prev_batch,
                    last_processed,
                    max_events=self.config.tuning.backfill_max_events,
                    max_age_ms=int(self.config.tuning.backfill_max_hours * 3600 * 1000),
                )
            except Exception:
                # The batch itself may have created entries the user already read.
                logger.exception(f"Backfill for {room_id} failed")
            await reconcile_receipts(self.client, self.store, self.engine, room_id)
        elif kind == "inbox":
            # Inbox DMs are small and bot-controlled: replay missed button
            # reactions. Generously capped instead of uncapped (KISS).
            await self._backfill(
                room_id,
                prev_batch,
                last_processed,
                max_events=self.config.tuning.inbox_backfill_max_events,
                max_age_ms=None,
            )

    async def _backfill(
        self,
        room_id: RoomID,
        prev_batch: SyncToken,
        last_processed: EventID | None,
        max_events: int,
        max_age_ms: int | None,
    ) -> None:
        collected: list = []
        token: SyncToken | None = prev_batch
        done = False
        while not done and token and len(collected) < max_events:
            page = await self.client.get_messages(
                room_id,
                PaginationDirection.BACKWARD,
                from_token=token,
                limit=BACKFILL_PAGE_SIZE,
            )
            if not page.events:
                break
            for evt in page.events:
                if evt.event_id == last_processed:
                    done = True
                    break
                if (
                    max_age_ms is not None
                    and evt.timestamp is not None
                    and evt.timestamp < now_ms() - max_age_ms
                ):
                    done = True  # cap reached: rest of the gap is abandoned
                    break
                collected.append(evt)
                if len(collected) >= max_events:
                    done = True
                    break
            token = page.end
            await asyncio.sleep(BACKFILL_PAGE_PAUSE_S)
        if not collected:
            return
        logger.info(f"Backfilling {len(collected)} gap events in {room_id}")
        for evt in reversed(collected):  # chronological order
            try:
                if evt.type in (EventType.ROOM_MESSAGE, EventType.ROOM_ENCRYPTED):
                    await self.engine.on_message(evt)
                elif evt.type == EventType.REACTION and isinstance(evt, ReactionEvent):
                    await self.engine.on_reaction(evt)
                elif evt.type == EventType.ROOM_MEMBER:
                    await self.engine.on_member(evt)
            except Exception:
                logger.exception(f"Backfill handling of {evt.event_id} failed")

    # ------------------------------------------------------------------
    # Periodic jobs: done-entry cleanup (plan.md 9.5) and reconciliation (3, 10)
    # ------------------------------------------------------------------

    def _start_periodic_jobs(self) -> list[asyncio.Task[None]]:
        return [
            asyncio.create_task(job)
            for job in (
                self._run_periodically(CLEANUP_INTERVAL_S, self.engine.cleanup_sweep),
                self._run_periodically(
                    RECONCILE_INTERVAL_S,
                    self._reconcile_reaction_gaps,
                    self.engine.ensure_missing_dms,
                ),
            )
        ]

    async def _run_periodically(
        self, interval_s: float, *jobs: Callable[[], Awaitable[None]]
    ) -> None:
        """Run the jobs now and then every interval_s; a failing job stops nothing."""
        while True:
            for job in jobs:
                try:
                    await job()
                except Exception:
                    logger.exception(f"Periodic job {job.__name__} failed")
            await asyncio.sleep(interval_s)
