"""Core event-processing logic: filtering, receipts, reaction buttons, membership.

Flow overview (plan.md 4 and 7.1):
- Sync handlers only update the database and mark items "dirty".
- Dirty items either go through the per-user DebounceBuffer (room/thread entries,
  receipt-triggered done-edits) or straight into the SendQueue (mentions, button
  responses).
- The single reconciler `_sync_item` runs inside the SendQueue worker, compares
  desired vs. displayed state of one item and sends whatever is needed. This
  makes every path (live, buffered, backfill, crash recovery) converge through
  the same idempotent code.
"""

from __future__ import annotations

import logging
from collections.abc import Collection

from mautrix.client import Client
from mautrix.errors import MatrixRequestError
from mautrix.types import (
    EncryptedEvent,
    EventID,
    EventType,
    Membership,
    MessageEvent,
    ReactionEvent,
    ReceiptEvent,
    ReceiptType,
    RelationType,
    RoomID,
    StateEvent,
    UserID,
)

from .config import Config
from .db import Store, UnreadItem, now_ms
from .inbox import (
    REACTION_DELETE,
    REACTION_DONE,
    REACTION_REOPEN,
    InboxManager,
)
from .sendqueue import DebounceBuffer, SendQueue
from .tutorial import TutorialManager

logger = logging.getLogger(__name__)

_EVENT_TS_CACHE_MAX = 2000


def _normalize_reaction(key: str) -> str:
    return key.replace("️", "")


class Engine:
    def __init__(
        self,
        client: Client,
        store: Store,
        inbox: InboxManager,
        queue: SendQueue,
        config: Config,
        tutorial: TutorialManager | None = None,
    ) -> None:
        self.client = client
        self.store = store
        self.inbox = inbox
        self.queue = queue
        self.config = config
        self.tutorial = tutorial
        self.bot_mxid = UserID(config.bot.user_id)
        self.domain = config.homeserver.domain
        self.buffer = DebounceBuffer(config.tuning.debounce_seconds, self._flush_user)
        self._event_ts_cache: dict[tuple[RoomID, EventID], int] = {}
        # Messages of the current sync batch that got no entry because one was open.
        self._gated: dict[
            tuple[RoomID, UserID, EventID | None], list[MessageEvent | EncryptedEvent]
        ] = {}

    # ------------------------------------------------------------------
    # Message events (m.room.message / m.room.encrypted)
    # ------------------------------------------------------------------

    async def on_message(self, evt: MessageEvent | EncryptedEvent) -> None:
        if evt.sender == self.bot_mxid:
            return
        kind = await self.store.get_room_kind(evt.room_id)
        if kind != "watched":
            return  # inbox DMs and unknown rooms never generate entries (plan.md 3)

        # Receipt targets are almost always events we just saw here; remembering
        # the timestamp saves _event_ts's GET /event fallback (plan.md 9.2/10).
        if evt.timestamp is not None:
            self._remember_event_ts(evt.room_id, evt.event_id, evt.timestamp)

        relates_to = getattr(evt.content, "relates_to", None)
        if relates_to and relates_to.rel_type == RelationType.REPLACE:
            await self.store.set_last_processed(evt.room_id, evt.event_id)
            return  # edits are not new messages

        thread_id: EventID | None = None
        if relates_to and relates_to.rel_type == RelationType.THREAD:
            thread_id = relates_to.event_id

        encrypted = evt.type == EventType.ROOM_ENCRYPTED
        mentioned = self._mentioned_users(evt) if not encrypted else set()
        members = await self.store.get_members(evt.room_id)
        for user_id in members:
            if user_id == evt.sender or user_id == self.bot_mxid:
                continue
            if not user_id.endswith(f":{self.domain}"):
                continue  # only local users can get a force-joined inbox DM
            is_mention = user_id in mentioned
            if not is_mention and await self.store.has_open_gate_item(
                user_id, evt.room_id, thread_id
            ):
                self._gated.setdefault((evt.room_id, user_id, thread_id), []).append(evt)
                continue
            await self._create_entry(user_id, evt, thread_id, is_mention)

        await self.store.set_last_processed(evt.room_id, evt.event_id)

    async def _create_entry(
        self,
        user_id: UserID,
        evt: MessageEvent | EncryptedEvent,
        thread_id: EventID | None,
        is_mention: bool,
    ) -> bool:
        """Create and schedule an entry; False if this event already had one."""
        item = await self.store.create_item(
            user_id=user_id,
            room_id=evt.room_id,
            thread_id=thread_id,
            source_event_id=evt.event_id,
            source_ts=evt.timestamp,
            sender=evt.sender,
            preview=self._preview(evt),
            is_mention=is_mention,
        )
        if item is None:
            return False
        if is_mention:
            self.enqueue_sync(user_id, item.id)  # immediate (plan.md 7.1)
        else:
            self.buffer.add(user_id, item.id)
        return True

    @staticmethod
    def _preview(evt: MessageEvent | EncryptedEvent) -> str | None:
        if evt.type == EventType.ROOM_ENCRYPTED:
            return None
        body = getattr(evt.content, "body", "") or ""
        return body[:117] + "…" if len(body) > 120 else (body or None)

    def forget_gated_messages(self) -> None:
        """To be called after every sync batch; keeps the memory use bounded."""
        self._gated.clear()

    @staticmethod
    def _mentioned_users(evt: MessageEvent) -> set[UserID]:
        mentions = getattr(evt.content, "mentions", None)
        if mentions is not None and getattr(mentions, "user_ids", None):
            return set(mentions.user_ids)
        raw = evt.content.get("m.mentions", None)
        if isinstance(raw, dict):
            return set(raw.get("user_ids", []) or [])
        return set()

    # ------------------------------------------------------------------
    # Read receipts (plan.md 4.1)
    # ------------------------------------------------------------------

    async def on_receipt(self, evt: ReceiptEvent, keep_open: Collection[int] = ()) -> None:
        """Close the entries a receipt covers, except the item ids in keep_open."""
        kind = await self.store.get_room_kind(evt.room_id)
        if kind != "watched":
            return
        for event_id, receipts in evt.content.items():
            for user_id, data in receipts.get(ReceiptType.READ, {}).items():
                if user_id == self.bot_mxid:
                    continue
                raw_thread = data.get("thread_id", None)
                all_threads = raw_thread is None  # unthreaded receipt covers everything
                thread_id = None if raw_thread in (None, "main") else EventID(raw_thread)
                up_to_ts = await self._event_ts(evt.room_id, event_id, fallback=data.ts)
                closed = await self.store.mark_read_up_to(
                    user_id, evt.room_id, thread_id, up_to_ts, all_threads=all_threads
                )
                for item in closed:
                    if item.id in keep_open:
                        await self.store.mark_item_unread(item.id)
                        # A sync running in between may have shown it as done.
                        self.enqueue_sync(user_id, item.id)
                    else:
                        self.buffer.add(user_id, item.id)
                for gate in {item.thread_id for item in closed if not item.is_mention}:
                    await self._open_first_unread(evt.room_id, user_id, gate, up_to_ts)

    async def _open_first_unread(
        self, room_id: RoomID, user_id: UserID, thread_id: EventID | None, read_up_to_ts: int
    ) -> None:
        """Give the first gated message after the read position its entry (plan.md 4.2)."""
        if user_id not in await self.store.get_members(room_id):
            return  # left after the message was gated, in the same batch (plan.md 6)
        if await self.store.has_open_gate_item(user_id, room_id, thread_id):
            return
        gated = self._gated.get((room_id, user_id, thread_id), [])
        for evt in sorted(gated, key=lambda e: e.timestamp):
            if evt.timestamp > read_up_to_ts and await self._create_entry(
                user_id, evt, thread_id, is_mention=False
            ):
                return

    async def _event_ts(self, room_id: RoomID, event_id: EventID, fallback: int) -> int:
        """origin_server_ts of an event, cached.

        Ordering heuristic for plan.md 9.2/10: items count as "at or before" the
        receipt position by comparing origin_server_ts. If the event can't be
        fetched, fall back to the receipt's own ts (an upper bound — may close
        gates slightly too eagerly, which self-heals on the next real message).
        """
        key = (room_id, event_id)
        if key not in self._event_ts_cache:
            try:
                event = await self.client.get_event(room_id, event_id)
            except MatrixRequestError:
                return fallback
            self._remember_event_ts(room_id, event_id, event.timestamp)
        return self._event_ts_cache[key]

    def _remember_event_ts(self, room_id: RoomID, event_id: EventID, ts: int) -> None:
        if len(self._event_ts_cache) >= _EVENT_TS_CACHE_MAX:
            self._event_ts_cache.pop(next(iter(self._event_ts_cache)))
        self._event_ts_cache[(room_id, event_id)] = ts

    # ------------------------------------------------------------------
    # Reaction buttons in inbox DMs (plan.md 4.5)
    # ------------------------------------------------------------------

    async def on_reaction(self, evt: ReactionEvent) -> None:
        if evt.sender == self.bot_mxid:
            return
        owner = await self.store.get_inbox_owner(evt.room_id)
        if owner is None or evt.sender != owner:
            return
        target = evt.content.relates_to.event_id
        if not target:
            return
        item = await self.store.get_item_by_inbox_event(EventID(target))
        if item is None:
            # Not an entry — maybe a tap on the onboarding tutorial message.
            if self.tutorial is not None:
                await self.tutorial.on_reaction(evt)
            return
        key = _normalize_reaction(evt.content.relates_to.key or "")

        if key == _normalize_reaction(REACTION_DONE):
            # Counts like a read receipt for the gate (plan.md 4.5) — the
            # primary mechanism for users with private read receipts.
            await self.store.mark_item_read(item.id)
            self.enqueue_sync(item.user_id, item.id)
            # The tapped button itself is a consumed one-shot action, not a
            # toggle — clear it so the emoji disappears (send_edit swaps the
            # bot's own ✅/⌛️ reaction to match the new state).
            self.queue.enqueue(lambda: self.inbox.redact_reaction(evt.room_id, evt.event_id))
        elif key == _normalize_reaction(REACTION_REOPEN):
            # Purely local to the inbox; origin room read state untouched.
            await self.store.mark_item_unread(item.id)
            self.enqueue_sync(item.user_id, item.id)
            self.queue.enqueue(lambda: self.inbox.redact_reaction(evt.room_id, evt.event_id))
        elif key == _normalize_reaction(REACTION_DELETE):
            dm_room_id = evt.room_id
            self.queue.enqueue(lambda: self.inbox.redact_entry(item, dm_room_id))

    # ------------------------------------------------------------------
    # Membership (plan.md 6) and room lifecycle
    # ------------------------------------------------------------------

    async def on_member(self, evt: StateEvent) -> None:
        target = UserID(evt.state_key)
        membership = evt.content.membership

        if target == self.bot_mxid:
            if membership == Membership.INVITE:
                logger.info(f"Invited to {evt.room_id}, joining")
                await self.client.join_room(evt.room_id)
                await self.register_watched_room(evt.room_id)
            elif membership in (Membership.LEAVE, Membership.BAN):
                kind = await self.store.get_room_kind(evt.room_id)
                if kind == "watched":
                    logger.info(f"Removed from {evt.room_id}, dropping room and its items")
                    await self._drop_room_items(evt.room_id)
                    await self.store.delete_room(evt.room_id)
            return

        kind = await self.store.get_room_kind(evt.room_id)
        if kind != "watched":
            return
        if membership == Membership.JOIN:
            await self.store.add_member(evt.room_id, target)
            # Eager DM creation: the inbox (and its onboarding tutorial) should
            # exist as soon as the bot knows the user, not only once something
            # is unread. get_or_create_dm is a no-op for users that have one.
            if self._eligible_for_dm(target):
                self.queue.enqueue(lambda: self.inbox.get_or_create_dm(target))
        elif membership in (Membership.LEAVE, Membership.BAN):
            await self.store.remove_member(evt.room_id, target)
            # A user who left must not keep pending entries for the room.
            dm_room_id = await self.store.get_dm_room(target)
            for item in await self.store.get_items_for_user_room(target, evt.room_id):
                if item.inbox_event_id and dm_room_id:
                    self.queue.enqueue(lambda i=item, dm=dm_room_id: self.inbox.redact_entry(i, dm))
                else:
                    await self.store.delete_item(item.id)

    async def register_watched_room(self, room_id: RoomID) -> None:
        try:
            await self.client.get_state_event(room_id, EventType.ROOM_ENCRYPTION)
            encrypted = True
        except MatrixRequestError:
            encrypted = False
        await self.store.upsert_room(room_id, kind="watched", encrypted=encrypted)
        members = await self.client.get_joined_members(room_id)
        await self.store.set_members(room_id, list(members.keys()))
        logger.info(f"Watching room {room_id} ({len(members)} members, encrypted={encrypted})")
        for user_id in members:
            if self._eligible_for_dm(user_id):
                self.queue.enqueue(lambda u=user_id: self.inbox.get_or_create_dm(u))

    def _eligible_for_dm(self, user_id: UserID) -> bool:
        return user_id != self.bot_mxid and user_id.endswith(f":{self.domain}")

    async def ensure_missing_dms(self) -> None:
        """Create inbox DMs for watched-room members that still lack one.

        Self-healing pass (startup + reconciliation interval) for members whose join the
        bot never saw as a live event — e.g. rooms that were registered before
        eager DM creation existed, or joins missed while the bot was down.
        """
        missing = [u for u in await self.store.get_users_without_dm() if self._eligible_for_dm(u)]
        if not missing:
            return
        logger.info(f"Creating inbox DMs for {len(missing)} members without one")
        for user_id in missing:
            self.queue.enqueue(lambda u=user_id: self.inbox.get_or_create_dm(u))

    async def _drop_room_items(self, room_id: RoomID) -> None:
        dm_cache: dict[UserID, RoomID | None] = {}
        for item in await self.store.get_items_for_room(room_id):
            if item.user_id not in dm_cache:
                dm_cache[item.user_id] = await self.store.get_dm_room(item.user_id)
            dm_room_id = dm_cache[item.user_id]
            if item.inbox_event_id and dm_room_id:
                self.queue.enqueue(lambda i=item, dm=dm_room_id: self.inbox.redact_entry(i, dm))
            else:
                await self.store.delete_item(item.id)

    # ------------------------------------------------------------------
    # Sending: the single item reconciler
    # ------------------------------------------------------------------

    def enqueue_sync(self, user_id: UserID, item_id: int) -> None:
        self.queue.enqueue(lambda: self._sync_item(user_id, item_id))

    async def _flush_user(self, user_id: UserID, item_ids: set[int]) -> None:
        for item_id in sorted(item_ids):
            self.enqueue_sync(user_id, item_id)

    async def _sync_item(self, user_id: UserID, item_id: int) -> None:
        """Bring the displayed inbox entry in line with the item's DB state."""
        item = await self.store.get_item(item_id)
        if item is None:
            return
        if item.state == "unread" and item.inbox_event_id is None:
            dm_room_id = await self.inbox.get_or_create_dm(user_id)
            await self.inbox.send_new(item, dm_room_id)
        elif item.state == "unread" and item.inbox_event_id and item.shown_done:
            dm_room_id = await self.inbox.get_or_create_dm(user_id)
            await self.inbox.send_edit(item, dm_room_id, done=False)
        elif item.state == "read" and item.inbox_event_id and not item.shown_done:
            dm_room_id = await self.inbox.get_or_create_dm(user_id)
            await self.inbox.send_edit(item, dm_room_id, done=True)
        # read + never sent → nothing to do; the row expires via the cleanup sweep

    def enqueue_reaction_repair(self, user_id: UserID, item_id: int) -> None:
        self.queue.enqueue(lambda: self._repair_reactions(user_id, item_id))

    async def _repair_reactions(self, user_id: UserID, item_id: int) -> None:
        """Re-add whatever button a rate-limited react() call previously dropped."""
        item = await self.store.get_item(item_id)
        if item is None or item.inbox_event_id is None:
            return
        dm_room_id = await self.inbox.get_or_create_dm(user_id)
        await self.inbox.ensure_reactions(item, dm_room_id)

    # ------------------------------------------------------------------
    # Cleanup sweep (plan.md 9.5)
    # ------------------------------------------------------------------

    async def cleanup_sweep(self) -> None:
        """Queue the redaction of every done entry whose retention has passed."""
        retention_ms = int(self.config.tuning.done_retention_minutes * 60 * 1000)
        expired = await self.store.get_expired_done_items(now_ms() - retention_ms)
        for item in expired:
            self.queue.enqueue(lambda i=item: self._redact_expired(i))
        if expired:
            logger.info(f"Cleanup sweep: {len(expired)} expired done entries")

    async def _redact_expired(self, picked: UnreadItem) -> None:
        """Redact an entry the sweep picked, unless it changed while it was queued.

        ⌛️ changes the item outside the send queue, and a backlog longer than the sweep
        interval queues the same item again, so the sweep's snapshot may be outdated.
        """
        item = await self.store.get_item(picked.id)
        if item is None or item.state != "read" or item.read_at != picked.read_at:
            return
        dm_room_id = await self.store.get_dm_room(item.user_id)
        if dm_room_id is None:
            await self.store.delete_item(item.id)
            return
        await self.inbox.redact_entry(item, dm_room_id)
