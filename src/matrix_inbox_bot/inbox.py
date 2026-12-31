"""Inbox DM management and inbox entry rendering/sending.

All homeserver writes in this module are meant to be called from inside the
SendQueue worker (the engine wraps them); they must not be called directly from
sync handlers.
"""

from __future__ import annotations

import html
import logging
from collections.abc import Awaitable, Callable
from dataclasses import replace

from mautrix.api import Method, Path
from mautrix.client import Client
from mautrix.errors import MatrixRequestError
from mautrix.types import (
    EventID,
    EventType,
    Format,
    MessageType,
    RoomCreatePreset,
    RoomID,
    TextMessageEventContent,
    UserID,
)

from .admin import SynapseAdmin
from .db import Store, UnreadItem
from .sendqueue import SendQueue, call_with_retry

logger = logging.getLogger(__name__)

# Custom content key used to find our own entries again during crash
# reconciliation (plan.md 9.6).
INBOX_META_KEY = "de.kameraspiel.inbox"

REACTION_DONE = "✅"
REACTION_REOPEN = "⌛️"
REACTION_DELETE = "🗑️"

PREVIEW_MAX_LEN = 120


class InboxManager:
    def __init__(
        self,
        client: Client,
        store: Store,
        admin: SynapseAdmin,
        room_name: str,
        server_domain: str,
        queue: SendQueue,
    ) -> None:
        self.client = client
        self.store = store
        self.admin = admin
        self.room_name = room_name
        self.server_domain = server_domain
        self.queue = queue
        self._room_name_cache: dict[RoomID, str] = {}
        self._displayname_cache: dict[UserID, str] = {}
        # Set by bot wiring; called (inside the queue worker) right after a DM was
        # created so the onboarding tutorial lands before the first real entry.
        self.on_dm_created: Callable[[UserID, RoomID], Awaitable[None]] | None = None

    # --- inbox DM lifecycle ---

    async def get_or_create_dm(self, user_id: UserID) -> RoomID:
        dm_room_id = await self.store.get_dm_room(user_id)
        if dm_room_id is not None:
            return dm_room_id
        logger.info(f"Creating inbox DM for {user_id}")
        dm_room_id = await self.client.create_room(
            preset=RoomCreatePreset.TRUSTED_PRIVATE,
            name=self.room_name,
            topic=(
                "Ungelesene Updates aus deinen Räumen. Stummschalten = Abmelden."
                " FluffyChat-Tipp: „Geschwärzte Nachrichten verstecken“ aktivieren,"
                " damit gelöschte Einträge ganz verschwinden."
            ),
            is_direct=True,
        )
        try:
            await self.admin.force_join(user_id, dm_room_id)
        except Exception:
            # Fail fast: without the user in it the DM is useless; drop it so the
            # next attempt starts clean instead of leaving a half-created room.
            logger.exception(f"Force-join failed, abandoning DM {dm_room_id} for {user_id}")
            await self.client.leave_room(dm_room_id)
            raise
        await self.store.set_dm_room(user_id, dm_room_id)
        await self.store.upsert_room(dm_room_id, kind="inbox", encrypted=False)
        if self.on_dm_created is not None:
            await self.on_dm_created(user_id, dm_room_id)
        return dm_room_id

    # --- rendering ---

    def _permalink(self, room_id: RoomID, event_id: EventID) -> str:
        return f"https://matrix.to/#/{room_id}/{event_id}?via={self.server_domain}"

    async def _room_display_name(self, room_id: RoomID) -> str:
        if room_id not in self._room_name_cache:
            try:
                content = await self.client.get_state_event(room_id, EventType.ROOM_NAME)
                self._room_name_cache[room_id] = content.name or str(room_id)
            except MatrixRequestError:
                self._room_name_cache[room_id] = str(room_id)
        return self._room_name_cache[room_id]

    async def _sender_display_name(self, user_id: UserID) -> str:
        if user_id not in self._displayname_cache:
            try:
                displayname = await self.client.get_displayname(user_id)
                self._displayname_cache[user_id] = displayname or str(user_id)
            except MatrixRequestError:
                self._displayname_cache[user_id] = str(user_id)
        return self._displayname_cache[user_id]

    def invalidate_room_name(self, room_id: RoomID) -> None:
        self._room_name_cache.pop(room_id, None)

    def invalidate_displayname(self, user_id: UserID) -> None:
        self._displayname_cache.pop(user_id, None)

    async def render(self, item: UnreadItem, done: bool) -> TextMessageEventContent:
        room_name = await self._room_display_name(item.room_id)
        sender_name = await self._sender_display_name(item.sender)
        link = self._permalink(item.room_id, item.source_event_id)

        if item.is_mention:
            label = f"💬 {sender_name} hat dich in {room_name} erwähnt"
        elif item.thread_id is not None:
            label = f"🧵 Neue Antwort von {sender_name} in einem Thread in {room_name}"
        else:
            label = f"📩 Neue Nachricht von {sender_name} in {room_name}"

        preview = f": „{item.preview}“" if item.preview else ""
        if item.thread_id is not None:
            # FluffyChat cannot jump to thread replies (lands at the chat end), but
            # jumping to the thread root works; Element opens the thread panel from
            # the reply link. Offer both.
            root_link = self._permalink(item.room_id, item.thread_id)
            body = f"{label}{preview}\n→ FluffyChat: {root_link}\n→ Element: {link}"
            # Client labels stay OUTSIDE the <a> tags: FluffyChat replaces matrix.to
            # links with a room pill and discards the anchor text.
            links_html = (
                f'FluffyChat: <a href="{root_link}">Thread</a>'
                f' · Element: <a href="{link}">Nachricht</a>'
            )
        else:
            body = f"{label}{preview}\n→ {link}"
            links_html = f'<a href="{link}">Zur Nachricht</a>'
        html_core = f"{html.escape(label)}{html.escape(preview)} — {links_html}"
        if done:
            body = f"✅ {body}"
            html_core = f"✅ <del>{html_core}</del>"

        content = TextMessageEventContent(
            msgtype=MessageType.TEXT,
            body=body,
            format=Format.HTML,
            formatted_body=html_core,
        )
        content[INBOX_META_KEY] = {
            "item_id": item.id,
            "source_event_id": item.source_event_id,
        }
        return content

    # --- throttled + retried homeserver writes (plan.md 10) ---
    #
    # Every individual write goes through SendQueue.throttle() here, not just once
    # per queued task: a single task like send_new makes several calls (message +
    # reactions), and those were previously un-paced against each other, which is
    # what let Synapse's rate limiter reject one of them mid-burst. Transient
    # failures (rate limit, dropped connection) are retried with backoff; anything
    # else fails fast and is left for get_items_needing_reaction_repair to heal.

    async def _send(self, room_id: RoomID, content: TextMessageEventContent) -> EventID:
        await self.queue.throttle()
        return await call_with_retry(
            lambda: self.client.send_message_event(room_id, EventType.ROOM_MESSAGE, content)
        )

    async def _react(self, room_id: RoomID, event_id: EventID, key: str) -> EventID:
        await self.queue.throttle()
        try:
            return await call_with_retry(lambda: self.client.react(room_id, event_id, key))
        except MatrixRequestError as e:
            if e.errcode != "M_DUPLICATE_ANNOTATION":
                raise
            # The reaction already exists on the server but its event id was never
            # recorded (rows from before the reaction-tracking columns, or a crash
            # between react() and the DB write). Recover the id instead of failing,
            # otherwise the repair pass would retry this forever.
            existing = await self._find_own_reaction(room_id, event_id, key)
            if existing is None:
                raise
            logger.info(f"Recovered existing {key} reaction {existing} on {event_id}")
            return existing

    async def _find_own_reaction(
        self, room_id: RoomID, event_id: EventID, key: str
    ) -> EventID | None:
        """Look up the bot's own reaction event for a key via the relations API."""
        resp = await self.client.api.request(
            Method.GET,
            Path.v1.rooms[room_id].relations[event_id]["m.annotation"]["m.reaction"],
        )
        for evt in resp.get("chunk", []):
            relates_to = evt.get("content", {}).get("m.relates_to", {})
            if evt.get("sender") == self.client.mxid and relates_to.get("key") == key:
                return EventID(evt["event_id"])
        return None

    async def redact_reaction(self, room_id: RoomID, event_id: EventID) -> None:
        await self.queue.throttle()
        try:
            await call_with_retry(lambda: self.client.redact(room_id, event_id))
        except MatrixRequestError as e:
            logger.warning(f"Redacting reaction {event_id} failed: {e}")

    # --- sending (called from inside the SendQueue worker) ---

    async def send_new(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        content = await self.render(item, done=False)
        event_id = await self._send(dm_room_id, content)
        await self.store.set_inbox_event(item.id, event_id)
        await self.store.set_shown_done(item.id, False)
        item = replace(item, inbox_event_id=event_id, shown_done=False)
        await self.ensure_reactions(item, dm_room_id)

    async def send_edit(self, item: UnreadItem, dm_room_id: RoomID, done: bool) -> None:
        assert item.inbox_event_id is not None
        content = await self.render(item, done=done)
        # mautrix builds m.new_content and the "* " fallback body on serialize.
        content.set_edit(item.inbox_event_id)
        await self._send(dm_room_id, content)
        await self.store.set_shown_done(item.id, done)
        await self.ensure_reactions(replace(item, shown_done=done), dm_room_id)

    async def ensure_reactions(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        """Make the visible buttons match item.shown_done, adding/removing as needed.

        Idempotent — safe to call after every state transition *and* as a periodic
        repair pass (plan.md 10) for entries a rate-limited react() call left with a
        button missing. Done entries show ⌛️ (reopen) instead of ✅ (already read);
        active entries show ✅ instead of ⌛️ (nothing to reopen yet). 🗑️ is
        state-independent and only ever added once.
        """
        assert item.inbox_event_id is not None
        if item.delete_reaction_event_id is None:
            delete_id = await self._react(dm_room_id, item.inbox_event_id, REACTION_DELETE)
            await self.store.set_delete_reaction(item.id, delete_id)
        if item.shown_done:
            if item.done_reaction_event_id is not None:
                await self.redact_reaction(dm_room_id, item.done_reaction_event_id)
                await self.store.set_done_reaction(item.id, None)
            if item.reopen_reaction_event_id is None:
                reopen_id = await self._react(dm_room_id, item.inbox_event_id, REACTION_REOPEN)
                await self.store.set_reopen_reaction(item.id, reopen_id)
        else:
            if item.reopen_reaction_event_id is not None:
                await self.redact_reaction(dm_room_id, item.reopen_reaction_event_id)
                await self.store.set_reopen_reaction(item.id, None)
            if item.done_reaction_event_id is None:
                done_id = await self._react(dm_room_id, item.inbox_event_id, REACTION_DONE)
                await self.store.set_done_reaction(item.id, done_id)

    async def redact_entry(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        if item.inbox_event_id is not None:
            await self.queue.throttle()
            try:
                await call_with_retry(lambda: self.client.redact(dm_room_id, item.inbox_event_id))
            except MatrixRequestError as e:
                logger.warning(f"Redacting inbox entry {item.inbox_event_id} failed: {e}")
        await self.store.delete_item(item.id)
