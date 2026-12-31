"""Tests for inbox entry rendering (German labels, permalinks, done styling)."""

from __future__ import annotations

import itertools

import pytest
from mautrix.types import EventID, EventType, RoomID, UserID

from matrix_inbox_bot.db import Store, UnreadItem
from matrix_inbox_bot.inbox import (
    INBOX_META_KEY,
    REACTION_DELETE,
    REACTION_DONE,
    REACTION_REOPEN,
    InboxManager,
)
from matrix_inbox_bot.sendqueue import SendQueue

ROOM = RoomID("!room:example.org")
DM = RoomID("!dm:example.org")


class _FakeNameContent:
    name = "Projektraum"


class _FakeClient:
    """Room/displayname lookups for render(), plus tracked react/redact calls."""

    def __init__(self) -> None:
        self.reacted: list[tuple[RoomID, EventID, str]] = []
        self.redacted: list[tuple[RoomID, EventID]] = []
        self._ids = (EventID(f"$reaction{i}") for i in itertools.count(1))

    async def get_state_event(self, room_id: RoomID, event_type: EventType) -> _FakeNameContent:
        return _FakeNameContent()

    async def get_displayname(self, user_id: UserID) -> str:
        return "Alice"

    async def send_message_event(
        self, room_id: RoomID, event_type: EventType, content: object
    ) -> EventID:
        return EventID("$inbox1")

    async def react(self, room_id: RoomID, event_id: EventID, key: str) -> EventID:
        reaction_id = next(self._ids)
        self.reacted.append((room_id, event_id, key))
        return reaction_id

    async def redact(self, room_id: RoomID, event_id: EventID) -> None:
        self.redacted.append((room_id, event_id))


@pytest.fixture
def inbox() -> InboxManager:
    return InboxManager(
        client=_FakeClient(),  # type: ignore[arg-type]
        store=None,  # type: ignore[arg-type]  # render() never touches the store
        admin=None,  # type: ignore[arg-type]
        room_name="📥 Inbox",
        server_domain="example.org",
        queue=SendQueue(rate_per_second=10_000.0),
    )


@pytest.fixture
def inbox_with_store(store: Store) -> InboxManager:
    """A real store behind the manager, for tests that exercise send_new/send_edit."""
    return InboxManager(
        client=_FakeClient(),  # type: ignore[arg-type]
        store=store,
        admin=None,  # type: ignore[arg-type]
        room_name="📥 Inbox",
        server_domain="example.org",
        queue=SendQueue(rate_per_second=10_000.0),
    )


def _item(
    thread_id: str | None = None,
    is_mention: bool = False,
    preview: str | None = "hallo zusammen",
) -> UnreadItem:
    return UnreadItem(
        id=1,
        user_id=UserID("@bob:example.org"),
        room_id=ROOM,
        thread_id=EventID(thread_id) if thread_id else None,
        source_event_id=EventID("$src"),
        source_ts=1000,
        sender=UserID("@alice:example.org"),
        preview=preview,
        is_mention=is_mention,
        state="unread",
        read_at=None,
        inbox_event_id=None,
        shown_done=False,
        done_reaction_event_id=None,
        reopen_reaction_event_id=None,
        delete_reaction_event_id=None,
    )


async def test_render_plain_message(inbox: InboxManager) -> None:
    """A main-timeline message renders with sender, room name, preview and link."""
    content = await inbox.render(_item(), done=False)
    assert content.body.startswith("📩 Neue Nachricht von Alice in Projektraum")
    assert "„hallo zusammen“" in content.body
    assert f"https://matrix.to/#/{ROOM}/$src?via=example.org" in content.body
    assert content.formatted_body is not None
    assert "Zur Nachricht" in content.formatted_body


async def test_render_thread_and_mention_labels(inbox: InboxManager) -> None:
    """Thread replies and mentions get their own labels."""
    thread = await inbox.render(_item(thread_id="$thread"), done=False)
    assert thread.body.startswith("🧵 Neue Antwort von Alice in einem Thread in Projektraum")
    # Thread entries link both the root (works in FluffyChat) and the reply (Element).
    assert f"→ FluffyChat: https://matrix.to/#/{ROOM}/$thread?via=example.org" in thread.body
    assert f"→ Element: https://matrix.to/#/{ROOM}/$src?via=example.org" in thread.body
    assert thread.formatted_body is not None
    # Labels must be outside the <a> tags — FluffyChat pillifies matrix.to links
    # and discards the anchor text.
    assert "FluffyChat: <a href=" in thread.formatted_body
    assert "Element: <a href=" in thread.formatted_body

    mention = await inbox.render(_item(is_mention=True), done=False)
    assert mention.body.startswith("💬 Alice hat dich in Projektraum erwähnt")


async def test_render_done_strikes_through(inbox: InboxManager) -> None:
    """The done edit prefixes a checkmark and strikes the HTML body through."""
    content = await inbox.render(_item(), done=True)
    assert content.body.startswith("✅ ")
    assert content.formatted_body is not None
    assert "<del>" in content.formatted_body


async def test_render_without_preview(inbox: InboxManager) -> None:
    """Encrypted rooms have no preview; the entry stays well-formed."""
    content = await inbox.render(_item(preview=None), done=False)
    assert "„" not in content.body


async def test_render_embeds_reconciliation_metadata(inbox: InboxManager) -> None:
    """Entries carry the custom key used to find them again after a crash."""
    content = await inbox.render(_item(), done=False)
    assert content[INBOX_META_KEY] == {"item_id": 1, "source_event_id": "$src"}


async def test_render_escapes_html_in_preview(inbox: InboxManager) -> None:
    """User-controlled preview text must not inject HTML into the entry."""
    content = await inbox.render(_item(preview="<b>bold</b>"), done=False)
    assert content.formatted_body is not None
    assert "<b>" not in content.formatted_body
    assert "&lt;b&gt;" in content.formatted_body


async def _create_and_send(inbox_with_store: InboxManager, store: Store) -> UnreadItem:
    item = await store.create_item(
        user_id=UserID("@bob:example.org"),
        room_id=ROOM,
        thread_id=None,
        source_event_id=EventID("$src"),
        source_ts=1000,
        sender=UserID("@alice:example.org"),
        preview="hallo",
        is_mention=False,
    )
    assert item is not None
    await inbox_with_store.send_new(item, DM)
    return await store.get_item(item.id)  # type: ignore[return-value]


async def test_send_new_only_sets_done_and_delete_reactions(
    inbox_with_store: InboxManager, store: Store
) -> None:
    """A fresh entry offers ✅/🗑️ — ⌛️ (reopen) is meaningless before it's done."""
    await _create_and_send(inbox_with_store, store)
    keys = [key for _, _, key in inbox_with_store.client.reacted]  # type: ignore[attr-defined]
    assert sorted(keys) == sorted([REACTION_DONE, REACTION_DELETE])


async def test_send_edit_done_swaps_check_for_hourglass(
    inbox_with_store: InboxManager, store: Store
) -> None:
    """Marking done redacts the ✅ button and shows ⌛️ instead."""
    item = await _create_and_send(inbox_with_store, store)
    client = inbox_with_store.client  # type: ignore[attr-defined]
    done_reaction_id = item.done_reaction_event_id

    await inbox_with_store.send_edit(item, DM, done=True)

    assert (DM, done_reaction_id) in client.redacted
    item_after = await store.get_item(item.id)
    assert item_after is not None
    assert item_after.done_reaction_event_id is None
    assert item_after.reopen_reaction_event_id is not None
    assert client.reacted[-1] == (DM, item.inbox_event_id, REACTION_REOPEN)


async def test_send_edit_reopen_swaps_hourglass_back_for_check(
    inbox_with_store: InboxManager, store: Store
) -> None:
    """Reopening redacts the ⌛️ button and shows ✅ again, so it can be re-marked done."""
    item = await _create_and_send(inbox_with_store, store)
    await inbox_with_store.send_edit(item, DM, done=True)
    done_item = await store.get_item(item.id)
    assert done_item is not None
    client = inbox_with_store.client  # type: ignore[attr-defined]
    reopen_reaction_id = done_item.reopen_reaction_event_id

    await inbox_with_store.send_edit(done_item, DM, done=False)

    assert (DM, reopen_reaction_id) in client.redacted
    item_after = await store.get_item(item.id)
    assert item_after is not None
    assert item_after.reopen_reaction_event_id is None
    assert item_after.done_reaction_event_id is not None
    assert client.reacted[-1] == (DM, item.inbox_event_id, REACTION_DONE)
