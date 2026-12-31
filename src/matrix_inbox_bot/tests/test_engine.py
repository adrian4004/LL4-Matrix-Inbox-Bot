"""Tests for the engine: filtering, gate, receipts, reaction buttons, reconciler."""

from __future__ import annotations

from typing import Any

import pytest
from mautrix.errors import MatrixRequestError
from mautrix.types import (
    EventID,
    MessageEvent,
    ReactionEvent,
    ReceiptEvent,
    RoomID,
    StateEvent,
    UserID,
)

from matrix_inbox_bot.config import Config
from matrix_inbox_bot.db import Store, UnreadItem
from matrix_inbox_bot.engine import Engine

ROOM = RoomID("!room:example.org")
DM = RoomID("!dm:example.org")
ALICE = UserID("@alice:example.org")
BOB = UserID("@bob:example.org")
REMOTE = UserID("@carol:other.org")
BOT = UserID("@inbox:example.org")


class FakeClient:
    """get_event always fails → the engine falls back to the receipt's own ts."""

    def __init__(self) -> None:
        self.get_event_calls = 0

    async def get_event(self, room_id: RoomID, event_id: EventID) -> Any:
        self.get_event_calls += 1
        raise MatrixRequestError()


class FakeInbox:
    """Records reconciler calls instead of talking to the homeserver."""

    def __init__(self, store: Store) -> None:
        self.store = store
        self.sent_new: list[int] = []
        self.sent_edit: list[tuple[int, bool]] = []
        self.redacted: list[int] = []
        self.redacted_reactions: list[tuple[RoomID, EventID]] = []
        self.reactions_ensured: list[int] = []
        self.dm_requests: list[UserID] = []

    async def get_or_create_dm(self, user_id: UserID) -> RoomID:
        self.dm_requests.append(user_id)
        await self.store.set_dm_room(user_id, DM)
        return DM

    async def send_new(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        self.sent_new.append(item.id)
        await self.store.set_inbox_event(item.id, EventID(f"$inbox{item.id}"))
        await self.store.set_shown_done(item.id, False)

    async def send_edit(self, item: UnreadItem, dm_room_id: RoomID, done: bool) -> None:
        self.sent_edit.append((item.id, done))
        await self.store.set_shown_done(item.id, done)

    async def redact_entry(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        self.redacted.append(item.id)
        await self.store.delete_item(item.id)

    async def redact_reaction(self, room_id: RoomID, event_id: EventID) -> None:
        self.redacted_reactions.append((room_id, event_id))

    async def ensure_reactions(self, item: UnreadItem, dm_room_id: RoomID) -> None:
        self.reactions_ensured.append(item.id)


class FakeQueue:
    """Collects enqueued send callables; drain() runs them synchronously."""

    def __init__(self) -> None:
        self.fns: list[Any] = []

    def enqueue(self, fn: Any) -> None:
        self.fns.append(fn)

    async def drain(self) -> None:
        fns, self.fns = self.fns, []
        for fn in fns:
            await fn()


@pytest.fixture
async def engine(config: Config, store: Store) -> Engine:
    eng = Engine(
        client=FakeClient(),  # type: ignore[arg-type]
        store=store,
        inbox=FakeInbox(store),  # type: ignore[arg-type]
        queue=FakeQueue(),  # type: ignore[arg-type]
        config=config,
    )
    await store.upsert_room(ROOM, kind="watched", encrypted=False)
    await store.set_members(ROOM, [ALICE, BOB, REMOTE, BOT])
    return eng


def _message(
    event_id: str,
    sender: UserID = ALICE,
    ts: int = 1000,
    body: str = "hallo",
    relates_to: dict[str, Any] | None = None,
    mentions: list[str] | None = None,
) -> MessageEvent:
    content: dict[str, Any] = {"msgtype": "m.text", "body": body}
    if relates_to:
        content["m.relates_to"] = relates_to
    if mentions:
        content["m.mentions"] = {"user_ids": mentions}
    return MessageEvent.deserialize(
        {
            "type": "m.room.message",
            "room_id": str(ROOM),
            "event_id": event_id,
            "sender": str(sender),
            "origin_server_ts": ts,
            "content": content,
        }
    )


def _receipt(event_id: str, user_id: UserID, ts: int, thread_id: str | None = None) -> ReceiptEvent:
    data: dict[str, Any] = {"ts": ts}
    if thread_id is not None:
        data["thread_id"] = thread_id
    return ReceiptEvent.deserialize(
        {
            "type": "m.receipt",
            "room_id": str(ROOM),
            "content": {event_id: {"m.read": {str(user_id): data}}},
        }
    )


def _reaction(room_id: RoomID, sender: UserID, target: str, key: str) -> ReactionEvent:
    return ReactionEvent.deserialize(
        {
            "type": "m.reaction",
            "room_id": str(room_id),
            "event_id": "$reaction",
            "sender": str(sender),
            "origin_server_ts": 5000,
            "content": {
                "m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}
            },
        }
    )


def _member(user_id: UserID, membership: str) -> StateEvent:
    return StateEvent.deserialize(
        {
            "type": "m.room.member",
            "room_id": str(ROOM),
            "event_id": "$member",
            "sender": str(user_id),
            "state_key": str(user_id),
            "origin_server_ts": 5000,
            "content": {"membership": membership},
        }
    )


async def test_message_creates_items_only_for_other_local_members(
    engine: Engine, store: Store
) -> None:
    """Sender, bot and remote users get no entry; other local members do."""
    await engine.on_message(_message("$e1"))
    assert len(await store.get_items_for_user_room(BOB, ROOM)) == 1
    assert await store.get_items_for_user_room(ALICE, ROOM) == []
    assert await store.get_items_for_user_room(REMOTE, ROOM) == []
    assert await store.get_last_processed(ROOM) == "$e1"


async def test_gate_blocks_second_message_but_not_mentions(engine: Engine, store: Store) -> None:
    """Only the first unread message per room opens an entry; mentions always do."""
    await engine.on_message(_message("$e1"))
    await engine.on_message(_message("$e2", ts=1100))
    items = await store.get_items_for_user_room(BOB, ROOM)
    assert [i.source_event_id for i in items] == ["$e1"]

    await engine.on_message(_message("$e3", ts=1200, mentions=[str(BOB)]))
    items = await store.get_items_for_user_room(BOB, ROOM)
    assert {i.source_event_id for i in items} == {"$e1", "$e3"}
    mention = next(i for i in items if i.source_event_id == "$e3")
    assert mention.is_mention
    # Mentions bypass the debounce buffer and go straight to the send queue.
    assert len(engine.queue.fns) == 1  # type: ignore[attr-defined]


async def test_thread_reply_gates_separately_from_main_timeline(
    engine: Engine, store: Store
) -> None:
    """Main timeline and each thread each get their own first-unread entry."""
    await engine.on_message(_message("$e1"))
    await engine.on_message(
        _message("$t1", ts=1100, relates_to={"rel_type": "m.thread", "event_id": "$e1"})
    )
    items = await store.get_items_for_user_room(BOB, ROOM)
    assert {(i.source_event_id, i.thread_id) for i in items} == {
        ("$e1", None),
        ("$t1", "$e1"),
    }


async def test_edits_do_not_create_items(engine: Engine, store: Store) -> None:
    """m.replace edits are not new messages but still advance last_processed."""
    await engine.on_message(
        _message("$edit", relates_to={"rel_type": "m.replace", "event_id": "$orig"})
    )
    assert await store.get_items_for_user_room(BOB, ROOM) == []
    assert await store.get_last_processed(ROOM) == "$edit"


async def test_receipt_marks_items_read_up_to_position(engine: Engine, store: Store) -> None:
    """An unthreaded receipt closes all items up to its position (ts fallback)."""
    await engine.on_message(_message("$e1", ts=1000))
    await engine.on_message(_message("$m1", ts=1200, mentions=[str(BOB)]))
    late = await store.create_item(
        user_id=BOB,
        room_id=ROOM,
        thread_id=None,
        source_event_id=EventID("$late"),
        source_ts=9000,
        sender=ALICE,
        preview=None,
        is_mention=True,
    )
    assert late is not None

    await engine.on_receipt(_receipt("$m1", BOB, ts=1200))
    items = {i.source_event_id: i.state for i in await store.get_items_for_user_room(BOB, ROOM)}
    assert items == {"$e1": "read", "$m1": "read", "$late": "unread"}


async def test_receipt_on_seen_message_skips_event_fetch(engine: Engine, store: Store) -> None:
    """on_message feeds the ts cache, so receipts for seen events need no GET /event."""
    await engine.on_message(_message("$e1", ts=1000))
    await engine.on_receipt(_receipt("$e1", BOB, ts=2000))
    assert engine.client.get_event_calls == 0  # type: ignore[attr-defined]
    items = await store.get_items_for_user_room(BOB, ROOM)
    assert [(i.source_event_id, i.state) for i in items] == [("$e1", "read")]


async def test_receipt_on_unseen_event_falls_back_to_fetch(engine: Engine, store: Store) -> None:
    """Receipts for events from before the bot started still try GET /event once."""
    await engine.on_message(_message("$e1", ts=1000))
    await engine.on_receipt(_receipt("$unseen", BOB, ts=2000))
    assert engine.client.get_event_calls == 1  # type: ignore[attr-defined]


async def test_threaded_receipt_leaves_other_threads_alone(engine: Engine, store: Store) -> None:
    """A receipt for one thread must not close main-timeline entries."""
    await engine.on_message(_message("$e1", ts=1000))
    await engine.on_message(
        _message("$t1", ts=1100, relates_to={"rel_type": "m.thread", "event_id": "$e1"})
    )
    await engine.on_receipt(_receipt("$t1", BOB, ts=1100, thread_id="$e1"))
    items = {i.source_event_id: i.state for i in await store.get_items_for_user_room(BOB, ROOM)}
    assert items == {"$e1": "unread", "$t1": "read"}


async def test_receipt_opens_no_entry_for_a_user_who_left(engine: Engine, store: Store) -> None:
    """The leave cleanup is over by then and would not remove a new entry (plan.md 6)."""
    await _item_with_inbox_event(store)  # stays until the queued redaction ran
    await engine.on_message(_message("$m1", ts=1100))
    await engine.on_member(_member(BOB, "leave"))

    await engine.on_receipt(_receipt("$src", BOB, ts=1000))

    items = {i.source_event_id: i.state for i in await store.get_items_for_user_room(BOB, ROOM)}
    assert items == {"$src": "read"}


async def test_receipt_opens_the_oldest_unread_message(engine: Engine, store: Store) -> None:
    """Backfill delivers older messages after the newer ones of the batch itself."""
    for event_id, ts in (("$m0", 1000), ("$m3", 1300), ("$m1", 1100), ("$m2", 1200)):
        await engine.on_message(_message(event_id, ts=ts))

    await engine.on_receipt(_receipt("$m1", BOB, ts=1100))

    items = {i.source_event_id: i.state for i in await store.get_items_for_user_room(BOB, ROOM)}
    assert items == {"$m0": "read", "$m2": "unread"}


async def test_receipt_opens_no_second_entry_next_to_an_open_one(
    engine: Engine, store: Store
) -> None:
    """Re-opening an old entry leaves two open; closing one must not add another."""
    await engine.on_message(_message("$m0", ts=1000))
    (reopened,) = await store.get_items_for_user_room(BOB, ROOM)
    await store.mark_item_read(reopened.id)
    await engine.on_message(_message("$m1", ts=1100))
    await store.mark_item_unread(reopened.id)
    await engine.on_message(_message("$m2", ts=1200))

    await engine.on_receipt(_receipt("$m0", BOB, ts=1000))

    items = {i.source_event_id: i.state for i in await store.get_items_for_user_room(BOB, ROOM)}
    assert items == {"$m0": "read", "$m1": "unread"}


async def _item_with_inbox_event(store: Store) -> UnreadItem:
    item = await store.create_item(
        user_id=BOB,
        room_id=ROOM,
        thread_id=None,
        source_event_id=EventID("$src"),
        source_ts=1000,
        sender=ALICE,
        preview=None,
        is_mention=False,
    )
    assert item is not None
    await store.set_dm_room(BOB, DM)
    await store.set_inbox_event(item.id, EventID("$inbox1"))
    return item


async def test_done_reaction_marks_read_and_reopen_reverts(engine: Engine, store: Store) -> None:
    """✅ closes the entry, ⌛ (with or without variation selector) reopens it."""
    item = await _item_with_inbox_event(store)

    await engine.on_reaction(_reaction(DM, BOB, "$inbox1", "✅"))
    assert (await store.get_item(item.id)).state == "read"  # type: ignore[union-attr]

    await engine.on_reaction(_reaction(DM, BOB, "$inbox1", "⌛"))
    assert (await store.get_item(item.id)).state == "unread"  # type: ignore[union-attr]


async def test_reaction_click_is_redacted_after_use(engine: Engine, store: Store) -> None:
    """The tapped ✅/⌛️ is a one-shot action, not a toggle — it must disappear."""
    await _item_with_inbox_event(store)

    await engine.on_reaction(_reaction(DM, BOB, "$inbox1", "✅"))
    await engine.queue.drain()  # type: ignore[attr-defined]
    assert (DM, EventID("$reaction")) in engine.inbox.redacted_reactions  # type: ignore[attr-defined]


async def test_reactions_from_non_owner_are_ignored(engine: Engine, store: Store) -> None:
    """Only the inbox owner's reactions count."""
    item = await _item_with_inbox_event(store)
    await engine.on_reaction(_reaction(DM, ALICE, "$inbox1", "✅"))
    assert (await store.get_item(item.id)).state == "unread"  # type: ignore[union-attr]


async def test_reaction_repair_reaches_ensure_reactions(engine: Engine, store: Store) -> None:
    """plan.md 10: the reconciliation pass heals entries missing a button reaction."""
    item = await _item_with_inbox_event(store)

    engine.enqueue_reaction_repair(BOB, item.id)
    await engine.queue.drain()  # type: ignore[attr-defined]

    assert engine.inbox.reactions_ensured == [item.id]  # type: ignore[attr-defined]


async def test_reaction_repair_skips_deleted_item(engine: Engine, store: Store) -> None:
    """A repair enqueued before the item was deleted must not resurrect it."""
    item = await _item_with_inbox_event(store)
    await store.delete_item(item.id)

    engine.enqueue_reaction_repair(BOB, item.id)
    await engine.queue.drain()  # type: ignore[attr-defined]

    assert engine.inbox.reactions_ensured == []  # type: ignore[attr-defined]


async def test_delete_reaction_redacts_entry(engine: Engine, store: Store) -> None:
    """🗑️ redacts the inbox entry and drops the item."""
    item = await _item_with_inbox_event(store)
    await engine.on_reaction(_reaction(DM, BOB, "$inbox1", "🗑️"))
    await engine.queue.drain()  # type: ignore[attr-defined]
    assert engine.inbox.redacted == [item.id]  # type: ignore[attr-defined]
    assert await store.get_item(item.id) is None


async def test_leaving_member_loses_pending_items(engine: Engine, store: Store) -> None:
    """A user who leaves a room keeps no pending entries for it."""
    await engine.on_message(_message("$e1"))
    await engine.on_member(_member(BOB, "leave"))
    assert await store.get_items_for_user_room(BOB, ROOM) == []
    assert BOB not in await store.get_members(ROOM)


async def test_join_creates_dm_eagerly_for_local_users(engine: Engine, store: Store) -> None:
    """A local user joining a watched room gets an inbox DM right away."""
    newcomer = UserID("@dave:example.org")
    await engine.on_member(_member(newcomer, "join"))
    await engine.on_member(_member(UserID("@eve:other.org"), "join"))  # remote: no DM
    await engine.queue.drain()  # type: ignore[attr-defined]
    assert engine.inbox.dm_requests == [newcomer]  # type: ignore[attr-defined]


async def test_ensure_missing_dms_backfills_watched_members(engine: Engine, store: Store) -> None:
    """The self-healing pass creates DMs only for local members lacking one."""
    await store.set_dm_room(ALICE, DM)  # already has one
    await engine.ensure_missing_dms()
    await engine.queue.drain()  # type: ignore[attr-defined]
    # ROOM members are ALICE, BOB, REMOTE, BOT → only BOB qualifies.
    assert engine.inbox.dm_requests == [BOB]  # type: ignore[attr-defined]

    # Second pass is a no-op — everyone eligible has a DM now.
    await engine.ensure_missing_dms()
    await engine.queue.drain()  # type: ignore[attr-defined]
    assert engine.inbox.dm_requests == [BOB]  # type: ignore[attr-defined]


async def test_sync_item_reconciles_all_display_states(engine: Engine, store: Store) -> None:
    """The reconciler sends exactly what the DB state requires — nothing else."""
    inbox: Any = engine.inbox
    item = await store.create_item(
        user_id=BOB,
        room_id=ROOM,
        thread_id=None,
        source_event_id=EventID("$src"),
        source_ts=1000,
        sender=ALICE,
        preview=None,
        is_mention=False,
    )
    assert item is not None

    # unread + never sent → send_new
    await engine._sync_item(BOB, item.id)
    assert inbox.sent_new == [item.id]

    # unchanged state → no-op
    await engine._sync_item(BOB, item.id)
    assert inbox.sent_new == [item.id] and inbox.sent_edit == []

    # read + shown as open → done-edit
    await store.mark_item_read(item.id)
    await engine._sync_item(BOB, item.id)
    assert inbox.sent_edit == [(item.id, True)]

    # reopened + shown as done → un-done-edit
    await store.mark_item_unread(item.id)
    await engine._sync_item(BOB, item.id)
    assert inbox.sent_edit == [(item.id, True), (item.id, False)]

    # vanished item → no-op
    await store.delete_item(item.id)
    await engine._sync_item(BOB, item.id)
    assert inbox.sent_edit == [(item.id, True), (item.id, False)]
