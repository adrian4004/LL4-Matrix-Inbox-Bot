"""Tests for fetching and applying current read-receipt positions."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
from mautrix.errors import MatrixConnectionError
from mautrix.types import EventID, RoomID, UserID

from matrix_inbox_bot.config import Config
from matrix_inbox_bot.db import Store, UnreadItem
from matrix_inbox_bot.engine import Engine
from matrix_inbox_bot.receipts import reconcile_receipts

ROOM = RoomID("!room:example.org")
ALICE = UserID("@alice:example.org")
BOB = UserID("@bob:example.org")
DAVE = UserID("@dave:example.org")

EVENT_TS = {"$early": 500, "$late": 5000}


class FakeClient:
    def __init__(self) -> None:
        self.receipt_events: list[dict[str, Any]] = []
        self.sync_calls: list[dict[str, Any]] = []
        self.fetched_events: list[EventID] = []

    def add_receipt(self, event_id: str, user_id: UserID, thread_id: str | None = None) -> None:
        data: dict[str, Any] = {"ts": 9000}
        if thread_id:
            data["thread_id"] = thread_id
        self.receipt_events.append(
            {"type": "m.receipt", "content": {event_id: {"m.read": {user_id: data}}}}
        )

    async def sync(self, **kwargs: Any) -> dict[str, Any]:
        self.sync_calls.append(kwargs)
        typing = {"type": "m.typing", "content": {"user_ids": [BOB]}}
        room = {"ephemeral": {"events": [typing, *self.receipt_events]}}
        return {"next_batch": "s9", "rooms": {"join": {ROOM: room}}}

    async def get_event(self, room_id: RoomID, event_id: EventID) -> Any:
        self.fetched_events.append(event_id)
        if event_id not in EVENT_TS:
            raise MatrixConnectionError("connection lost")
        return SimpleNamespace(timestamp=EVENT_TS[event_id])


@pytest.fixture
def client() -> FakeClient:
    return FakeClient()


@pytest.fixture
async def engine(config: Config, store: Store, client: FakeClient) -> Engine:
    await store.upsert_room(ROOM, kind="watched", encrypted=False)
    return Engine(
        client=client,  # type: ignore[arg-type]
        store=store,
        inbox=None,  # type: ignore[arg-type]
        queue=SimpleNamespace(enqueue=lambda fn: None),  # type: ignore[arg-type]
        config=config,
    )


async def _item(store: Store, event_id: str, thread_id: str | None = None) -> UnreadItem:
    item = await store.create_item(
        user_id=BOB,
        room_id=ROOM,
        thread_id=EventID(thread_id) if thread_id else None,
        source_event_id=EventID(event_id),
        source_ts=1000,
        sender=ALICE,
        preview=None,
        is_mention=False,
    )
    assert item is not None
    return item


async def _states(store: Store) -> dict[str, str]:
    return {i.source_event_id: i.state for i in await store.get_items_for_room(ROOM)}


async def test_all_receipt_events_are_applied(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    """Threaded positions of one user arrive as separate receipt events."""
    await _item(store, "$main")
    await _item(store, "$reply", "$root")
    client.add_receipt("$late", BOB, "main")
    client.add_receipt("$late", BOB, "$root")

    await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    assert await _states(store) == {"$main": "read", "$reply": "read"}


async def test_receipts_not_covering_an_item_leave_it_unread(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    await _item(store, "$reply", "$root")
    client.add_receipt("$early", BOB)
    client.add_receipt("$late", BOB, "$other-root")

    await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    assert client.fetched_events == ["$early", "$late"]
    assert await _states(store) == {"$reply": "unread"}


async def test_reopened_entry_survives_the_receipt_from_before_the_reopen(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    """⌛️ means "later"; a restart must not close the entry again (plan.md 4.5)."""
    reopened = await _item(store, "$reopened")
    await store.mark_item_read(reopened.id)
    await store.mark_item_unread(reopened.id)
    await _item(store, "$never-read", "$root")
    client.add_receipt("$late", BOB)

    for _restart in range(2):
        await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]
        assert await _states(store) == {"$reopened": "unread", "$never-read": "read"}


async def test_reopened_entry_survives_a_run_that_fails_partway(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    reopened = await _item(store, "$reopened")
    await store.mark_item_read(reopened.id)
    await store.mark_item_unread(reopened.id)
    client.add_receipt("$late", BOB)
    client.add_receipt("$unreachable", BOB)

    with pytest.raises(MatrixConnectionError):
        await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    assert client.fetched_events == ["$late", "$unreachable"]
    assert await _states(store) == {"$reopened": "unread"}


async def test_room_without_unread_items_causes_no_request(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    await store.mark_item_read((await _item(store, "$read")).id)

    await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    assert client.sync_calls == []


async def test_bystander_receipts_cost_no_event_lookup(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    await _item(store, "$main")
    client.add_receipt("$late", DAVE)

    await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    assert len(client.sync_calls) == 1
    assert client.fetched_events == []


async def test_request_is_an_initial_sync_of_only_this_room(
    engine: Engine, store: Store, client: FakeClient
) -> None:
    """With a since token the server would omit unchanged receipts."""
    await _item(store, "$main")

    await reconcile_receipts(client, store, engine, ROOM)  # type: ignore[arg-type]

    (call,) = client.sync_calls
    assert not call["since"]
    assert json.loads(call["filter_id"])["room"]["rooms"] == [ROOM]
