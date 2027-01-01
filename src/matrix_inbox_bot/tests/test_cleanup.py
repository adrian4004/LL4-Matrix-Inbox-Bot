"""Tests for the done-entry sweep (plan.md 9.5): what it redacts, when, and what it spares."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from mautrix.types import EventID

from matrix_inbox_bot import db as db_module
from matrix_inbox_bot import engine as engine_module
from matrix_inbox_bot.config import Config
from matrix_inbox_bot.db import Store, UnreadItem
from matrix_inbox_bot.engine import Engine

from .test_engine import ALICE, BOB, DM, ROOM, FakeClient, FakeInbox, FakeQueue, _reaction

START = 1_000_000_000
FIVE_MINUTES = 5 * 60 * 1000


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """A clock the test moves by setting .now; the engine imports now_ms by name."""
    clock = SimpleNamespace(now=START)
    for module in (db_module, engine_module):
        monkeypatch.setattr(module, "now_ms", lambda: clock.now)
    return clock


@pytest.fixture
def engine(config: Config, store: Store, clock: SimpleNamespace) -> Engine:
    return Engine(
        client=FakeClient(),  # type: ignore[arg-type]
        store=store,
        inbox=FakeInbox(store),  # type: ignore[arg-type]
        queue=FakeQueue(),  # type: ignore[arg-type]
        config=config,
    )


async def _read_entry(store: Store, name: str, sent: bool = True, dm: bool = True) -> UnreadItem:
    """An entry marked read at the clock's current time."""
    item = await store.create_item(
        user_id=BOB,
        room_id=ROOM,
        thread_id=None,
        source_event_id=EventID(f"$src-{name}"),
        source_ts=1000,
        sender=ALICE,
        preview=None,
        is_mention=False,
    )
    assert item is not None
    if dm:
        await store.set_dm_room(BOB, DM)
    if sent:
        await store.set_inbox_event(item.id, EventID(f"$inbox-{name}"))
    await store.mark_item_read(item.id)
    return item


async def test_read_entry_is_redacted_five_minutes_after_it_was_read(
    engine: Engine, store: Store, clock: SimpleNamespace
) -> None:
    item = await _read_entry(store, "a")

    clock.now = START + FIVE_MINUTES - 1
    await engine.cleanup_sweep()
    await engine.queue.drain()
    assert engine.inbox.redacted == []

    clock.now = START + FIVE_MINUTES
    await engine.cleanup_sweep()
    await engine.queue.drain()
    assert engine.inbox.redacted == [item.id]


async def test_entry_reopened_while_its_redaction_is_queued_stays(
    engine: Engine, store: Store, clock: SimpleNamespace
) -> None:
    item = await _read_entry(store, "a")
    clock.now = START + FIVE_MINUTES
    await engine.cleanup_sweep()
    assert len(engine.queue.fns) == 1

    await engine.on_reaction(_reaction(DM, BOB, "$inbox-a", "⌛️"))
    await engine.queue.drain()

    assert engine.inbox.redacted == []
    assert (await store.get_item(item.id)).state == "unread"  # type: ignore[union-attr]


async def test_entry_read_again_while_its_redaction_is_queued_gets_a_new_retention(
    engine: Engine, store: Store, clock: SimpleNamespace
) -> None:
    item = await _read_entry(store, "a")
    clock.now = START + FIVE_MINUTES
    await engine.cleanup_sweep()
    await store.mark_item_unread(item.id)
    await store.mark_item_read(item.id)
    await engine.queue.drain()
    assert engine.inbox.redacted == []

    clock.now += FIVE_MINUTES
    await engine.cleanup_sweep()
    await engine.queue.drain()
    assert engine.inbox.redacted == [item.id]


async def test_entry_queued_by_two_sweeps_is_redacted_once(
    engine: Engine, store: Store, clock: SimpleNamespace
) -> None:
    """A send-queue backlog can outlast the sweep interval."""
    item = await _read_entry(store, "a")
    clock.now = START + FIVE_MINUTES
    await engine.cleanup_sweep()
    await engine.cleanup_sweep()
    assert len(engine.queue.fns) == 2

    await engine.queue.drain()

    assert engine.inbox.redacted == [item.id]


@pytest.mark.parametrize(("sent", "dm"), [(False, True), (True, False)])
async def test_expired_entry_with_nothing_to_redact_is_deleted(
    engine: Engine, store: Store, clock: SimpleNamespace, sent: bool, dm: bool
) -> None:
    item = await _read_entry(store, "a", sent=sent, dm=dm)
    clock.now = START + FIVE_MINUTES

    await engine.cleanup_sweep()
    await engine.queue.drain()

    assert await store.get_item(item.id) is None
