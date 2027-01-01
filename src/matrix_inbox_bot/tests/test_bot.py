"""Tests for the bot wiring: batch processing, gap handling, startup reconciliation."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from mautrix.errors import MatrixConnectionError, MatrixRequestError
from mautrix.types import EventID, MessageEvent, RoomID, SyncToken, UserID

from matrix_inbox_bot import bot as bot_module
from matrix_inbox_bot.bot import Bot
from matrix_inbox_bot.config import Config
from matrix_inbox_bot.db import now_ms
from matrix_inbox_bot.inbox import INBOX_META_KEY

ROOM = RoomID("!room:example.org")
DM = RoomID("!dm:example.org")
ALICE = UserID("@alice:example.org")
BOB = UserID("@bob:example.org")
NOW = now_ms()


def _raw_message(event_id: str, ts: int, thread_id: str | None = None) -> dict[str, Any]:
    content: dict[str, Any] = {"msgtype": "m.text", "body": "hallo"}
    if thread_id:
        content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread_id}
    return {
        "type": "m.room.message",
        "event_id": event_id,
        "sender": ALICE,
        "origin_server_ts": ts,
        "content": content,
    }


def _message(event_id: str, ts: int, thread_id: str | None = None) -> MessageEvent:
    return MessageEvent.deserialize({**_raw_message(event_id, ts, thread_id), "room_id": ROOM})


def _sync_response(
    timeline: dict[str, Any] | None = None, receipts: dict[str, int] | None = None
) -> dict[str, Any]:
    """A /sync body for ROOM; receipts maps event id → ts of BOB's unthreaded receipt."""
    ephemeral = [
        {"type": "m.receipt", "content": {event_id: {"m.read": {BOB: {"ts": ts}}}}}
        for event_id, ts in (receipts or {}).items()
    ]
    room = {"timeline": timeline or {}, "ephemeral": {"events": ephemeral}}
    return {"next_batch": "reconcile-token", "rooms": {"join": {ROOM: room}}}


class FakeServer:
    """The homeserver answers the bot's client gets in these tests."""

    def __init__(self) -> None:
        self.history: list[MessageEvent] = []  # newest first, like a backward /messages
        self.sync_response: dict[str, Any] = _sync_response()

    async def get_messages(self, room_id: RoomID, *args: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(events=self.history, end=None)

    async def sync(self, **kwargs: Any) -> dict[str, Any]:
        return self.sync_response

    async def get_event(self, room_id: RoomID, event_id: EventID) -> Any:
        await asyncio.sleep(0.02)  # by then all messages of the same batch are handled
        raise MatrixRequestError()  # the engine falls back to the receipt's own ts


@pytest.fixture
def server() -> FakeServer:
    return FakeServer()


@pytest.fixture
async def bot(
    config: Config, server: FakeServer, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> AsyncIterator[Bot]:
    monkeypatch.setattr(bot_module, "HEARTBEAT_PATH", tmp_path / ".heartbeat")
    monkeypatch.setattr(bot_module, "BACKFILL_PAGE_PAUSE_S", 0)
    bot = Bot(config)
    monkeypatch.setattr(bot.client, "get_messages", server.get_messages)
    monkeypatch.setattr(bot.client, "sync", server.sync)
    monkeypatch.setattr(bot.client, "get_event", server.get_event)
    monkeypatch.setattr(bot.queue, "enqueue", lambda fn: None)
    await bot.db.start()
    await bot.store.upsert_room(ROOM, kind="watched", encrypted=False)
    await bot.store.set_members(ROOM, [ALICE, BOB])
    yield bot
    await bot.engine.buffer.flush_all()
    await bot.db.stop()
    await bot.client.api.session.close()


async def _states(bot: Bot) -> dict[str, str]:
    items = await bot.store.get_items_for_user_room(BOB, ROOM)
    return {item.source_event_id: item.state for item in items}


async def test_gap_closes_backfilled_items_the_user_already_read(
    bot: Bot, server: FakeServer
) -> None:
    """The old receipt is in no incremental sync, so gap handling has to fetch it."""
    server.history = [_message("$reply", NOW - 1000, "$root"), _message("$root", NOW - 2000)]
    server.sync_response = _sync_response(receipts={"$reply": NOW - 500})

    await bot._handle_gap(ROOM, SyncToken("prev"), None)

    assert await _states(bot) == {"$root": "read", "$reply": "read"}


async def test_failed_backfill_still_closes_items_the_user_already_read(
    bot: Bot, monkeypatch: pytest.MonkeyPatch, server: FakeServer
) -> None:
    async def failing(*args: Any, **kwargs: Any) -> None:
        raise MatrixRequestError()

    monkeypatch.setattr(bot.client, "get_messages", failing)
    server.sync_response = _sync_response(receipts={"$m": NOW})
    timeline = {"limited": True, "prev_batch": "prev", "events": [_raw_message("$m", NOW - 1000)]}

    await asyncio.gather(*bot.client.handle_sync(_sync_response(timeline)))

    assert await _states(bot) == {"$m": "read"}


async def test_receipt_closes_all_entries_of_its_own_batch(bot: Bot) -> None:
    """After a short downtime messages and receipt arrive together, without a gap."""
    messages = [_raw_message(f"$m{i}", NOW - 1000 + i, f"$root{i}") for i in range(9)]
    batch = _sync_response({"events": messages}, receipts={"$m8": NOW})

    await asyncio.gather(*bot.client.handle_sync(batch))

    assert await _states(bot) == {f"$m{i}": "read" for i in range(9)}


@pytest.mark.parametrize("thread_id", [None, "$root"])
async def test_receipt_on_part_of_a_batch_leaves_the_first_later_message_open(
    bot: Bot, thread_id: str | None
) -> None:
    """The later messages were gated by the entry that the receipt closes (plan.md 4.2)."""
    first = _message("$m0", NOW - 1000, thread_id)
    await bot.engine.on_message(first)
    messages = [_raw_message(f"$m{i}", NOW - 1000 + i, thread_id) for i in (1, 2, 3)]
    batch = _sync_response({"events": messages}, receipts={"$not-in-batch": NOW - 999})

    await asyncio.gather(*bot.client.handle_sync(batch))

    assert await _states(bot) == {"$m0": "read", "$m2": "unread"}


async def test_receipt_on_part_of_a_backfill_leaves_the_first_later_message_open(
    bot: Bot, server: FakeServer
) -> None:
    server.history = [_message(f"$m{i}", NOW - 1000 + i) for i in (3, 2, 1, 0)]
    server.sync_response = _sync_response(receipts={"$m1": NOW - 999})

    await bot._handle_gap(ROOM, SyncToken("prev"), None)

    assert await _states(bot) == {"$m0": "read", "$m2": "unread"}


async def test_two_positions_of_one_batch_do_not_leave_a_read_message_open(bot: Bot) -> None:
    """The unthreaded position alone would open $m1, which the threaded one covers."""
    await bot.engine.on_message(_message("$m0", NOW - 1000, "$root"))
    messages = [_raw_message(f"$m{i}", NOW - 1000 + i, "$root") for i in (1, 2, 3)]
    batch = _sync_response({"events": messages}, receipts={"$m0": NOW - 1000})
    # Synapse merges all positions of a room into one m.receipt event.
    (receipt,) = batch["rooms"]["join"][ROOM]["ephemeral"]["events"]
    receipt["content"]["$m2"] = {"m.read": {BOB: {"ts": NOW - 998, "thread_id": "$root"}}}

    await asyncio.gather(*bot.client.handle_sync(batch))

    states = await _states(bot)
    assert [event_id for event_id, state in states.items() if state == "unread"] == ["$m3"]


async def test_messages_of_an_earlier_batch_are_not_kept(bot: Bot) -> None:
    messages = [_raw_message(f"$m{i}", NOW - 1000 + i) for i in range(3)]

    await asyncio.gather(*bot.client.handle_sync(_sync_response({"events": messages})))

    assert not bot.engine._gated


async def test_failing_receipt_of_one_room_does_not_stop_the_batch(
    bot: Bot, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = RoomID("!broken:example.org")
    await bot.store.upsert_room(broken, kind="watched", encrypted=False)
    await bot.store.set_members(broken, [ALICE, BOB])

    async def get_event(room_id: RoomID, event_id: EventID) -> Any:
        if room_id == broken:
            raise MatrixConnectionError("connection lost")
        raise MatrixRequestError()

    monkeypatch.setattr(bot.client, "get_event", get_event)
    healthy_room = _sync_response(
        {"events": [_raw_message("$m", NOW - 1000)]}, receipts={"$unseen": NOW}
    )["rooms"]["join"][ROOM]
    broken_room = _sync_response(
        {"events": [_raw_message("$b", NOW - 1000)]}, receipts={"$unseen": NOW}
    )["rooms"]["join"][ROOM]
    await bot.store.put_next_batch(SyncToken("s1"))

    await asyncio.gather(
        *bot.client.handle_sync({"rooms": {"join": {broken: broken_room, ROOM: healthy_room}}})
    )

    (unreached,) = await bot.store.get_items_for_room(broken)
    assert unreached.state == "unread"
    assert await _states(bot) == {"$m": "read"}
    assert await bot.store.get_next_batch() == "s1"
    assert bot_module.HEARTBEAT_PATH.exists()


async def test_batch_is_handled_completely_before_the_token_is_committed(bot: Bot) -> None:
    """A crash while a handler still runs must replay the batch (plan.md 9.1)."""
    token_during_handler: list[str] = []

    async def slow_on_receipt(evt: Any) -> None:
        await asyncio.sleep(0.05)
        token_during_handler.append(await bot.store.get_next_batch())

    bot.engine.on_receipt = slow_on_receipt  # type: ignore[method-assign]
    bot.client.event_handlers.clear()
    bot._register_handlers()
    await bot.store.put_next_batch(SyncToken("s1"))

    await asyncio.gather(*bot.client.handle_sync(_sync_response(receipts={"$m": NOW})))

    assert token_during_handler == [""]
    assert await bot.store.get_next_batch() == "s1"


async def test_backfill_stops_at_the_checkpoint_from_before_the_batch(
    bot: Bot, server: FakeServer
) -> None:
    """The batch's own messages must not hide where the gap ends.

    Otherwise backfill replays old history and re-creates entries the user deleted.
    """
    await bot.store.set_last_processed(ROOM, EventID("$seen"))
    server.history = [
        _message("$missed", NOW - 1000, "$root"),
        _message("$seen", NOW - 2000, "$root2"),
        _message("$deleted-entry", NOW - 3000, "$root3"),
    ]
    timeline = {"limited": True, "prev_batch": "prev", "events": [_raw_message("$new", NOW)]}

    await asyncio.gather(*bot.client.handle_sync(_sync_response(timeline)))

    assert await _states(bot) == {"$new": "unread", "$missed": "unread"}


async def test_startup_closes_read_items_after_recovering_unsent_ones(
    bot: Bot, server: FakeServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Closing first would hide a sent-but-unrecorded entry from the unsent recovery."""
    item = await bot.store.create_item(
        BOB, ROOM, None, EventID("$m"), NOW - 1000, ALICE, preview=None, is_mention=False
    )
    assert item is not None
    await bot.store.set_dm_room(BOB, DM)
    sent = SimpleNamespace(event_id="$inbox", content={INBOX_META_KEY: {"item_id": item.id}})
    server.history = [sent]  # type: ignore[list-item]
    server.sync_response = _sync_response(receipts={"$m": NOW})
    seen: list[Any] = []

    async def whoami() -> Any:
        return SimpleNamespace(user_id=bot.config.bot.user_id)

    async def joined_rooms() -> list[RoomID]:
        return [ROOM]

    async def already_started() -> None:
        pass

    async def when_syncing() -> None:
        seen.append(await bot.store.get_item(item.id))
        seen.append(await bot.store.get_next_batch())

    monkeypatch.setattr(bot.client, "whoami", whoami)
    monkeypatch.setattr(bot.client, "get_joined_rooms", joined_rooms)
    monkeypatch.setattr(bot, "_sync_forever", when_syncing)
    monkeypatch.setattr(bot.db, "start", already_started)
    await bot.run()

    reconciled, token = seen
    assert (reconciled.state, reconciled.inbox_event_id) == ("read", "$inbox")
    assert token == ""  # the reconciliation's next_batch must not become the sync token


async def test_startup_continues_after_a_room_fails(
    bot: Bot, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = RoomID("!other:example.org")
    await bot.store.upsert_room(other, kind="watched", encrypted=False)
    attempted: list[RoomID] = []

    async def failing(client: Any, store: Any, engine: Any, room_id: RoomID) -> None:
        attempted.append(room_id)
        raise MatrixRequestError()

    monkeypatch.setattr(bot_module, "reconcile_receipts", failing)
    await bot._reconcile_all_receipts()

    assert set(attempted) == {ROOM, other}


async def test_failed_startup_closes_database_and_admin_session(
    config: Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unreachable homeserver at startup ends run() with everything closed.

    An open database thread keeps the process alive after the error, so the container
    neither exits nor gets restarted (seen with an unreachable homeserver at startup).
    """
    bot = Bot(config)
    stopped: list[str] = []

    async def unreachable() -> Any:
        raise MatrixConnectionError("connect failed")

    real_db_stop, real_admin_stop = bot.db.stop, bot.admin.stop

    async def db_stop() -> None:
        stopped.append("db")
        await real_db_stop()

    async def admin_stop() -> None:
        stopped.append("admin")
        await real_admin_stop()

    monkeypatch.setattr(bot.client, "whoami", unreachable)
    monkeypatch.setattr(bot.db, "stop", db_stop)
    monkeypatch.setattr(bot.admin, "stop", admin_stop)
    with pytest.raises(MatrixConnectionError):
        await bot.run()
    assert sorted(stopped) == ["admin", "db"]
    assert bot.client.api.session.closed


async def test_only_the_sweep_runs_on_the_short_interval(
    bot: Bot, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The done retention needs a frequent sweep; the other jobs must not follow it."""
    schedule: dict[float, tuple[Any, ...]] = {}

    async def record(interval_s: float, *jobs: Any) -> None:
        schedule[interval_s] = jobs

    monkeypatch.setattr(bot, "_run_periodically", record)
    await asyncio.gather(*bot._start_periodic_jobs())

    assert bot_module.CLEANUP_INTERVAL_S <= 60
    assert bot_module.RECONCILE_INTERVAL_S == 30 * 60
    assert schedule == {
        bot_module.CLEANUP_INTERVAL_S: (bot.engine.cleanup_sweep,),
        bot_module.RECONCILE_INTERVAL_S: (
            bot._reconcile_reaction_gaps,
            bot.engine.ensure_missing_dms,
        ),
    }


async def test_periodic_jobs_run_at_once_and_survive_a_failing_one(
    bot: Bot, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[Any] = []

    async def failing() -> None:
        calls.append("failing")
        raise MatrixRequestError()

    async def healthy() -> None:
        calls.append("healthy")

    async def sleep(seconds: float) -> None:
        calls.append(seconds)
        if calls.count(seconds) == 2:
            raise asyncio.CancelledError

    with monkeypatch.context() as patch, pytest.raises(asyncio.CancelledError):
        patch.setattr(bot_module.asyncio, "sleep", sleep)
        await bot._run_periodically(60, failing, healthy)

    assert calls == ["failing", "healthy", 60] * 2
