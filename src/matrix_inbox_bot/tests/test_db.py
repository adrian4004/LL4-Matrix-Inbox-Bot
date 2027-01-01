"""Tests for the SQLite store: item lifecycle, gate queries, sync-token semantics."""

from __future__ import annotations

from mautrix.types import EventID, RoomID, SyncToken, UserID

from matrix_inbox_bot.db import Store, UnreadItem

ROOM = RoomID("!room:example.org")
BOB = UserID("@bob:example.org")
ALICE = UserID("@alice:example.org")
DM = RoomID("!dm:example.org")


async def _create(
    store: Store,
    event_id: str,
    ts: int = 1000,
    thread_id: str | None = None,
    is_mention: bool = False,
    user_id: UserID = BOB,
) -> UnreadItem | None:
    return await store.create_item(
        user_id=user_id,
        room_id=ROOM,
        thread_id=EventID(thread_id) if thread_id else None,
        source_event_id=EventID(event_id),
        source_ts=ts,
        sender=ALICE,
        preview="hallo",
        is_mention=is_mention,
    )


async def test_create_item_is_idempotent_per_user_and_event(store: Store) -> None:
    """Reprocessing the same source event for the same user is a no-op."""
    first = await _create(store, "$e1")
    assert first is not None
    assert first.state == "unread"
    assert await _create(store, "$e1") is None
    assert await _create(store, "$e1", user_id=ALICE) is not None


async def test_get_items_for_room_spans_all_users(store: Store) -> None:
    """Room-wide item lookup (used when the bot is removed from a room)."""
    await _create(store, "$e1", user_id=BOB)
    await _create(store, "$e2", user_id=ALICE)
    items = await store.get_items_for_room(ROOM)
    assert {i.user_id for i in items} == {BOB, ALICE}
    assert await store.get_items_for_room(RoomID("!other:example.org")) == []


async def test_room_kind_cache_follows_upsert_and_delete(store: Store) -> None:
    """get_room_kind is cached; upsert_room and delete_room keep the cache honest."""
    assert await store.get_room_kind(ROOM) is None
    await store.upsert_room(ROOM, kind="watched", encrypted=False)
    assert await store.get_room_kind(ROOM) == "watched"
    await store.upsert_room(ROOM, kind="inbox", encrypted=False)
    assert await store.get_room_kind(ROOM) == "inbox"
    await store.delete_room(ROOM)
    assert await store.get_room_kind(ROOM) is None


async def test_open_gate_blocks_only_same_thread_non_mentions(store: Store) -> None:
    """The gate is per (user, room, thread) and ignores mention items."""
    await _create(store, "$mention", is_mention=True)
    assert not await store.has_open_gate_item(BOB, ROOM, None)

    await _create(store, "$main")
    assert await store.has_open_gate_item(BOB, ROOM, None)
    assert not await store.has_open_gate_item(BOB, ROOM, EventID("$thread"))
    assert not await store.has_open_gate_item(ALICE, ROOM, None)


async def test_mark_read_up_to_respects_thread_and_timestamp(store: Store) -> None:
    """A threaded receipt only closes items of that thread, up to its position."""
    main = await _create(store, "$main", ts=1000)
    early = await _create(store, "$t1", ts=1000, thread_id="$thread")
    late = await _create(store, "$t2", ts=3000, thread_id="$thread")
    assert main and early and late

    marked = await store.mark_read_up_to(
        BOB, ROOM, EventID("$thread"), up_to_ts=2000, all_threads=False
    )
    assert {i.id for i in marked} == {early.id}
    assert (await store.get_item(main.id)).state == "unread"  # type: ignore[union-attr]
    assert (await store.get_item(late.id)).state == "unread"  # type: ignore[union-attr]


async def test_mark_read_up_to_all_threads_covers_everything(store: Store) -> None:
    """An unthreaded receipt closes main-timeline and thread items alike."""
    main = await _create(store, "$main", ts=1000)
    threaded = await _create(store, "$t1", ts=1500, thread_id="$thread")
    assert main and threaded

    marked = await store.mark_read_up_to(BOB, ROOM, None, up_to_ts=2000, all_threads=True)
    assert {i.id for i in marked} == {main.id, threaded.id}


async def test_sync_token_persists_only_on_commit(store: Store) -> None:
    """put_next_batch stashes in memory; only commit_next_batch hits the DB."""
    await store.put_next_batch(SyncToken("s1"))
    assert await store.get_next_batch() == ""

    await store.commit_next_batch()
    assert await store.get_next_batch() == "s1"

    await store.clear_next_batch()
    assert await store.get_next_batch() == ""


async def test_dm_room_mapping_roundtrip(store: Store) -> None:
    """User → DM and DM → owner lookups are consistent."""
    assert await store.get_dm_room(BOB) is None
    await store.set_dm_room(BOB, DM)
    assert await store.get_dm_room(BOB) == DM
    assert await store.get_inbox_owner(DM) == BOB
    assert await store.get_inbox_owner(RoomID("!other:example.org")) is None


async def test_get_unsent_items_only_returns_unread_without_inbox_event(store: Store) -> None:
    """Crash-reconciliation candidates: unread items that never got a DM event."""
    unsent = await _create(store, "$e1")
    sent = await _create(store, "$e2")
    read = await _create(store, "$e3")
    assert unsent and sent and read
    await store.set_inbox_event(sent.id, EventID("$inbox1"))
    await store.mark_item_read(read.id)

    assert {i.id for i in await store.get_unsent_items()} == {unsent.id}


async def test_get_items_needing_reaction_repair(store: Store) -> None:
    """plan.md 10: sent entries missing an expected button reaction need repair."""
    healthy = await _create(store, "$e1")
    missing_delete = await _create(store, "$e2")
    missing_done = await _create(store, "$e3")
    missing_reopen = await _create(store, "$e4")
    never_sent = await _create(store, "$e5")
    assert healthy and missing_delete and missing_done and missing_reopen and never_sent

    for item in (healthy, missing_delete, missing_done, missing_reopen):
        await store.set_inbox_event(item.id, EventID(f"$inbox{item.id}"))
        await store.set_delete_reaction(item.id, EventID(f"$del{item.id}"))
        await store.set_done_reaction(item.id, EventID(f"$done{item.id}"))
    await store.set_delete_reaction(missing_delete.id, None)
    await store.set_done_reaction(missing_done.id, None)

    await store.mark_item_read(missing_reopen.id)
    await store.set_shown_done(missing_reopen.id, True)
    await store.set_done_reaction(missing_reopen.id, None)
    # reopen_reaction_event_id stays NULL — the entry is done but missing ⌛️.

    repair_ids = {i.id for i in await store.get_items_needing_reaction_repair()}
    assert repair_ids == {missing_delete.id, missing_done.id, missing_reopen.id}


async def test_membership_roundtrip(store: Store) -> None:
    """set/add/remove members keep the membership table consistent."""
    await store.set_members(ROOM, [ALICE, BOB])
    assert set(await store.get_members(ROOM)) == {ALICE, BOB}
    await store.remove_member(ROOM, ALICE)
    await store.add_member(ROOM, UserID("@carol:example.org"))
    assert set(await store.get_members(ROOM)) == {BOB, UserID("@carol:example.org")}


async def test_get_expired_done_items_skips_reopened_ones(store: Store) -> None:
    """A re-opened item keeps its old read_at, so only its state protects it."""
    done, reopened = await _create(store, "$done"), await _create(store, "$reopened")
    assert done is not None and reopened is not None
    await store.mark_item_read(done.id)
    await store.mark_item_read(reopened.id)
    await store.mark_item_unread(reopened.id)
    read_at = (await store.get_item(reopened.id)).read_at  # type: ignore[union-attr]
    assert read_at is not None

    expired = await store.get_expired_done_items(read_at + 1000)

    assert [item.id for item in expired] == [done.id]
