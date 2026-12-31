"""Tests for the onboarding tutorial state machine."""

from __future__ import annotations

from typing import Any

import pytest
from mautrix.types import EventID, EventType, ReactionEvent, RoomID, UserID

from matrix_inbox_bot.db import Store
from matrix_inbox_bot.tutorial import (
    PRACTICE_DELETE_TEXT,
    PRACTICE_DONE_TEXT,
    PRACTICE_REOPEN_TEXT,
    STEP_DELETE,
    STEP_DELETE_WELCOME,
    STEP_DONE,
    STEP_REOPEN,
    WELCOME_TEXT,
    TutorialManager,
)

DM = RoomID("!dm:example.org")
ALICE = UserID("@alice:example.org")
BOB = UserID("@bob:example.org")


class FakeClient:
    """Records sends/reactions/redactions and hands out sequential event ids."""

    def __init__(self) -> None:
        self.counter = 0
        self.messages: list[tuple[RoomID, str, EventID | None]] = []  # room, body, edits
        self.reactions: list[tuple[RoomID, EventID, str, EventID]] = []
        self.redactions: list[tuple[RoomID, EventID]] = []

    def _next_id(self) -> EventID:
        self.counter += 1
        return EventID(f"$evt{self.counter}")

    async def send_message_event(self, room_id: RoomID, _type: EventType, content: Any) -> EventID:
        relates_to = getattr(content, "relates_to", None)
        edits = getattr(relates_to, "event_id", None) if relates_to else None
        self.messages.append((room_id, content.body, edits))
        return self._next_id()

    async def react(self, room_id: RoomID, event_id: EventID, key: str) -> EventID:
        reaction_id = self._next_id()
        self.reactions.append((room_id, event_id, key, reaction_id))
        return reaction_id

    async def redact(self, room_id: RoomID, event_id: EventID) -> EventID:
        self.redactions.append((room_id, event_id))
        return self._next_id()


class ImmediateQueue:
    """Runs enqueued callables immediately; throttle is a no-op."""

    def enqueue(self, fn: Any) -> None:
        self._pending = fn

    async def drain(self) -> None:
        fn, self._pending = self._pending, None
        await fn()

    async def throttle(self) -> None:
        pass


@pytest.fixture
def client() -> FakeClient:
    return FakeClient()


@pytest.fixture
def tutorial(client: FakeClient, store: Store) -> TutorialManager:
    return TutorialManager(client=client, store=store, queue=ImmediateQueue())  # type: ignore[arg-type]


def _tap(target: str, key: str, sender: UserID = ALICE, event_id: str = "$tap") -> ReactionEvent:
    return ReactionEvent.deserialize(
        {
            "type": "m.reaction",
            "event_id": event_id,
            "sender": sender,
            "room_id": DM,
            "origin_server_ts": 1000,
            "content": {
                "m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}
            },
        }
    )


async def _tap_and_run(tutorial: TutorialManager, target: str, key: str, **kw: Any) -> None:
    await tutorial.on_reaction(_tap(target, key, **kw))
    await tutorial.queue.drain()  # type: ignore[attr-defined]


async def test_start_sends_welcome_with_delete_button(
    tutorial: TutorialManager, client: FakeClient, store: Store
) -> None:
    await tutorial.start(ALICE, DM)
    assert client.messages == [(DM, WELCOME_TEXT, None)]
    assert [(r[1], r[2]) for r in client.reactions] == [(EventID("$evt1"), "🗑️")]
    state = await store.get_tutorial(ALICE)
    assert state is not None
    assert state.step == STEP_DELETE_WELCOME
    assert state.message_event_id == EventID("$evt1")


async def test_full_walkthrough(
    tutorial: TutorialManager, client: FakeClient, store: Store
) -> None:
    await tutorial.start(ALICE, DM)
    welcome_id = (await store.get_tutorial(ALICE)).message_event_id

    # 🗑️ on the welcome → welcome redacted, practice message with ✅ appears
    await _tap_and_run(tutorial, welcome_id, "🗑️", event_id="$tap1")
    assert (DM, welcome_id) in client.redactions
    state = await store.get_tutorial(ALICE)
    assert state.step == STEP_DONE
    assert client.messages[-1] == (DM, PRACTICE_DONE_TEXT, None)
    practice_id = state.message_event_id
    done_button = state.reaction_event_id

    # ✅ → edited to step 2, ✅ button swapped for ⌛️, user's tap consumed
    await _tap_and_run(tutorial, practice_id, "✅", event_id="$tap2")
    state = await store.get_tutorial(ALICE)
    assert state.step == STEP_REOPEN
    assert state.message_event_id == practice_id  # edits keep targeting the original
    assert (DM, EventID("$tap2")) in client.redactions
    assert (DM, done_button) in client.redactions
    assert client.messages[-1] == (DM, PRACTICE_REOPEN_TEXT, practice_id)
    assert client.reactions[-1][2] == "⌛️"

    # ⌛️ → edited to step 3 with 🗑️
    await _tap_and_run(tutorial, practice_id, "⌛️", event_id="$tap3")
    state = await store.get_tutorial(ALICE)
    assert state.step == STEP_DELETE
    assert client.messages[-1] == (DM, PRACTICE_DELETE_TEXT, practice_id)
    assert client.reactions[-1][2] == "🗑️"

    # 🗑️ → practice message redacted, tutorial row gone
    await _tap_and_run(tutorial, practice_id, "🗑️", event_id="$tap4")
    assert (DM, practice_id) in client.redactions
    assert await store.get_tutorial(ALICE) is None


async def test_wrong_key_and_wrong_sender_are_ignored(
    tutorial: TutorialManager, client: FakeClient, store: Store
) -> None:
    await tutorial.start(ALICE, DM)
    welcome_id = (await store.get_tutorial(ALICE)).message_event_id
    sends_before = len(client.messages)

    await tutorial.on_reaction(_tap(welcome_id, "✅"))  # wrong button for this step
    await tutorial.on_reaction(_tap(welcome_id, "🗑️", sender=BOB))  # not the owner
    await tutorial.on_reaction(_tap("$unrelated", "🗑️"))  # not a tutorial message

    assert len(client.messages) == sends_before
    assert (await store.get_tutorial(ALICE)).step == STEP_DELETE_WELCOME


async def test_double_tap_advances_only_once(
    tutorial: TutorialManager, client: FakeClient, store: Store
) -> None:
    await tutorial.start(ALICE, DM)
    welcome_id = (await store.get_tutorial(ALICE)).message_event_id

    # Two taps arrive before the first advance ran: both enqueue, second no-ops.
    evt1 = _tap(welcome_id, "🗑️", event_id="$tap1")
    evt2 = _tap(welcome_id, "🗑️", event_id="$tap2")
    await tutorial.on_reaction(evt1)
    first = tutorial.queue._pending  # type: ignore[attr-defined]
    await tutorial.on_reaction(evt2)
    second = tutorial.queue._pending  # type: ignore[attr-defined]
    await first()
    await second()

    practice_sends = [m for m in client.messages if m[1] == PRACTICE_DONE_TEXT]
    assert len(practice_sends) == 1

    # A late tap on the (now redacted) welcome no longer matches any state row.
    await tutorial.on_reaction(_tap(welcome_id, "🗑️", event_id="$tap3"))
    assert (await store.get_tutorial(ALICE)).step == STEP_DONE
