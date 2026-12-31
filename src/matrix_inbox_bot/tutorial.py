"""Interactive onboarding tutorial in a freshly created inbox DM.

When a user's inbox DM is created, the bot sends a welcome message carrying a
🗑️ button. Tapping it deletes the welcome and starts a three-step practice
message that walks through the real entry lifecycle in order: ✅ (mark read)
→ ⌛️ (re-open) → 🗑️ (delete). Each step shows exactly one button — the one
to tap next — so the user learns the navigation without reading a manual.

State is one row per user (``tutorial_state``); the row is deleted when the
tutorial finishes, so a finished tutorial never reacts to anything again.
Sends happen inside the SendQueue worker like all other homeserver writes.
If the bot crashes between a send and the matching DB write, the tutorial is
simply abandoned for that user — it is onboarding sugar, not inbox state, so
it gets no reconciliation machinery on purpose.
"""

from __future__ import annotations

import logging

from mautrix.client import Client
from mautrix.types import (
    EventID,
    EventType,
    MessageType,
    ReactionEvent,
    RoomID,
    TextMessageEventContent,
    UserID,
)

from .db import Store, TutorialState
from .sendqueue import SendQueue, call_with_retry

logger = logging.getLogger(__name__)

# Step names double as "which button tap advances this step".
STEP_DELETE_WELCOME = "delete_welcome"
STEP_DONE = "done"
STEP_REOPEN = "reopen"
STEP_DELETE = "delete"

# The wording of all tutorial texts is maintained in plan.md section 4.6
# ("Tutorial texts") — edit there first, then mirror the change here.
WELCOME_TEXT = (
    "👋 Willkommen in deiner Inbox!\n"
    "\n"
    "Hier sammle ich alles, was du noch nicht gelesen hast: die erste ungelesene"
    " Nachricht aus jedem Raum, neue Antworten in Threads und jede direkte"
    " Erwähnung. Jeder Eintrag enthält einen Link zur Originalnachricht.\n"
    "\n"
    "💡 Tipp, damit gelöschte Einträge spurlos verschwinden:\n"
    "• FluffyChat: In den Einstellungen unter „Chat“ die Option „Geschwärzte"
    " Nachrichten verstecken“ aktivieren.\n"
    "• Element: In den Einstellungen unter „Präferenzen“ → „Zeitleiste“ die Option"
    " „Platzhalter für entfernte Nachrichten anzeigen“ („Show a placeholder for"
    " removed messages“) ausschalten.\n"
    "\n"
    "Probier es gleich aus: Tippe unten auf 🗑️, um diese Nachricht zu löschen."
)

PRACTICE_DONE_TEXT = (
    "Übung (1/3): Das Löschen hat geklappt! 🎉\n"
    "\n"
    "So ein Knopf hängt an jedem Inbox-Eintrag. Die anderen beiden lernst du"
    " jetzt kennen.\n"
    "\n"
    "Stell dir vor, dies ist ein Eintrag zu einer Nachricht, die du gerade gelesen"
    " hast: Tippe auf ✅, um ihn als gelesen zu markieren."
)

PRACTICE_REOPEN_TEXT = (
    "Übung (2/3): Der Eintrag ist jetzt als gelesen markiert.\n"
    "\n"
    "Gelesene Einträge bleiben noch eine Weile stehen und werden später"
    " automatisch aufgeräumt.\n"
    "\n"
    "Doch noch nicht fertig gelesen? Tippe auf ⌛️, um den Eintrag auf"
    " „später lesen“ zurückzusetzen."
)

PRACTICE_DELETE_TEXT = (
    "Übung (3/3): Der Eintrag ist wieder als ungelesen markiert.\n"
    "\n"
    "Das war schon alles: ✅ gelesen · ⌛️ später lesen · 🗑️ löschen.\n"
    "\n"
    "Zum Abschluss: Tippe auf 🗑️, um diese Übung zu löschen — dann ist deine"
    " Inbox startklar."
)


def _normalize_reaction(key: str) -> str:
    # Clients disagree on the emoji-variation-selector suffix; compare without it.
    return key.replace("️", "")


class TutorialManager:
    """Drives the onboarding tutorial state machine for one homeserver."""

    # step → (button that advances it, ...) — the button IS the step name's tap.
    _EXPECTED_KEY = {
        STEP_DELETE_WELCOME: "🗑️",
        STEP_DONE: "✅",
        STEP_REOPEN: "⌛️",
        STEP_DELETE: "🗑️",
    }

    def __init__(self, client: Client, store: Store, queue: SendQueue) -> None:
        self.client = client
        self.store = store
        self.queue = queue

    # --- throttled homeserver writes (called inside the SendQueue worker) ---

    async def _send(self, room_id: RoomID, text: str) -> EventID:
        await self.queue.throttle()
        content = TextMessageEventContent(msgtype=MessageType.TEXT, body=text)
        return await call_with_retry(
            lambda: self.client.send_message_event(room_id, EventType.ROOM_MESSAGE, content)
        )

    async def _edit(self, room_id: RoomID, original: EventID, text: str) -> None:
        await self.queue.throttle()
        content = TextMessageEventContent(msgtype=MessageType.TEXT, body=text)
        content.set_edit(original)
        await call_with_retry(
            lambda: self.client.send_message_event(room_id, EventType.ROOM_MESSAGE, content)
        )

    async def _react(self, room_id: RoomID, event_id: EventID, key: str) -> EventID:
        await self.queue.throttle()
        return await call_with_retry(lambda: self.client.react(room_id, event_id, key))

    async def _redact(self, room_id: RoomID, event_id: EventID) -> None:
        await self.queue.throttle()
        await call_with_retry(lambda: self.client.redact(room_id, event_id))

    # --- lifecycle ---

    async def start(self, user_id: UserID, dm_room_id: RoomID) -> None:
        """Send the welcome message into a freshly created inbox DM.

        Runs inside the SendQueue worker (called from get_or_create_dm).
        """
        message_id = await self._send(dm_room_id, WELCOME_TEXT)
        reaction_id = await self._react(dm_room_id, message_id, "🗑️")
        await self.store.set_tutorial_state(
            user_id, dm_room_id, STEP_DELETE_WELCOME, message_id, reaction_id
        )
        logger.info(f"Tutorial started for {user_id}")

    async def on_reaction(self, evt: ReactionEvent) -> None:
        """Sync-handler side: match a user's tap against their tutorial step."""
        target = evt.content.relates_to.event_id
        if not target:
            return
        state = await self.store.get_tutorial_by_message(EventID(target))
        if state is None or evt.sender != state.user_id:
            return
        key = _normalize_reaction(evt.content.relates_to.key or "")
        if key != _normalize_reaction(self._EXPECTED_KEY[state.step]):
            return
        step = state.step
        self.queue.enqueue(lambda: self._advance(state.user_id, step, evt.event_id))

    async def _advance(self, user_id: UserID, seen_step: str, tap_event_id: EventID) -> None:
        """Queue worker side: re-check the step (double taps) and perform it."""
        state = await self.store.get_tutorial(user_id)
        if state is None or state.step != seen_step:
            return
        if state.step == STEP_DELETE_WELCOME:
            # Redacting the message hides its reactions too — no need to clear them.
            await self._redact(state.dm_room_id, state.message_event_id)
            message_id = await self._send(state.dm_room_id, PRACTICE_DONE_TEXT)
            reaction_id = await self._react(state.dm_room_id, message_id, "✅")
            await self.store.set_tutorial_state(
                user_id, state.dm_room_id, STEP_DONE, message_id, reaction_id
            )
        elif state.step == STEP_DONE:
            await self._swap_step(state, tap_event_id, PRACTICE_REOPEN_TEXT, STEP_REOPEN, "⌛️")
        elif state.step == STEP_REOPEN:
            await self._swap_step(state, tap_event_id, PRACTICE_DELETE_TEXT, STEP_DELETE, "🗑️")
        elif state.step == STEP_DELETE:
            await self._redact(state.dm_room_id, state.message_event_id)
            await self.store.delete_tutorial(user_id)
            logger.info(f"Tutorial finished for {user_id}")

    async def _swap_step(
        self,
        state: TutorialState,
        tap_event_id: EventID,
        text: str,
        next_step: str,
        next_key: str,
    ) -> None:
        """Edit the practice message to the next step and swap the button."""
        await self._redact(state.dm_room_id, tap_event_id)  # consume the user's tap
        if state.reaction_event_id is not None:
            await self._redact(state.dm_room_id, state.reaction_event_id)
        await self._edit(state.dm_room_id, state.message_event_id, text)
        reaction_id = await self._react(state.dm_room_id, state.message_event_id, next_key)
        await self.store.set_tutorial_state(
            state.user_id, state.dm_room_id, next_step, state.message_event_id, reaction_id
        )
