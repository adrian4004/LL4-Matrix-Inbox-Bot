"""Fetches current read-receipt positions the sync loop does not deliver (plan.md 9.2)."""

from __future__ import annotations

import json
from typing import Any

from mautrix.client import Client
from mautrix.types import FilterID, PresenceState, ReceiptEvent, RoomID, UserID

from .db import Store
from .engine import Engine


async def reconcile_receipts(client: Client, store: Store, engine: Engine, room_id: RoomID) -> None:
    """Apply the current receipt positions of a room to its unread items.

    Entries the user re-opened stay open: the fetched position may be older than the
    re-open, and a newer receipt reaches them through the normal sync anyway.
    """
    users = await store.get_users_with_unread(room_id)
    if not users:
        return
    receipts = await _fetch_receipts(client, room_id, users)
    reopened = {
        item.id
        for item in await store.get_items_for_room(room_id)
        if item.state == "unread" and item.read_at is not None
    }
    for receipt in receipts:
        await engine.on_receipt(receipt, keep_open=reopened)


async def _fetch_receipts(
    client: Client, room_id: RoomID, users: set[UserID]
) -> list[ReceiptEvent]:
    """Get the room's receipts of the given users via a room-filtered initial /sync.

    The response must never reach the sync loop, and its next_batch is not stored.
    """
    sync_filter = {
        "room": {
            "rooms": [room_id],
            "timeline": {"limit": 1},
            "state": {"types": [], "lazy_load_members": True},
            "account_data": {"types": []},
        },
        "account_data": {"types": []},
        "presence": {"types": []},
    }
    data = await client.sync(
        since=None,
        timeout=0,
        filter_id=FilterID(json.dumps(sync_filter)),
        set_presence=PresenceState.OFFLINE,
    )
    room_data = data.get("rooms", {}).get("join", {}).get(room_id, {})
    return [
        ReceiptEvent.deserialize(
            {**event, "room_id": room_id, "content": _only_users(event["content"], users)}
        )
        for event in room_data.get("ephemeral", {}).get("events", [])
        if event.get("type") == "m.receipt"
    ]


def _only_users(content: dict[str, Any], users: set[UserID]) -> dict[str, Any]:
    """Drop bystanders: every receipt position costs the engine a GET /event."""
    return {
        event_id: {
            receipt_type: {user: data for user, data in by_user.items() if user in users}
            for receipt_type, by_user in by_type.items()
        }
        for event_id, by_type in content.items()
    }
