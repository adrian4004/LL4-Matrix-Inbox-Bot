"""SQLite persistence layer (mautrix.util.async_db, see plan.md sections 7.2 and 8)."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from mautrix.client.state_store import SyncStore
from mautrix.types import EventID, RoomID, SyncToken, UserID
from mautrix.util.async_db import Connection, Database, UpgradeTable

# asyncpg.Record / aiosqlite.Row — duck-typed mapping access only
Record = Any

upgrade_table = UpgradeTable()


@upgrade_table.register(description="Initial schema")
async def upgrade_v1(conn: Connection) -> None:
    await conn.execute(
        """CREATE TABLE inbox_user (
            user_id     TEXT PRIMARY KEY,
            dm_room_id  TEXT
        )"""
    )
    await conn.execute(
        """CREATE TABLE room (
            room_id                  TEXT PRIMARY KEY,
            kind                     TEXT NOT NULL,  -- 'watched' | 'inbox'
            encrypted                INTEGER NOT NULL DEFAULT 0,
            last_processed_event_id  TEXT
        )"""
    )
    await conn.execute(
        """CREATE TABLE membership (
            room_id  TEXT NOT NULL,
            user_id  TEXT NOT NULL,
            PRIMARY KEY (room_id, user_id)
        )"""
    )
    await conn.execute(
        """CREATE TABLE unread_item (
            id               INTEGER PRIMARY KEY,
            user_id          TEXT NOT NULL,
            room_id          TEXT NOT NULL,
            thread_id        TEXT,  -- NULL = main timeline
            source_event_id  TEXT NOT NULL,
            source_ts        BIGINT NOT NULL,
            sender           TEXT NOT NULL,
            preview          TEXT,  -- only for unencrypted rooms (plan.md 5)
            is_mention       INTEGER NOT NULL DEFAULT 0,
            state            TEXT NOT NULL DEFAULT 'unread',  -- 'unread' | 'read'
            read_at          BIGINT,
            inbox_event_id   TEXT,
            shown_done       INTEGER NOT NULL DEFAULT 0,
            UNIQUE (user_id, source_event_id)
        )"""
    )
    await conn.execute(
        "CREATE INDEX unread_item_gate ON unread_item (user_id, room_id, thread_id, state)"
    )
    await conn.execute("CREATE INDEX unread_item_inbox_evt ON unread_item (inbox_event_id)")
    await conn.execute(
        """CREATE TABLE sync_state (
            key    TEXT PRIMARY KEY,
            value  TEXT NOT NULL
        )"""
    )


@upgrade_table.register(description="Track bot-owned done/reopen reaction event ids for toggling")
async def upgrade_v2(conn: Connection) -> None:
    await conn.execute("ALTER TABLE unread_item ADD COLUMN done_reaction_event_id TEXT")
    await conn.execute("ALTER TABLE unread_item ADD COLUMN reopen_reaction_event_id TEXT")


@upgrade_table.register(description="Track bot-owned delete reaction event id for reconciliation")
async def upgrade_v3(conn: Connection) -> None:
    await conn.execute("ALTER TABLE unread_item ADD COLUMN delete_reaction_event_id TEXT")


@upgrade_table.register(description="Index for the cleanup sweep (expired done items)")
async def upgrade_v4(conn: Connection) -> None:
    await conn.execute("CREATE INDEX unread_item_done_expiry ON unread_item (state, read_at)")


@upgrade_table.register(description="Onboarding tutorial progress per user")
async def upgrade_v5(conn: Connection) -> None:
    await conn.execute(
        """CREATE TABLE tutorial_state (
            user_id            TEXT PRIMARY KEY,
            dm_room_id         TEXT NOT NULL,
            step               TEXT NOT NULL,  -- 'delete_welcome' | 'done' | 'reopen' | 'delete'
            message_event_id   TEXT NOT NULL,
            reaction_event_id  TEXT
        )"""
    )
    await conn.execute("CREATE INDEX tutorial_state_msg ON tutorial_state (message_event_id)")


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class UnreadItem:
    id: int
    user_id: UserID
    room_id: RoomID
    thread_id: EventID | None
    source_event_id: EventID
    source_ts: int
    sender: UserID
    preview: str | None
    is_mention: bool
    state: str
    read_at: int | None
    inbox_event_id: EventID | None
    shown_done: bool
    done_reaction_event_id: EventID | None
    reopen_reaction_event_id: EventID | None
    delete_reaction_event_id: EventID | None

    @classmethod
    def from_row(cls, row: Record) -> UnreadItem:
        return cls(
            id=row["id"],
            user_id=UserID(row["user_id"]),
            room_id=RoomID(row["room_id"]),
            thread_id=EventID(row["thread_id"]) if row["thread_id"] else None,
            source_event_id=EventID(row["source_event_id"]),
            source_ts=row["source_ts"],
            sender=UserID(row["sender"]),
            preview=row["preview"],
            is_mention=bool(row["is_mention"]),
            state=row["state"],
            read_at=row["read_at"],
            inbox_event_id=EventID(row["inbox_event_id"]) if row["inbox_event_id"] else None,
            shown_done=bool(row["shown_done"]),
            done_reaction_event_id=(
                EventID(row["done_reaction_event_id"]) if row["done_reaction_event_id"] else None
            ),
            reopen_reaction_event_id=(
                EventID(row["reopen_reaction_event_id"])
                if row["reopen_reaction_event_id"]
                else None
            ),
            delete_reaction_event_id=(
                EventID(row["delete_reaction_event_id"])
                if row["delete_reaction_event_id"]
                else None
            ),
        )


@dataclass
class TutorialState:
    user_id: UserID
    dm_room_id: RoomID
    step: str
    message_event_id: EventID
    reaction_event_id: EventID | None

    @classmethod
    def from_row(cls, row: Record) -> TutorialState:
        return cls(
            user_id=UserID(row["user_id"]),
            dm_room_id=RoomID(row["dm_room_id"]),
            step=row["step"],
            message_event_id=EventID(row["message_event_id"]),
            reaction_event_id=(
                EventID(row["reaction_event_id"]) if row["reaction_event_id"] else None
            ),
        )


_ITEM_COLS = (
    "id, user_id, room_id, thread_id, source_event_id, source_ts, sender, preview,"
    " is_mention, state, read_at, inbox_event_id, shown_done,"
    " done_reaction_event_id, reopen_reaction_event_id, delete_reaction_event_id"
)


class Store(SyncStore):
    """All database access. Also acts as the mautrix SyncStore.

    Sync-token semantics (plan.md 9.1): mautrix calls put_next_batch *before* the
    batch is processed, so we only stash the token in memory there and persist it
    in commit_next_batch(), which the bot calls after all handlers finished.
    """

    def __init__(self, db: Database) -> None:
        self.db = db
        self._pending_next_batch: SyncToken | None = None
        # room_id → kind ('watched' | 'inbox' | None). get_room_kind runs for every
        # incoming event; the bot only sees events for rooms it is in, so this stays
        # bounded by the joined-room count.
        self._room_kind_cache: dict[RoomID, str | None] = {}

    # --- SyncStore ---

    async def put_next_batch(self, next_batch: SyncToken) -> None:
        self._pending_next_batch = next_batch

    async def get_next_batch(self) -> SyncToken:
        row = await self.db.fetchrow("SELECT value FROM sync_state WHERE key='next_batch'")
        return SyncToken(row["value"]) if row else SyncToken("")

    async def commit_next_batch(self) -> None:
        if self._pending_next_batch is None:
            return
        await self.db.execute(
            "INSERT INTO sync_state (key, value) VALUES ('next_batch', $1)"
            " ON CONFLICT (key) DO UPDATE SET value=excluded.value",
            self._pending_next_batch,
        )
        self._pending_next_batch = None

    async def clear_next_batch(self) -> None:
        self._pending_next_batch = None
        await self.db.execute("DELETE FROM sync_state WHERE key='next_batch'")

    # --- users / inbox DMs ---

    async def get_dm_room(self, user_id: UserID) -> RoomID | None:
        row = await self.db.fetchrow("SELECT dm_room_id FROM inbox_user WHERE user_id=$1", user_id)
        return RoomID(row["dm_room_id"]) if row and row["dm_room_id"] else None

    async def set_dm_room(self, user_id: UserID, dm_room_id: RoomID) -> None:
        await self.db.execute(
            "INSERT INTO inbox_user (user_id, dm_room_id) VALUES ($1, $2)"
            " ON CONFLICT (user_id) DO UPDATE SET dm_room_id=excluded.dm_room_id",
            user_id,
            dm_room_id,
        )

    async def get_inbox_owner(self, dm_room_id: RoomID) -> UserID | None:
        row = await self.db.fetchrow(
            "SELECT user_id FROM inbox_user WHERE dm_room_id=$1", dm_room_id
        )
        return UserID(row["user_id"]) if row else None

    # --- rooms ---

    async def upsert_room(self, room_id: RoomID, kind: str, encrypted: bool) -> None:
        await self.db.execute(
            "INSERT INTO room (room_id, kind, encrypted) VALUES ($1, $2, $3)"
            " ON CONFLICT (room_id) DO UPDATE SET kind=excluded.kind,"
            " encrypted=excluded.encrypted",
            room_id,
            kind,
            encrypted,
        )
        self._room_kind_cache[room_id] = kind

    async def get_room_kind(self, room_id: RoomID) -> str | None:
        if room_id not in self._room_kind_cache:
            row = await self.db.fetchrow("SELECT kind FROM room WHERE room_id=$1", room_id)
            self._room_kind_cache[room_id] = row["kind"] if row else None
        return self._room_kind_cache[room_id]

    async def is_room_encrypted(self, room_id: RoomID) -> bool:
        row = await self.db.fetchrow("SELECT encrypted FROM room WHERE room_id=$1", room_id)
        return bool(row["encrypted"]) if row else False

    async def set_last_processed(self, room_id: RoomID, event_id: EventID) -> None:
        await self.db.execute(
            "UPDATE room SET last_processed_event_id=$1 WHERE room_id=$2", event_id, room_id
        )

    async def get_last_processed(self, room_id: RoomID) -> EventID | None:
        row = await self.db.fetchrow(
            "SELECT last_processed_event_id FROM room WHERE room_id=$1", room_id
        )
        return (
            EventID(row["last_processed_event_id"])
            if row and row["last_processed_event_id"]
            else None
        )

    async def get_rooms(self, kind: str) -> list[RoomID]:
        rows = await self.db.fetch("SELECT room_id FROM room WHERE kind=$1", kind)
        return [RoomID(r["room_id"]) for r in rows]

    async def delete_room(self, room_id: RoomID) -> None:
        await self.db.execute("DELETE FROM room WHERE room_id=$1", room_id)
        await self.db.execute("DELETE FROM membership WHERE room_id=$1", room_id)
        self._room_kind_cache[room_id] = None

    # --- membership ---

    async def set_members(self, room_id: RoomID, user_ids: list[UserID]) -> None:
        async with self.db.acquire() as conn, conn.transaction():
            await conn.execute("DELETE FROM membership WHERE room_id=$1", room_id)
            await conn.executemany(
                "INSERT OR IGNORE INTO membership (room_id, user_id) VALUES ($1, $2)",
                [(room_id, uid) for uid in user_ids],
            )

    async def add_member(self, room_id: RoomID, user_id: UserID) -> None:
        await self.db.execute(
            "INSERT OR IGNORE INTO membership (room_id, user_id) VALUES ($1, $2)",
            room_id,
            user_id,
        )

    async def remove_member(self, room_id: RoomID, user_id: UserID) -> None:
        await self.db.execute(
            "DELETE FROM membership WHERE room_id=$1 AND user_id=$2", room_id, user_id
        )

    async def get_members(self, room_id: RoomID) -> list[UserID]:
        rows = await self.db.fetch("SELECT user_id FROM membership WHERE room_id=$1", room_id)
        return [UserID(r["user_id"]) for r in rows]

    # --- unread items ---

    async def create_item(
        self,
        user_id: UserID,
        room_id: RoomID,
        thread_id: EventID | None,
        source_event_id: EventID,
        source_ts: int,
        sender: UserID,
        preview: str | None,
        is_mention: bool,
    ) -> UnreadItem | None:
        """Insert a new unread item (write-intent-first, plan.md 9.6).

        Returns None if an item for (user, source event) already exists — that
        makes reprocessing the same event (sync replay, backfill overlap) a no-op.
        """
        row = await self.db.fetchrow(
            "INSERT INTO unread_item"
            " (user_id, room_id, thread_id, source_event_id, source_ts, sender, preview,"
            " is_mention)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
            " ON CONFLICT (user_id, source_event_id) DO NOTHING"
            f" RETURNING {_ITEM_COLS}",
            user_id,
            room_id,
            thread_id,
            source_event_id,
            source_ts,
            sender,
            preview,
            is_mention,
        )
        return UnreadItem.from_row(row) if row else None

    async def has_open_gate_item(
        self, user_id: UserID, room_id: RoomID, thread_id: EventID | None
    ) -> bool:
        """True if a non-mention unread item already blocks new entries (plan.md 4.2)."""
        row = await self.db.fetchrow(
            "SELECT 1 FROM unread_item WHERE user_id=$1 AND room_id=$2"
            " AND thread_id IS $3 AND is_mention=0 AND state='unread' LIMIT 1",
            user_id,
            room_id,
            thread_id,
        )
        return row is not None

    async def get_item(self, item_id: int) -> UnreadItem | None:
        row = await self.db.fetchrow(f"SELECT {_ITEM_COLS} FROM unread_item WHERE id=$1", item_id)
        return UnreadItem.from_row(row) if row else None

    async def get_item_by_inbox_event(self, inbox_event_id: EventID) -> UnreadItem | None:
        row = await self.db.fetchrow(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE inbox_event_id=$1", inbox_event_id
        )
        return UnreadItem.from_row(row) if row else None

    async def mark_read_up_to(
        self,
        user_id: UserID,
        room_id: RoomID,
        thread_id: EventID | None,
        up_to_ts: int,
        all_threads: bool,
    ) -> list[UnreadItem]:
        """Mark unread items covered by a receipt position as read; returns them."""
        if all_threads:
            rows = await self.db.fetch(
                "UPDATE unread_item SET state='read', read_at=$1"
                " WHERE user_id=$2 AND room_id=$3 AND state='unread' AND source_ts<=$4"
                f" RETURNING {_ITEM_COLS}",
                now_ms(),
                user_id,
                room_id,
                up_to_ts,
            )
        else:
            rows = await self.db.fetch(
                "UPDATE unread_item SET state='read', read_at=$1"
                " WHERE user_id=$2 AND room_id=$3 AND state='unread'"
                " AND thread_id IS $4 AND source_ts<=$5"
                f" RETURNING {_ITEM_COLS}",
                now_ms(),
                user_id,
                room_id,
                thread_id,
                up_to_ts,
            )
        return [UnreadItem.from_row(r) for r in rows]

    async def mark_item_read(self, item_id: int) -> None:
        await self.db.execute(
            "UPDATE unread_item SET state='read', read_at=$1 WHERE id=$2", now_ms(), item_id
        )

    async def mark_item_unread(self, item_id: int) -> None:
        """Re-open an item; the kept read_at tells it apart from a never-read one."""
        await self.db.execute("UPDATE unread_item SET state='unread' WHERE id=$1", item_id)

    async def set_inbox_event(self, item_id: int, inbox_event_id: EventID | None) -> None:
        await self.db.execute(
            "UPDATE unread_item SET inbox_event_id=$1 WHERE id=$2", inbox_event_id, item_id
        )

    async def set_shown_done(self, item_id: int, shown_done: bool) -> None:
        await self.db.execute(
            "UPDATE unread_item SET shown_done=$1 WHERE id=$2", shown_done, item_id
        )

    async def set_done_reaction(self, item_id: int, event_id: EventID | None) -> None:
        await self.db.execute(
            "UPDATE unread_item SET done_reaction_event_id=$1 WHERE id=$2", event_id, item_id
        )

    async def set_reopen_reaction(self, item_id: int, event_id: EventID | None) -> None:
        await self.db.execute(
            "UPDATE unread_item SET reopen_reaction_event_id=$1 WHERE id=$2", event_id, item_id
        )

    async def set_delete_reaction(self, item_id: int, event_id: EventID | None) -> None:
        await self.db.execute(
            "UPDATE unread_item SET delete_reaction_event_id=$1 WHERE id=$2", event_id, item_id
        )

    async def delete_item(self, item_id: int) -> None:
        await self.db.execute("DELETE FROM unread_item WHERE id=$1", item_id)

    async def get_items_for_user_room(self, user_id: UserID, room_id: RoomID) -> list[UnreadItem]:
        rows = await self.db.fetch(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE user_id=$1 AND room_id=$2",
            user_id,
            room_id,
        )
        return [UnreadItem.from_row(r) for r in rows]

    async def get_items_for_room(self, room_id: RoomID) -> list[UnreadItem]:
        rows = await self.db.fetch(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE room_id=$1", room_id
        )
        return [UnreadItem.from_row(r) for r in rows]

    async def get_users_with_unread(self, room_id: RoomID) -> set[UserID]:
        rows = await self.db.fetch(
            "SELECT DISTINCT user_id FROM unread_item WHERE room_id=$1 AND state='unread'", room_id
        )
        return {UserID(r["user_id"]) for r in rows}

    async def get_expired_done_items(self, older_than_ms: int) -> list[UnreadItem]:
        rows = await self.db.fetch(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE state='read' AND read_at<=$1",
            older_than_ms,
        )
        return [UnreadItem.from_row(r) for r in rows]

    async def get_unsent_items(self) -> list[UnreadItem]:
        """Items whose inbox message may or may not have gone out (plan.md 9.6)."""
        rows = await self.db.fetch(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE inbox_event_id IS NULL AND state='unread'"
        )
        return [UnreadItem.from_row(r) for r in rows]

    async def get_users_without_dm(self) -> list[UserID]:
        """Members of watched rooms that have no inbox DM yet (eager DM creation)."""
        rows = await self.db.fetch(
            "SELECT DISTINCT m.user_id FROM membership m"
            " JOIN room r ON r.room_id = m.room_id AND r.kind = 'watched'"
            " LEFT JOIN inbox_user u ON u.user_id = m.user_id"
            " WHERE u.user_id IS NULL OR u.dm_room_id IS NULL"
        )
        return [UserID(r["user_id"]) for r in rows]

    # --- onboarding tutorial ---

    _TUTORIAL_COLS = "user_id, dm_room_id, step, message_event_id, reaction_event_id"

    async def get_tutorial(self, user_id: UserID) -> TutorialState | None:
        row = await self.db.fetchrow(
            f"SELECT {self._TUTORIAL_COLS} FROM tutorial_state WHERE user_id=$1", user_id
        )
        return TutorialState.from_row(row) if row else None

    async def get_tutorial_by_message(self, message_event_id: EventID) -> TutorialState | None:
        row = await self.db.fetchrow(
            f"SELECT {self._TUTORIAL_COLS} FROM tutorial_state WHERE message_event_id=$1",
            message_event_id,
        )
        return TutorialState.from_row(row) if row else None

    async def set_tutorial_state(
        self,
        user_id: UserID,
        dm_room_id: RoomID,
        step: str,
        message_event_id: EventID,
        reaction_event_id: EventID | None,
    ) -> None:
        await self.db.execute(
            "INSERT INTO tutorial_state"
            " (user_id, dm_room_id, step, message_event_id, reaction_event_id)"
            " VALUES ($1, $2, $3, $4, $5)"
            " ON CONFLICT (user_id) DO UPDATE SET step=excluded.step,"
            " message_event_id=excluded.message_event_id,"
            " reaction_event_id=excluded.reaction_event_id",
            user_id,
            dm_room_id,
            step,
            message_event_id,
            reaction_event_id,
        )

    async def delete_tutorial(self, user_id: UserID) -> None:
        await self.db.execute("DELETE FROM tutorial_state WHERE user_id=$1", user_id)

    async def get_items_needing_reaction_repair(self) -> list[UnreadItem]:
        """Sent entries missing a button a rate-limited react() call dropped (plan.md 10)."""
        rows = await self.db.fetch(
            f"SELECT {_ITEM_COLS} FROM unread_item WHERE inbox_event_id IS NOT NULL AND ("
            " delete_reaction_event_id IS NULL"
            " OR (shown_done=0 AND done_reaction_event_id IS NULL)"
            " OR (shown_done=1 AND reopen_reaction_event_id IS NULL)"
            ")"
        )
        return [UnreadItem.from_row(r) for r in rows]
