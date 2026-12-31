"""Shared pytest fixtures: test config and a real SQLite-backed store."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from mautrix.util.async_db import Database

from matrix_inbox_bot.config import (
    AdminApiConfig,
    BotConfig,
    Config,
    HomeserverConfig,
    TuningConfig,
)
from matrix_inbox_bot.db import Store, upgrade_table


@pytest.fixture
def config(tmp_path: Path) -> Config:
    """Provide a valid config pointing at a throwaway SQLite database."""
    return Config(
        homeserver=HomeserverConfig(address="https://matrix.example.org", domain="example.org"),
        bot=BotConfig(user_id="@inbox:example.org", access_token="bot-token"),
        admin_api=AdminApiConfig(access_token="admin-token"),
        database=f"sqlite:{tmp_path}/inbox.db",
        tuning=TuningConfig(debounce_seconds=0.05, send_rate_per_second=1000.0),
    )


@pytest.fixture
async def store(config: Config) -> AsyncIterator[Store]:
    """Provide a Store backed by a fresh, fully-migrated SQLite database."""
    db = Database.create(
        config.database, upgrade_table=upgrade_table, log=logging.getLogger("test-db")
    )
    await db.start()
    yield Store(db)
    await db.stop()
