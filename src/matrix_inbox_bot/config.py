"""Configuration loading from YAML and environment variables, validated with pydantic v2.

Environment variables override the file and make it optional (plan.md section 11,
decided 2026-12-31), so container platforms such as Coolify keep the tokens in their
secret store.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from ruamel.yaml import YAML


class _StrictModel(BaseModel):
    """Base for all config sections: unknown keys are an error (fail fast)."""

    model_config = ConfigDict(extra="forbid")


class HomeserverConfig(_StrictModel):
    # Reason: a leftover placeholder ("set MATRIX_HOMESERVER") or a bare host must fail
    # at startup, not as an opaque connection error later.
    address: str = Field(..., pattern=r"^https?://\S+$")
    domain: str = Field(..., min_length=1)


# Access tokens never contain whitespace; this rejects placeholder texts.
_TOKEN_PATTERN = r"^\S+$"


class BotConfig(_StrictModel):
    user_id: str = Field(..., pattern=r"^@.+:.+$")
    access_token: str = Field(..., pattern=_TOKEN_PATTERN)


class AdminApiConfig(_StrictModel):
    access_token: str = Field(..., pattern=_TOKEN_PATTERN)


class TuningConfig(_StrictModel):
    # Planning placeholders from plan.md section 10 — validate against real load.
    debounce_seconds: float = Field(default=45.0, gt=0)
    send_rate_per_second: float = Field(default=5.0, gt=0)
    # Decided in plan.md section 11. Infinity would pass gt=0 and break the sweep.
    done_retention_minutes: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    backfill_max_events: int = Field(default=200, gt=0)
    backfill_max_hours: float = Field(default=48.0, gt=0)
    inbox_backfill_max_events: int = Field(default=500, gt=0)

    @model_validator(mode="before")
    @classmethod
    def _refuse_replaced_key(cls, data: Any) -> Any:
        """Name the successor of done_retention_hours instead of just "extra key"."""
        if isinstance(data, dict) and "done_retention_hours" in data:
            raise ValueError(
                "done_retention_hours was replaced by done_retention_minutes (default 5); "
                "convert the value or remove the line"
            )
        return data


class Config(_StrictModel):
    homeserver: HomeserverConfig
    bot: BotConfig
    admin_api: AdminApiConfig
    database: str = "sqlite:inbox.db"
    inbox_room_name: str = "📥 Inbox"
    tuning: TuningConfig = Field(default_factory=TuningConfig)


# Environment variable -> path of the config key it sets.
ENV_KEYS: dict[str, tuple[str, ...]] = {
    "MATRIX_HOMESERVER": ("homeserver", "address"),
    "MATRIX_SERVER_NAME": ("homeserver", "domain"),
    "MATRIX_BOT_USER_ID": ("bot", "user_id"),
    "MATRIX_ACCESS_TOKEN": ("bot", "access_token"),
    "MATRIX_ADMIN_TOKEN": ("admin_api", "access_token"),
    "INBOX_DATABASE": ("database",),
    "INBOX_ROOM_NAME": ("inbox_room_name",),
    "INBOX_DONE_RETENTION_MINUTES": ("tuning", "done_retention_minutes"),
}

# Variables needed when there is no config file (MATRIX_ADMIN_TOKEN has a default).
REQUIRED_ENV = (
    "MATRIX_HOMESERVER",
    "MATRIX_SERVER_NAME",
    "MATRIX_BOT_USER_ID",
    "MATRIX_ACCESS_TOKEN",
)


def _read_file(path: Path) -> dict[str, Any]:
    """Read the YAML file; a missing file yields an empty mapping."""
    if not path.exists():
        return {}
    raw = YAML(typ="safe").load(path)
    if not isinstance(raw, dict):
        raise ValueError(f"Config file {path} is empty or not a mapping")
    return raw


def _apply_env(raw: dict[str, Any], env: Mapping[str, str]) -> None:
    """Overlay set (non-empty) environment variables onto the raw config in place."""
    for name, keys in ENV_KEYS.items():
        value = env.get(name, "")
        if not value:
            # Reason: Compose substitutes an unset ${VAR} with "", which must not wipe
            # a value from the file.
            continue
        section = raw
        for key in keys[:-1]:
            section = section.setdefault(key, {})
        section[keys[-1]] = value
    # The bot itself must be the Synapse admin (README), so its token is the default.
    bot_token = env.get("MATRIX_ACCESS_TOKEN", "")
    if bot_token:
        raw.setdefault("admin_api", {}).setdefault("access_token", bot_token)


def load_config(path: str | Path, env: Mapping[str, str] | None = None) -> Config:
    """Load and validate the configuration from a YAML file and environment variables.

    Args:
        path: Path to the YAML config file. It may be missing when the required
            environment variables are set.
        env: Environment to read variables from; defaults to ``os.environ``.

    Returns:
        The validated configuration.

    Raises:
        ValueError: If the file is empty or not a mapping, or the merged config fails
            validation.
    """
    path = Path(path)
    raw = _read_file(path)
    _apply_env(raw, os.environ if env is None else env)
    try:
        return Config.model_validate(raw)
    except ValidationError as e:
        if path.exists():
            raise ValueError(f"Invalid config in {path}:\n{e}") from e
        raise ValueError(
            f"Invalid config: no file at {path}, so the environment must provide "
            f"{', '.join(REQUIRED_ENV)}:\n{e}"
        ) from e
