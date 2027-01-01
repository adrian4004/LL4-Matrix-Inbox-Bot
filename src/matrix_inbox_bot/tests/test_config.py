"""Tests for YAML config loading and pydantic validation."""

from __future__ import annotations

from pathlib import Path

import pytest
from ruamel.yaml import YAML

from matrix_inbox_bot.config import Config, TuningConfig, load_config

ROOT = Path(__file__).resolve().parents[3]

MINIMAL_YAML = """\
homeserver:
  address: https://matrix.example.org
  domain: example.org
bot:
  user_id: "@inbox:example.org"
  access_token: bot-token
admin_api:
  access_token: admin-token
"""


def _write(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(content, encoding="utf-8")
    return path


def test_minimal_config_uses_defaults(tmp_path: Path) -> None:
    """A config with only the required sections gets all documented defaults."""
    config = load_config(_write(tmp_path, MINIMAL_YAML))
    assert isinstance(config, Config)
    assert config.homeserver.domain == "example.org"
    assert config.database == "sqlite:inbox.db"
    assert config.inbox_room_name == "📥 Inbox"
    assert config.tuning.debounce_seconds == 45.0
    assert config.tuning.inbox_backfill_max_events == 500


def test_tuning_overrides_are_applied(tmp_path: Path) -> None:
    """Tuning keys given in the file override the defaults, others stay."""
    config = load_config(_write(tmp_path, MINIMAL_YAML + "tuning:\n  debounce_seconds: 5\n"))
    assert config.tuning.debounce_seconds == 5.0
    assert config.tuning.send_rate_per_second == 5.0


def test_missing_required_section_fails(tmp_path: Path) -> None:
    """Leaving out a required section raises a clear ValueError."""
    yaml_without_admin = MINIMAL_YAML.replace("admin_api:\n  access_token: admin-token\n", "")
    with pytest.raises(ValueError, match="admin_api"):
        load_config(_write(tmp_path, yaml_without_admin))


def test_unknown_key_fails(tmp_path: Path) -> None:
    """Unknown keys are rejected instead of silently ignored (fail fast)."""
    with pytest.raises(ValueError, match="debounce_secondz"):
        load_config(_write(tmp_path, MINIMAL_YAML + "tuning:\n  debounce_secondz: 5\n"))


def test_invalid_tuning_value_fails(tmp_path: Path) -> None:
    """Non-positive tuning values are rejected."""
    with pytest.raises(ValueError, match="send_rate_per_second"):
        load_config(_write(tmp_path, MINIMAL_YAML + "tuning:\n  send_rate_per_second: 0\n"))


def test_invalid_user_id_fails(tmp_path: Path) -> None:
    """The bot user_id must look like a Matrix user ID."""
    with pytest.raises(ValueError, match="user_id"):
        load_config(_write(tmp_path, MINIMAL_YAML.replace("@inbox:example.org", "inbox")))


def test_empty_file_fails(tmp_path: Path) -> None:
    """An empty config file raises instead of producing a half-valid config."""
    with pytest.raises(ValueError, match="empty or not a mapping"):
        load_config(_write(tmp_path, ""))


# --- Environment variables (plan.md section 11, decided 2026-12-31) -------------------

FULL_ENV = {
    "MATRIX_HOMESERVER": "http://synapse:8008",
    "MATRIX_SERVER_NAME": "example.org",
    "MATRIX_BOT_USER_ID": "@inbox:example.org",
    "MATRIX_ACCESS_TOKEN": "env-bot-token",
}


def test_env_alone_is_enough_without_file(tmp_path: Path) -> None:
    """Without a config file the required env variables build a complete config."""
    config = load_config(tmp_path / "missing.yaml", env=FULL_ENV)
    assert config.homeserver.address == "http://synapse:8008"
    assert config.homeserver.domain == "example.org"
    assert config.bot.user_id == "@inbox:example.org"
    assert config.bot.access_token == "env-bot-token"
    assert config.database == "sqlite:inbox.db"


def test_admin_token_defaults_to_bot_token(tmp_path: Path) -> None:
    """MATRIX_ADMIN_TOKEN falls back to MATRIX_ACCESS_TOKEN (the bot is its own admin)."""
    config = load_config(tmp_path / "missing.yaml", env=FULL_ENV)
    assert config.admin_api.access_token == "env-bot-token"


def test_explicit_admin_token_wins(tmp_path: Path) -> None:
    """A set MATRIX_ADMIN_TOKEN is used instead of the bot token."""
    env = {**FULL_ENV, "MATRIX_ADMIN_TOKEN": "env-admin-token"}
    config = load_config(tmp_path / "missing.yaml", env=env)
    assert config.admin_api.access_token == "env-admin-token"


def test_env_overrides_file(tmp_path: Path) -> None:
    """Set variables override the file; keys without a variable keep the file value."""
    env = {"MATRIX_ACCESS_TOKEN": "env-bot-token", "INBOX_ROOM_NAME": "Postfach"}
    config = load_config(_write(tmp_path, MINIMAL_YAML), env=env)
    assert config.bot.access_token == "env-bot-token"
    assert config.inbox_room_name == "Postfach"
    assert config.homeserver.address == "https://matrix.example.org"
    # The file's own admin token is not replaced by the bot-token fallback.
    assert config.admin_api.access_token == "admin-token"


def test_empty_env_value_counts_as_unset(tmp_path: Path) -> None:
    """Compose substitutes unset variables with "", which must not wipe file values."""
    env = {"MATRIX_ACCESS_TOKEN": "", "MATRIX_HOMESERVER": ""}
    config = load_config(_write(tmp_path, MINIMAL_YAML), env=env)
    assert config.bot.access_token == "bot-token"
    assert config.homeserver.address == "https://matrix.example.org"


def test_missing_file_and_missing_env_fails(tmp_path: Path) -> None:
    """With neither file nor variables the error names the missing file and the fields."""
    with pytest.raises(ValueError, match=r"missing\.yaml.*MATRIX_ACCESS_TOKEN"):
        load_config(tmp_path / "missing.yaml", env={})


def test_partial_env_without_file_fails(tmp_path: Path) -> None:
    """A forgotten required variable fails at startup instead of running half-configured."""
    env = {k: v for k, v in FULL_ENV.items() if k != "MATRIX_SERVER_NAME"}
    with pytest.raises(ValueError, match="domain"):
        load_config(tmp_path / "missing.yaml", env=env)


def test_homeserver_without_scheme_fails(tmp_path: Path) -> None:
    """A placeholder such as "set MATRIX_HOMESERVER" or a bare host is rejected."""
    env = {**FULL_ENV, "MATRIX_HOMESERVER": "set MATRIX_HOMESERVER"}
    with pytest.raises(ValueError, match="address"):
        load_config(tmp_path / "missing.yaml", env=env)


def test_token_with_whitespace_fails(tmp_path: Path) -> None:
    """Access tokens never contain spaces; a placeholder text is rejected."""
    env = {**FULL_ENV, "MATRIX_ACCESS_TOKEN": "set MATRIX_ACCESS_TOKEN"}
    with pytest.raises(ValueError, match="access_token"):
        load_config(tmp_path / "missing.yaml", env=env)


def test_file_is_still_read_without_env(tmp_path: Path) -> None:
    """The local file-only setup keeps working when no variable is set."""
    config = load_config(_write(tmp_path, MINIMAL_YAML), env={})
    assert config.bot.access_token == "bot-token"
    assert config.admin_api.access_token == "admin-token"


# --- Done retention (plan.md section 11, decided 2027-01-01) --------------------------

RETENTION_YAML = MINIMAL_YAML + "tuning:\n  done_retention_minutes: 30\n"


def test_done_retention_defaults_to_five_minutes(tmp_path: Path) -> None:
    config = load_config(tmp_path / "missing.yaml", env=FULL_ENV)
    assert config.tuning.done_retention_minutes == 5.0


@pytest.mark.parametrize(("value", "expected"), [("10", 10.0), ("", 30.0)])
def test_done_retention_variable_overrides_file_unless_empty(
    tmp_path: Path, value: str, expected: float
) -> None:
    env = {"INBOX_DONE_RETENTION_MINUTES": value}
    config = load_config(_write(tmp_path, RETENTION_YAML), env=env)
    assert config.tuning.done_retention_minutes == expected


@pytest.mark.parametrize("value", ["abc", "0", "-1", "inf", "nan"])
def test_invalid_done_retention_variable_fails(tmp_path: Path, value: str) -> None:
    env = {**FULL_ENV, "INBOX_DONE_RETENTION_MINUTES": value}
    with pytest.raises(ValueError, match="done_retention_minutes"):
        load_config(tmp_path / "missing.yaml", env=env)


def test_replaced_retention_key_fails_naming_the_new_one(tmp_path: Path) -> None:
    """Old files would otherwise keep 24 h without anyone noticing."""
    content = MINIMAL_YAML + "tuning:\n  done_retention_hours: 24\n"
    with pytest.raises(ValueError, match="replaced by done_retention_minutes"):
        load_config(_write(tmp_path, content), env={})


def test_example_file_documents_the_tuning_defaults() -> None:
    config = load_config(ROOT / "config.example.yaml", env={})
    assert config.tuning == TuningConfig()


def test_compose_passes_the_done_retention_variable() -> None:
    """Without this line a value set in Coolify never reaches the container."""
    compose = YAML(typ="safe").load(ROOT / "compose.yaml")
    environment = compose["services"]["inbox-bot"]["environment"]
    assert environment["INBOX_DONE_RETENTION_MINUTES"] == "${INBOX_DONE_RETENTION_MINUTES:-}"
