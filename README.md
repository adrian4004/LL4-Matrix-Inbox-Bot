# Matrix Inbox Bot

A rule-based bot for a Synapse homeserver that gives every local user a private 1:1
"📥 Inbox" DM and collects their unread updates there: the first unread message per room,
the first unread reply per thread, and every direct mention. Each update is one entry with
a link to the source. Entries follow the user's read receipts and carry three reaction
buttons (✅ done, ⌛️ re-open, 🗑️ delete). No LLM, no AI, only the Matrix Client-Server API
and the Synapse Admin API.

## What it does

- **Rooms:** the bot watches every room it is invited to and joins automatically. Kicking
  it removes the room and its pending entries.
- **Users:** no opt-in. A user's inbox DM is created (and the user force-joined via the
  Synapse Admin API) as soon as they share a watched room with the bot. Muting the DM is the
  opt-out.
- **Entries:** mentions arrive immediately; room and thread entries and their edits are
  buffered for 45 s per user and sent with a global rate limit.
- **Read state:** when the user's read receipt passes the source message, the entry is edited
  to "done" (`m.replace`) and redacted about 5 minutes after it was read (configurable). Until
  then ⌛️ re-opens it; once it is redacted, the button is gone with it. Users with public read
  receipts turned off use ✅ instead.
- **Tutorial:** a new inbox DM opens with a welcome message and one practice entry that walks
  through ✅ → ⌛️ → 🗑️. User-facing texts are German.
- **Restarts:** the bot resumes from its stored sync token, backfills a bounded window per
  room (200 events / 48 h) and fetches current read positions, so a restart neither loses nor
  duplicates entries.
- **Encrypted rooms:** the bot works on unencrypted metadata only. Mentions inside encrypted
  messages are not detected; such messages appear as plain room/thread entries.

FluffyChat users should enable *Settings → Chat → "Hide redacted messages"* so deleted
entries disappear completely; the welcome message points this out.

## Requirements

- A Synapse homeserver whose Admin API (`/_synapse/admin`) the bot can reach.
- A bot account that is a **Synapse admin itself**: force-joining a user into a new DM only
  works for an admin who is already a member of that room, and that is always the bot.
- Docker (with Compose), or Python ≥ 3.12 and [uv](https://docs.astral.sh/uv/).

## Configuration

Environment variables, or a YAML file (`config.example.yaml`), or both. A set variable
overrides the file; without a file the required variables are enough.

| Variable | Required | Meaning |
|---|---|---|
| `MATRIX_HOMESERVER` | yes | Homeserver URL as seen by the bot, with `http://` or `https://` |
| `MATRIX_SERVER_NAME` | yes | `server_name` of the homeserver, the part after `:` in `@user:example.org` |
| `MATRIX_BOT_USER_ID` | yes | Full ID of the bot account, e.g. `@inboxbot:example.org` |
| `MATRIX_ACCESS_TOKEN` | yes | Access token of the bot account |
| `MATRIX_ADMIN_TOKEN` | no | Token for the Synapse Admin API; defaults to `MATRIX_ACCESS_TOKEN` |
| `INBOX_ROOM_NAME` | no | Name of the inbox DM, default `📥 Inbox` |
| `INBOX_DONE_RETENTION_MINUTES` | no | Minutes until a read entry is redacted, default `5`; must be greater than 0 |
| `INBOX_DATABASE` | no | Database URI, default `sqlite:inbox.db` (in `/data` in the container) |

The other tuning values (debounce, rate limit, backfill limits) are set only in the `tuning:`
section of the YAML file; the defaults are listed in `config.example.yaml`.

**Upgrading:** the key `done_retention_hours` was replaced by `done_retention_minutes`. A file
that still has the old key stops the bot at startup; convert the value or remove the line.

## Create the bot account

1. **Register an admin account** inside the Synapse container (`-a` makes it an admin):

   ```sh
   register_new_matrix_user -c /data/homeserver.yaml -u inboxbot -a http://localhost:8008
   ```

2. **Get an access token** with a one-time password login:

   ```sh
   curl -s -X POST https://matrix.example.org/_matrix/client/v3/login \
     -H 'Content-Type: application/json' \
     -d '{"type":"m.login.password","identifier":{"type":"m.id.user","user":"inboxbot"},"password":"…","initial_device_display_name":"inbox-bot"}'
   ```

   Keep `access_token` only in your deployment's secret settings. Do not log this device out;
   that invalidates the token.

3. **Lift the bot's rate limit.** One message can fan out to many inboxes; without this,
   Synapse answers with `429 M_LIMIT_EXCEEDED` and entries arrive slowly:

   ```sh
   curl -s -X POST https://matrix.example.org/_synapse/admin/v1/users/@inboxbot:example.org/override_ratelimit \
     -H 'Authorization: Bearer <access token>' -H 'Content-Type: application/json' \
     -d '{"messages_per_second":0,"burst_count":0}'
   ```

## Deploy on Coolify

1. **Create the bot account** as above.
2. **Create the resource:** *New Resource → Public Repository*, URL of this repository,
   branch `main`, build pack **Docker Compose**, compose file location `/compose.yaml`.
3. **Ignore the domain.** The bot exposes no port and needs no domain; leave the automatic
   `sslip.io` domain unused or remove it.
4. **Set the environment variables** `MATRIX_HOMESERVER`, `MATRIX_SERVER_NAME`,
   `MATRIX_BOT_USER_ID` and `MATRIX_ACCESS_TOKEN` (mark the token as secret). A forgotten or
   placeholder value stops the bot at startup with `Invalid config: …` naming the field.
5. **`MATRIX_HOMESERVER` is seen from inside the container.** If the homeserver has a public
   URL, use it, but check that your reverse proxy forwards `/_synapse/admin` from where the bot
   runs; many setups block it publicly. If Synapse runs on the same host:
   - `localhost` is the bot's own container, not the host.
   - If Synapse is also a Coolify resource, enable *Connect to Predefined Network* on the bot
     and use Synapse's container name, e.g. `http://synapse:8008`.
   - Otherwise use the host's Docker bridge gateway (`docker network inspect bridge` →
     `Gateway`, often `172.17.0.1`) plus Synapse's published port, e.g. `http://172.17.0.1:8008`.
6. **Deploy and read the logs.** Success: `Running as @inboxbot:example.org`.

   | Log | Cause |
   |---|---|
   | `Invalid config: …` | A required variable is missing or still a placeholder (step 4) |
   | `MatrixConnectionError` at `whoami`, the container restarts again and again | `MATRIX_HOMESERVER` not reachable from the container (step 5) |
   | `Access token belongs to …, config says …` | `MATRIX_BOT_USER_ID` does not match the token |
   | `Force-join of … failed: 403` (or `404`) | The bot account is not a Synapse admin, or the proxy blocks `/_synapse/admin` |
   | `Transient homeserver error` with 429 | Rate limit not lifted (account step 3) |

7. **Invite the bot** into a room, write a message as another user and check that user's
   "📥 Inbox" DM. The first entry appears after the 45 s buffer; mentions arrive immediately.

State lives in the named volume `inbox-data` (`/data/inbox.db`, SQLite). Coolify keeps it
across redeploys. Back it up while the bot is stopped, or with
`sqlite3 inbox.db ".backup backup.db"`; a plain copy of the running database can miss writes
still in the `-wal` file.

**Run exactly one instance per bot account.** Two containers with the same account race the
sync loop and duplicate entries. For a second homeserver, create a bot account there and a
second resource with its own variables and volume.

## Run with Docker Compose

```sh
cp .env.example .env   # fill in the values
docker compose up -d --build
docker compose logs -f inbox-bot
```

If Synapse runs in its own Compose project on the same machine, either use the bridge gateway
(step 5 above) or attach the bot to Synapse's network with a `compose.override.yaml` kept out
of git. When both run in one Compose file, give the `synapse` service a healthcheck and make the
bot wait for it, otherwise a cold start can start the bot before Synapse answers:

```yaml
  inbox-bot:
    depends_on:
      synapse:
        condition: service_healthy
  synapse:
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://localhost:8008/health || exit 1"]
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 60s
```

The container runs as a non-root user on a read-only filesystem with all capabilities dropped,
opens no port, and reports unhealthy when no sync batch has completed for three minutes. Base
images are pinned to digests. Schema migrations run automatically at startup.

## Run without Docker

```sh
uv sync
cp config.example.yaml config.yaml   # or set the environment variables
uv run matrix-inbox-bot -c config.yaml
```

## Development

```sh
uv run pytest
uv run ruff check src/
uv run ruff format --check src/
```

Module map: `engine.py` (filter, receipt and button logic; `_sync_item` is the single
idempotent reconciler) · `inbox.py` (DM lifecycle, entry rendering) · `sendqueue.py` (rate
limit and debounce) · `db.py` (schema and store) · `bot.py` (sync loop, backfill, startup
reconciliation) · `receipts.py` (fetches current read positions) · `admin.py` (Synapse Admin
API) · `tutorial.py` (onboarding texts) · `config.py` (file and environment configuration).

Rules: never log message bodies or tokens, only room, event and user IDs. Every message with
markup is sent as `body` and `format` + `formatted_body`.

## License

[AGPL-3.0](LICENSE). Third-party packages and credits: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
