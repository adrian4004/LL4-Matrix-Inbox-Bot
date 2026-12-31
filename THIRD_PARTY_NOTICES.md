# Third-party notices and credits

The Matrix Inbox Bot is licensed under the [GNU Affero General Public License v3.0](LICENSE)
(AGPL-3.0-only). It contains no copied third-party source code. It depends on the open-source
packages below, which are installed at build time from PyPI (pinned in `uv.lock`) and keep their
own licenses. All of them are compatible with the AGPL-3.0. Many thanks to their authors.

## Runtime dependencies

| Package | Version | License | Authors | Source |
|---|---|---|---|---|
| mautrix (mautrix-python) | 0.21.1 | MPL-2.0 | Tulir Asokan and contributors | https://github.com/mautrix/python |
| aiosqlite | 0.22.1 | MIT | Amethyst Reese and contributors | https://github.com/omnilib/aiosqlite |
| pydantic | 2.13.4 | MIT | Samuel Colvin and the Pydantic team | https://github.com/pydantic/pydantic |
| pydantic-core | 2.46.4 | MIT | Samuel Colvin and the Pydantic team | https://github.com/pydantic/pydantic-core |
| ruamel.yaml | 0.19.1 | MIT | Anthon van der Neut | https://sourceforge.net/projects/ruamel-yaml/ |
| aiohttp | 3.14.1 | Apache-2.0 AND MIT | aio-libs team | https://github.com/aio-libs/aiohttp |
| aiohappyeyeballs | 2.7.1 | PSF-2.0 | J. Nick Koston | https://github.com/aio-libs/aiohappyeyeballs |
| aiosignal | 1.4.0 | Apache-2.0 | aio-libs team | https://github.com/aio-libs/aiosignal |
| attrs | 26.1.0 | MIT | Hynek Schlawack and contributors | https://github.com/python-attrs/attrs |
| frozenlist | 1.8.0 | Apache-2.0 | aio-libs team | https://github.com/aio-libs/frozenlist |
| multidict | 6.7.1 | Apache-2.0 | Andrew Svetlov and aio-libs team | https://github.com/aio-libs/multidict |
| propcache | 0.5.2 | Apache-2.0 | Andrew Svetlov and aio-libs team | https://github.com/aio-libs/propcache |
| yarl | 1.24.2 | Apache-2.0 | Andrew Svetlov and aio-libs team | https://github.com/aio-libs/yarl |
| idna | 3.18 | BSD-3-Clause | Kim Davies | https://github.com/kjd/idna |
| annotated-types | 0.7.0 | MIT | Adrian Garcia Badaracco, Samuel Colvin, Zac Hatfield-Dodds | https://github.com/annotated-types/annotated-types |
| typing-extensions | 4.16.0 | PSF-2.0 | Guido van Rossum and the Python typing team | https://github.com/python/typing_extensions |
| typing-inspection | 0.4.2 | MIT | Victorien Plot and the Pydantic team | https://github.com/pydantic/typing-inspection |

mautrix is used unmodified as a library. Its source code (MPL-2.0) is available at the link above;
a container image built from this repository contains it under its own license.

## Development tools (not part of the image)

pytest (MIT), pytest-asyncio (Apache-2.0), ruff (MIT) and mypy (MIT) are used for tests and
linting only. [uv](https://github.com/astral-sh/uv) (Apache-2.0 / MIT, Astral) installs the
dependencies in the build stage of the `Dockerfile`; the final image does not contain it.

## Container base images

- Build stage: `ghcr.io/astral-sh/uv:python3.12-bookworm-slim` by Astral (uv: Apache-2.0 / MIT).
- Runtime stage: the official Docker image `python:3.12-slim-bookworm`, containing CPython
  (PSF License) on Debian bookworm, whose packages carry their own licenses (see
  `/usr/share/doc/*/copyright` inside the image).

## Design references

- **FluffyChat / matrix-dart-sdk** by [Famedly](https://github.com/famedly/matrix-dart-sdk)
  (AGPL-3.0): FluffyChat's way of deciding read/unread state (comparing the timestamp of the
  user's read receipt with the event's `origin_server_ts`, `Room.hasNewMessages`) was the model
  for the bot's receipt handling. No code was taken over; the bot reimplements the idea in Python.
- **The [Matrix specification](https://spec.matrix.org/)** (Apache-2.0, The Matrix.org Foundation)
  defines every event and API the bot uses.
