# --- Builder ---------------------------------------------------------------
# Baut das Virtualenv nach /app/.venv. Dependencies werden vor dem Kopieren von
# src/ installiert, damit Code-Aenderungen den Dependency-Layer nicht invalidieren.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim@sha256:e5b65587bce7de595f299855d7385fe7fca39b8a74baa261ba1b7147afa78e58 AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev

# --- Runtime ---------------------------------------------------------------
# Offizielles Python-Image ohne uv/Compiler-Toolchain. bookworm-Pin passend zur
# Builder-Stage, damit das mitkopierte .venv zur gleichen glibc/Python-ABI passt.
FROM python:3.12-slim-bookworm@sha256:4766d8b510c428e595d74b9cc5bbb2fae8e26316fffb4adc89908d79aacd58a2

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"

RUN groupadd -g 1000 app \
    && useradd -u 1000 -r -g app -d /app -s /sbin/nologin app

COPY --from=builder --chown=app:app /app /app

# /data ist das State-Volume (config.yaml + inbox.db) und muss dem App-User gehoeren.
RUN install -d -o app -g app /data

USER app
WORKDIR /data

# The bot touches ./.heartbeat after every processed /sync batch (bot.py); a hung
# sync loop leaves the process alive but the heartbeat stale, which
# restart:unless-stopped alone wouldn't catch.
HEALTHCHECK --interval=60s --timeout=5s --start-period=60s --retries=3 \
    CMD python -c "import os,sys,time; sys.exit(0 if time.time() - os.path.getmtime('.heartbeat') < 180 else 1)"

ENTRYPOINT ["/app/.venv/bin/matrix-inbox-bot"]
CMD ["-c", "/data/config.yaml"]
