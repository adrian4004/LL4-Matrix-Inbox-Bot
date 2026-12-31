"""Entry point: python -m matrix_inbox_bot [-c config.yaml]"""

from __future__ import annotations

import argparse
import asyncio
import logging

from .bot import Bot
from .config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Matrix Inbox-Aggregator Bot")
    parser.add_argument(
        "-c",
        "--config",
        default="config.yaml",
        help="Path to the YAML config file (optional when the MATRIX_* variables are set)",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Debug logging")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = load_config(args.config)

    async def _run() -> None:
        # Bot must be constructed inside the loop (aiohttp sessions bind to it).
        await Bot(config).run()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
