"""Standalone entrypoint for the Tomato Live async dispatch worker.

Matches Dockerfile and docker-compose.yml command:
    python -m app.worker_main
"""

from __future__ import annotations

import asyncio
import signal

from app.config import get_settings
from app.core.logging import configure_logging
from app.modules.dispatch.worker import DispatchWorker


async def _main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, service="worker")

    worker = DispatchWorker()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, worker.request_stop)
        except NotImplementedError:
            pass

    await worker.run()


def main() -> None:
    """Run the async dispatch worker until interrupted."""
    asyncio.run(_main())


if __name__ == "__main__":
    main()
