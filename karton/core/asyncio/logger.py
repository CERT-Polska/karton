"""
asyncio implementation of KartonLogHandler
"""

import asyncio
import logging
import platform
import warnings
from typing import Any

from karton.core.logger import LogLineFormatterMixin

from .backend import KartonAsyncBackendProtocol

HOSTNAME = platform.node()

type QueuedRecord = tuple[dict[str, Any], str] | None


async def async_log_consumer(
    queue: asyncio.Queue[QueuedRecord],
    backend: KartonAsyncBackendProtocol,
    channel: str,
) -> None:
    while True:
        item = await queue.get()
        if not item:
            break
        log_line, levelname = item
        try:
            await backend.produce_log(log_line, logger_name=channel, level=levelname)
        except Exception as e:
            warnings.warn(f"Failed to send log to Karton: {e!r}.")


class KartonAsyncLogHandler(logging.Handler, LogLineFormatterMixin):
    """
    logging.Handler that passes logs to the Karton backend.
    """

    def __init__(self, backend: KartonAsyncBackendProtocol, channel: str) -> None:
        logging.Handler.__init__(self)
        self._consumer: asyncio.Task | None = None
        self._queue: asyncio.Queue[QueuedRecord] = asyncio.Queue()
        self._backend = backend
        self._channel = channel

    def emit(self, record: logging.LogRecord) -> None:
        log_line = self.prepare_log_line(record)
        self._queue.put_nowait((log_line, record.levelname))

    def start_consuming(self):
        if self._consumer is not None:
            raise RuntimeError("Consumer already started")
        self._consumer = asyncio.create_task(
            async_log_consumer(self._queue, self._backend, self._channel)
        )

    async def stop_consuming(self):
        if self._consumer is None:
            raise RuntimeError("Consumer is not started")
        self._queue.put_nowait(None)  # Signal that queue is finished
        await self._consumer
