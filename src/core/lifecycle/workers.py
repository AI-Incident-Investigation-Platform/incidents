import asyncio
import logging
from collections.abc import Coroutine
from typing import Any

from src.core.config import cfg

log = logging.getLogger(__name__)


class BackgroundWorkers:
    def __init__(self, stop: asyncio.Event) -> None:
        self._stop = stop
        self._tasks: list[asyncio.Task[None]] = []
        self.failed = asyncio.Event()

    def start(self, name: str, job: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(job, name=name)
        self._tasks.append(task)
        task.add_done_callback(self._completed)

    async def close(self) -> None:
        self._stop.set()
        if not self._tasks:
            return
        _, pending = await asyncio.wait(self._tasks, timeout=cfg.service.worker_shutdown_seconds)
        for task in pending:
            task.cancel()
        if pending:
            _, pending = await asyncio.wait(pending, timeout=cfg.service.worker_cancel_seconds)
        if pending:
            raise TimeoutError("Фоновые обработчики не остановились после отмены")
        # Извлекаем исключения всех завершённых задач, не прерывая cleanup.
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _completed(self, task: asyncio.Task[None]) -> None:
        error = None if task.cancelled() else task.exception()
        if not self._stop.is_set():
            log.error(
                "Фоновый обработчик остановился",
                extra={
                    "worker": task.get_name(),
                    "error_type": type(error).__name__ if error is not None else None,
                },
            )
            self.failed.set()
