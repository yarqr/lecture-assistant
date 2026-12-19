"""Управление фоновыми асинхронными задачами."""

import asyncio
from collections.abc import Coroutine
from typing import Any


class BackgroundRunner:
    """Сервис для запуска асинхронных задач в фоне."""

    def __init__(self) -> None:
        """Инициализация хранилища фоновых задач."""
        self._tasks: set[asyncio.Task[Any]] = set()

    def run(self, coro: Coroutine[Any, Any, Any]) -> None:
        """Запуск фоновой задачи."""
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
