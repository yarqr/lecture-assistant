"""Тесты фонового запуска асинхронных задач."""

import asyncio

import pytest

from lecture_assistant.core.background_runner import BackgroundRunner


@pytest.mark.asyncio
async def test_run_adds_and_removes_task() -> None:
    """Задача попадает в хранилище при запуске и удаляется после завершения."""
    runner = BackgroundRunner()

    async def job() -> None:
        """Пустая фоновая задача."""
        return None

    runner.run(job())
    assert len(runner._tasks) == 1

    await asyncio.sleep(0.01)
    assert runner._tasks == set()
