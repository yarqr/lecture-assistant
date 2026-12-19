import asyncio

import pytest

from lecture_assistant.core.background_runner import BackgroundRunner


@pytest.mark.asyncio
async def test_run_adds_and_removes_task():
    runner = BackgroundRunner()

    async def job() -> None:
        return None

    runner.run(job())
    assert len(runner._tasks) == 1

    await asyncio.sleep(0.01)
    assert runner._tasks == set()
