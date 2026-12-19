"""Тесты вспомогательных функций обработки лекций."""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from lecture_assistant.core.models import LectureInfo, LectureStatus
from lecture_assistant.infrastructure.utils import (
    _send_in_progress,
    keep_lecture_process_alive,
    report_lecture_failure,
)


@pytest.mark.asyncio
async def test_report_failure_passes_without_error() -> None:
    """Без исключения статус не меняется и событие не публикуется."""
    broker = AsyncMock()
    info = LectureInfo(chat_id=1, message_id=2, status=LectureStatus.UPLOADED)

    async with report_lecture_failure(broker, uuid4(), info):
        pass

    broker.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_report_failure_marks_failed_and_reraises() -> None:
    """Статус становится FAILED, публикуется событие и ошибка пробрасывается."""
    broker = AsyncMock()
    kv = AsyncMock()
    broker.key_value = AsyncMock(return_value=kv)
    info = LectureInfo(chat_id=1, message_id=2, status=LectureStatus.TRANSCRIBING)
    job_id = uuid4()

    with pytest.raises(ValueError):
        async with report_lecture_failure(broker, job_id, info):
            raise ValueError("boom")

    assert info.status == LectureStatus.FAILED
    kv.put.assert_awaited_once()
    broker.publish.assert_awaited_once()
    assert broker.publish.await_args.args[1] == "lecture.failed"


@pytest.mark.asyncio
async def test_send_in_progress_ignores_errors() -> None:
    """Ошибка подтверждения не останавливает периодическую отправку."""
    msg = AsyncMock()
    msg.in_progress.side_effect = RuntimeError("nats down")

    task = asyncio.create_task(_send_in_progress(msg, 0))
    await asyncio.sleep(0.01)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.in_progress.await_count > 0


@pytest.mark.asyncio
async def test_keep_alive_sends_progress_during_block() -> None:
    """Подтверждения отправляются, а фоновая задача отменяется."""
    msg = AsyncMock()

    async with keep_lecture_process_alive(msg, delay=0):
        await asyncio.sleep(0.01)

    assert msg.in_progress.await_count > 0
