"""Вспомогательные функции для обработки событий."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from uuid import UUID

from faststream.nats import NatsBroker, NatsMessage

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus


@asynccontextmanager
async def report_lecture_failure(
    broker: NatsBroker, job_id: UUID, lecture_info: LectureInfo
) -> AsyncIterator[None]:
    """Обработка ошибки задачи — обновление статуса и публикация события."""
    try:
        yield
    except Exception:
        lecture_info.status = LectureStatus.FAILED
        key_value = await broker.key_value("lecture-info", declare=False)
        await key_value.put(str(job_id), lecture_info.model_dump_json().encode())
        await broker.publish(
            LectureEvent(job_id=job_id, file_name=""),
            "lecture.failed",
            stream="lecture-events",
        )
        raise


async def _send_in_progress(msg: NatsMessage, delay: int) -> None:
    """Периодическое подтверждение обработки события."""
    while True:
        await asyncio.sleep(delay)
        with suppress(Exception):
            await msg.in_progress()


@asynccontextmanager
async def keep_lecture_process_alive(
    msg: NatsMessage,
    delay: int = 10,
) -> AsyncIterator[None]:
    """Поддержка активности события во время обработки лекции."""
    task = asyncio.create_task(_send_in_progress(msg, delay))
    try:
        yield
    finally:
        task.cancel()
