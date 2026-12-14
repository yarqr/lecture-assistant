from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from faststream.nats import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus


@asynccontextmanager
async def report_lecture_failure(
    broker: NatsBroker, job_id: UUID, lecture_info: LectureInfo
) -> AsyncIterator[None]:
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
