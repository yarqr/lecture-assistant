"""Модели данных для обработки лекций."""

from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel


class LectureEvent(BaseModel):
    """Событие лекции."""

    job_id: UUID
    file_name: str


class LectureStatus(StrEnum):
    """Текущий статус лекции."""

    UPLOADED = "uploaded"

    TRANSCRIBING = "transcribing"
    TRANSCRIBED = "transcribed"

    SUMMARIZING = "summarizing"
    SUMMARIZED = "summarized"

    COMPLETED = "completed"

    FAILED = "failed"


class LectureInfo(BaseModel):
    """Информация о лекции."""

    chat_id: int
    message_id: int
    status: LectureStatus
