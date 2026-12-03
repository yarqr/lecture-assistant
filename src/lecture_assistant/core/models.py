from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel


class LectureEvent(BaseModel):
    job_id: UUID
    file_name: str


class LectureStatus(StrEnum):
    UPLOADED = "uploaded"

    TRANSCRIBING = "transcribing"
    TRANSCRIBED = "transcribed"

    SUMMARIZING = "summarizing"
    SUMMARIZED = "summarized"

    COMPLETED = "completed"

    FAILED = "failed"


class LectureInfo(BaseModel):
    chat_id: int
    message_id: int
    status: LectureStatus
