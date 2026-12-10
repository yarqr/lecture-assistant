import tempfile
from pathlib import Path
from typing import cast

from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus


async def transcribe_lecture(lecture_event: LectureEvent, broker: NatsBroker) -> None:
    job_id = lecture_event.job_id
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    lecture_info.status = LectureStatus.TRANSCRIBING
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )

    object_storage = await broker.object_storage("lecture-files", declare=False)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        lecture_path = tmp_path / lecture_event.file_name

        with lecture_path.open("wb") as audio_file:
            await object_storage.get(lecture_event.file_name, audio_file)

        # TODO: транскрибация аудио
        transcript: str = ""

        result_path = tmp_path / f"{job_id}.txt"
        result_path.write_text(transcript, encoding="utf-8")

        file_name = result_path.name

        with result_path.open("rb") as txt_file:
            await object_storage.put(file_name, txt_file)

    lecture_info.status = LectureStatus.TRANSCRIBED
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )

    result_event = LectureEvent(
        job_id=job_id,
        file_name=file_name,
    )

    await broker.publish(result_event, "lecture.transcribed", stream="lecture-events")
