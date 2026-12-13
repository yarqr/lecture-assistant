import asyncio
import os
import subprocess
import tempfile
from pathlib import Path
from typing import cast

from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.services.transcriber.speechkit import (
    get_transcription,
    start_recognition,
)
from lecture_assistant.services.transcriber.yandex_storage import upload_audio


def convert_audio_to_mp3(input_path: Path, output_path: Path) -> None:
    ffmpeg_path = os.environ["FFMPEG_PATH"]

    subprocess.run(
        [
            ffmpeg_path,
            "-y",
            "-i",
            str(input_path),
            "-vn",
            "-codec:a",
            "libmp3lame",
            "-q:a",
            "2",
            str(output_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )


async def transcribe_lecture(lecture_event: LectureEvent, broker: NatsBroker) -> None:
    job_id = lecture_event.job_id
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(job_id))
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

        mp3_path = tmp_path / f"{lecture_path.stem}.mp3"
        convert_audio_to_mp3(lecture_path, mp3_path)
        mp3_object_name = f"{job_id}.mp3"
        audio_url = await asyncio.to_thread(
            upload_audio,
            mp3_path,
            mp3_object_name,
        )
        operation_id = await start_recognition(audio_url)
        transcript = await get_transcription(operation_id)

    file_name = f"{job_id}.txt"
    await object_storage.put(file_name, transcript.encode())

    lecture_info.status = LectureStatus.TRANSCRIBED
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )

    result_event = LectureEvent(
        job_id=job_id,
        file_name=file_name,
    )

    await broker.publish(result_event, "lecture.transcribed", stream="lecture-events")
