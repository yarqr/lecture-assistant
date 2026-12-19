import asyncio
import tempfile
from contextlib import suppress
from pathlib import Path
from typing import Annotated, cast

from faststream import Context
from faststream.nats import NatsMessage
from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.infrastructure.utils import (
    keep_lecture_process_alive,
    report_lecture_failure,
)
from lecture_assistant.services.transcriber.speechkit import (
    get_transcription,
    start_recognition,
)
from lecture_assistant.services.transcriber.yandex_storage import (
    delete_audio,
    upload_audio,
)


async def _recognize(
    mp3_path: Path,
    object_name: str,
    stt_api_key: str,
    yandex_folder_id: str,
    yandex_access_key_id: str,
    yandex_secret_access_key: str,
    yandex_bucket_name: str,
) -> str:
    try:
        audio_url = await asyncio.to_thread(
            upload_audio,
            mp3_path,
            object_name,
            yandex_access_key_id,
            yandex_secret_access_key,
            yandex_bucket_name,
        )

        operation_id = await start_recognition(audio_url, stt_api_key, yandex_folder_id)
        return await get_transcription(operation_id, stt_api_key)

    finally:
        with suppress(Exception):
            await asyncio.to_thread(
                delete_audio,
                object_name,
                yandex_access_key_id,
                yandex_secret_access_key,
                yandex_bucket_name,
            )


async def convert_audio_to_mp3(input_path: Path, output_path: Path) -> None:
    process = await asyncio.create_subprocess_exec(
        "ffmpeg",
        "-y",
        "-i",
        str(input_path),
        "-vn",
        "-codec:a",
        "libmp3lame",
        "-ac",
        "1",
        "-b:a",
        "64k",
        str(output_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    _, stderr = await process.communicate()

    if process.returncode != 0:
        raise RuntimeError(
            f"FFmpeg conversion failed: {stderr.decode(errors='replace')}"
        )


async def transcribe_lecture(
    lecture_event: LectureEvent,
    broker: NatsBroker,
    msg: NatsMessage,
    stt_api_key: Annotated[str, Context("stt_api_key")],
    yandex_folder_id: Annotated[str, Context("yandex_folder_id")],
    yandex_access_key_id: Annotated[str, Context("yandex_access_key_id")],
    yandex_secret_access_key: Annotated[str, Context("yandex_secret_access_key")],
    yandex_bucket_name: Annotated[str, Context("yandex_bucket_name")],
) -> None:

    job_id = lecture_event.job_id
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    async with (
        report_lecture_failure(broker, job_id, lecture_info),
        keep_lecture_process_alive(msg),
    ):
        lecture_info.status = LectureStatus.TRANSCRIBING

        await key_value.put(
            str(lecture_event.job_id), lecture_info.model_dump_json().encode()
        )
        await broker.publish(
            lecture_event, "lecture.update_status", stream="lecture-events"
        )

        object_storage = await broker.object_storage("lecture-files", declare=False)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)

            lecture_path = tmp_path / lecture_event.file_name

            with lecture_path.open("wb") as audio_file:
                await object_storage.get(lecture_event.file_name, audio_file)

            mp3_path = tmp_path / f"{lecture_path.stem}.mp3"
            await convert_audio_to_mp3(lecture_path, mp3_path)
            mp3_object_name = f"{job_id}.mp3"

            transcript = await _recognize(
                mp3_path,
                mp3_object_name,
                stt_api_key=stt_api_key,
                yandex_folder_id=yandex_folder_id,
                yandex_access_key_id=yandex_access_key_id,
                yandex_secret_access_key=yandex_secret_access_key,
                yandex_bucket_name=yandex_bucket_name,
            )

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

        await broker.publish(
            result_event, "lecture.transcribed", stream="lecture-events"
        )
