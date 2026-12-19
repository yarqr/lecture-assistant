"""Обработчик события lecture.uploaded.

Скачивает запись лекции, конвертирует её в MP3, распознаёт речь
и сохраняет текст. Ведёт статусы лекции и помечает её как FAILED при ошибке.
"""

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
from lecture_assistant.services.transcriber.speechkit import SpeechKit
from lecture_assistant.services.transcriber.yandex_storage import YandexStorage


async def _recognize(
    mp3_path: Path,
    object_name: str,
    *,
    speechkit: SpeechKit,
    yandex_storage: YandexStorage,
) -> str:
    """Загружает MP3 в S3, запускает распознавание и возвращает текст.

    Аудио удаляется из S3 в любом случае, даже если распознавание упало.
    Ошибка при удалении не перекрывает основную ошибку.
    """
    try:
        audio_url = await yandex_storage.upload_audio(mp3_path, object_name)
        operation_id = await speechkit.start_recognition(audio_url)
        return await speechkit.get_transcription(operation_id)
    finally:
        with suppress(Exception):
            await yandex_storage.delete_audio(object_name)


async def convert_audio_to_mp3(input_path: Path, output_path: Path) -> None:
    """Конвертирует аудио или видео в моно MP3 с битрейтом 64 kbps через ffmpeg.

    Raises:
        RuntimeError: если ffmpeg завершился с ненулевым кодом.

    """
    process = await asyncio.create_subprocess_exec(
        "ffmpeg",
        "-nostdin",
        "-y",
        "-loglevel",
        "error",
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
    )
    if await process.wait() != 0:
        raise RuntimeError(f"FFmpeg process failed with code {process.returncode}")


async def transcribe_lecture(
    lecture_event: LectureEvent,
    broker: NatsBroker,
    msg: NatsMessage,
    speechkit: Annotated[SpeechKit, Context("speechkit")],
    yandex_storage: Annotated[YandexStorage, Context("yandex_storage")],
) -> None:
    """Обрабатывает событие lecture.uploaded и сохраняет текст лекции.

    Последовательно меняет статус лекции в KV: TRANSCRIBING, затем
    TRANSCRIBED. Текст сохраняется в lecture-files как <job_id>.txt,
    после чего публикуется lecture.transcribed. При ошибке статус становится
    FAILED и публикуется lecture.failed.
    """
    job_id = lecture_event.job_id
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    async with (
        report_lecture_failure(broker, job_id, lecture_info),
        keep_lecture_process_alive(msg),
    ):
        lecture_info.status = LectureStatus.TRANSCRIBING
        await key_value.put(str(job_id), lecture_info.model_dump_json().encode())
        await broker.publish(
            lecture_event, "lecture.update_status", stream="lecture-events"
        )

        object_storage = await broker.object_storage("lecture-files", declare=False)

        with tempfile.TemporaryDirectory() as tmp:
            lecture_path = Path(tmp) / lecture_event.file_name
            with lecture_path.open("wb") as audio_file:
                await object_storage.get(lecture_event.file_name, audio_file)

            mp3_path = Path(tmp) / f"{job_id}.mp3"
            await convert_audio_to_mp3(lecture_path, mp3_path)
            transcript = await _recognize(
                mp3_path,
                mp3_path.name,
                speechkit=speechkit,
                yandex_storage=yandex_storage,
            )

        file_name = f"{job_id}.txt"
        await object_storage.put(file_name, transcript.encode())

        lecture_info.status = LectureStatus.TRANSCRIBED
        await key_value.put(str(job_id), lecture_info.model_dump_json().encode())
        await broker.publish(
            LectureEvent(job_id=job_id, file_name=file_name),
            "lecture.transcribed",
            stream="lecture-events",
        )
