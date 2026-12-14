import asyncio
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

from aiogram import Bot
from aiogram.types import Downloadable, Message
from faststream.nats import NatsBroker

from lecture_assistant.core.background_runner import BackgroundRunner
from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus

START_MESSAGE_TEXT = """
👋 Привет! Отправь мне аудио/видео лекции в любом формате:
"""
JOB_STARTED_TEXT = """
🕒 Обработка лекции запущена...
"""


async def cmd_start(msg: Message) -> None:
    await msg.answer(START_MESSAGE_TEXT)


@asynccontextmanager
async def _handle_lecture_failure(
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


async def _ffmpeg_process(
    ffmpeg_path: str, original_path: Path, result_path: Path
) -> int:
    convert_process = await asyncio.create_subprocess_exec(
        ffmpeg_path,
        "-loglevel",
        "error",
        "-i",
        str(original_path),
        "-map",
        "0:a:0",
        "-vn",
        "-c:a",
        "copy",
        str(result_path),
    )
    return await convert_process.wait()


async def _upload_media(
    bot: Bot,
    file_id: str,
    status_message: Message,
    broker: NatsBroker,
    *,
    ffmpeg_path: str,
    ffmpeg_semaphore: asyncio.Semaphore,
    ffmpeg_required: bool,
) -> None:
    job_id = uuid4()
    final_lecture_info = LectureInfo(
        chat_id=status_message.chat.id,
        message_id=status_message.message_id,
        status=LectureStatus.UPLOADED,
    )
    file_extension = ".mka" if ffmpeg_required else ".unifiedaudio"

    async with _handle_lecture_failure(broker, job_id, final_lecture_info):
        key_value = await broker.key_value("lecture-info", declare=False)
        object_storage = await broker.object_storage("lecture-files", declare=False)

        with tempfile.TemporaryDirectory() as temp_dir:
            result_path = Path(temp_dir) / f"{job_id}{file_extension}"
            file_name = result_path.name
            lecture_event = LectureEvent(job_id=job_id, file_name=file_name)

            if not ffmpeg_required:
                await bot.download(file_id, result_path)
            else:
                original_path = Path(temp_dir) / "original"
                await bot.download(file_id, original_path)

                async with ffmpeg_semaphore:
                    ffmpeg_return_code = await _ffmpeg_process(
                        ffmpeg_path, original_path, result_path
                    )
                    if (
                        ffmpeg_return_code != 0
                        or not result_path.exists()
                        or result_path.stat().st_size == 0
                    ):
                        raise RuntimeError("FFmpeg process failed")

            with result_path.open("rb") as audio_file:
                await object_storage.put(file_name, audio_file)

        await key_value.put(str(job_id), final_lecture_info.model_dump_json().encode())

        await broker.publish(
            lecture_event,
            "lecture.uploaded",
            stream="lecture-events",
        )


async def handle_media(
    msg: Message,
    bot: Bot,
    broker: NatsBroker,
    bg_runner: BackgroundRunner,
    ffmpeg_path: str,
    ffmpeg_semaphore: asyncio.Semaphore,
) -> None:
    media = cast(
        Downloadable,
        msg.audio or msg.voice or msg.video or msg.video_note or msg.document,
    )
    status_message = await msg.reply(JOB_STARTED_TEXT)

    ffmpeg_required = bool(
        msg.video
        or msg.video_note
        or (msg.document and cast(str, msg.document.mime_type).startswith("video/"))
    )

    bg_runner.run(
        _upload_media(
            bot,
            media.file_id,
            status_message,
            broker,
            ffmpeg_path=ffmpeg_path,
            ffmpeg_semaphore=ffmpeg_semaphore,
            ffmpeg_required=ffmpeg_required,
        )
    )
