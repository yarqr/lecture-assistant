"""Обработчики входящих сообщений бота."""

import asyncio
import tempfile
from pathlib import Path
from typing import cast
from uuid import uuid4

from aiogram import Bot
from aiogram.types import Downloadable, Message
from faststream.nats import NatsBroker

from lecture_assistant.core.background_runner import BackgroundRunner
from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.infrastructure.utils import report_lecture_failure

START_MESSAGE_TEXT = """
👋 Привет! Отправь мне аудио/видео лекции для конспектирования
"""
INCORRECT_INPUT_MESSAGE_TEXT = """
❌ Некорректный формат лекции
"""
JOB_STARTED_TEXT = """
🕒 Обработка лекции запущена...
"""

_UPLOAD_MEDIA_SEMAPHORE = asyncio.Semaphore(5)


async def cmd_start(msg: Message) -> None:
    """Приветственное сообщение."""
    await msg.reply(START_MESSAGE_TEXT)


async def incorrect_input(msg: Message) -> None:
    """Сообщение пользователю о неподдерживаемом формате."""
    await msg.reply(INCORRECT_INPUT_MESSAGE_TEXT)


async def _ffmpeg_process(original_path: Path, result_path: Path) -> int:
    """Извлечение аудиодорожки из видео."""
    convert_process = await asyncio.create_subprocess_exec(
        "ffmpeg",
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
    ffmpeg_required: bool,
) -> None:
    """Загрузка медиа, его сохранение и публикация события начала обработки."""
    job_id = uuid4()
    final_lecture_info = LectureInfo(
        chat_id=status_message.chat.id,
        message_id=status_message.message_id,
        status=LectureStatus.UPLOADED,
    )
    file_extension = ".mka" if ffmpeg_required else ".unifiedaudio"

    async with report_lecture_failure(broker, job_id, final_lecture_info):
        key_value = await broker.key_value("lecture-info", declare=False)
        object_storage = await broker.object_storage("lecture-files", declare=False)

        async with _UPLOAD_MEDIA_SEMAPHORE:
            with tempfile.TemporaryDirectory() as temp_dir:
                result_path = Path(temp_dir) / f"{job_id}{file_extension}"
                file_name = result_path.name
                lecture_event = LectureEvent(job_id=job_id, file_name=file_name)

                download_path = (
                    (Path(temp_dir) / "original") if ffmpeg_required else result_path
                )
                file = await bot.get_file(file_id, 600)
                telegram_path = Path(cast(str, file.file_path))
                try:
                    await bot.download_file(telegram_path, download_path)
                finally:
                    await asyncio.to_thread(telegram_path.unlink, True)
                if ffmpeg_required:
                    ffmpeg_return_code = await _ffmpeg_process(
                        download_path, result_path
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
) -> None:
    """Приём медиафайла и запуск его фоновой загрузки."""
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
            ffmpeg_required=ffmpeg_required,
        )
    )
