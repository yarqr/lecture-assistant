import asyncio
import tempfile
from pathlib import Path
from typing import cast
from uuid import uuid4

from aiogram import Bot
from aiogram.types import Downloadable, Message

from lecture_assistant.core.background_runner import BackgroundRunner

START_MESSAGE_TEXT = """
👋 Привет! Отправь мне аудио/видео лекции в любом формате:
"""
JOB_STARTED_TEXT = """
🕒 Обработка лекции запущена...
"""


async def cmd_start(msg: Message) -> None:
    await msg.answer(START_MESSAGE_TEXT)


async def _upload_media(
    bot: Bot,
    file_id: str,
    status_message: Message,
    *,
    ffmpeg_path: str,
    ffmpeg_semaphore: asyncio.Semaphore,
    ffmpeg_required: bool,
) -> None:
    job_id = uuid4()

    with tempfile.TemporaryDirectory() as temp_dir:
        extension = ".mka" if ffmpeg_required else ".unifiedaudio"
        result_path = Path(temp_dir) / f"{job_id}{extension}"

        if not ffmpeg_required:
            await bot.download(file_id, result_path)
        else:
            original_path = Path(temp_dir) / "original"
            await bot.download(file_id, original_path)

            async with ffmpeg_semaphore:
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
                await convert_process.wait()

        # TODO: save to os
    # TODO: save to kv (status_message used here)
    # TODO: send to queue


async def handle_media(
    msg: Message,
    bot: Bot,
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
            ffmpeg_path=ffmpeg_path,
            ffmpeg_semaphore=ffmpeg_semaphore,
            ffmpeg_required=ffmpeg_required,
        )
    )
