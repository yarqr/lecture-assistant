import asyncio
import tempfile
from pathlib import Path
from typing import cast

from aiogram import Bot
from aiogram.types import Downloadable, Message

START_MESSAGE_TEXT = """
Привет! Отправь мне аудио/видео лекции в любом формате:
"""


async def cmd_start(msg: Message) -> None:
    await msg.answer(START_MESSAGE_TEXT)


async def handle_media(msg: Message, bot: Bot, ffmpeg_path: str) -> None:
    file_id = cast(
        Downloadable,
        msg.audio or msg.voice or msg.video or msg.video_note or msg.document,
    ).file_id

    with tempfile.TemporaryDirectory() as temp_dir:
        input_path = Path(temp_dir) / "input"
        output_path = Path(temp_dir) / "output.mp3"
        await bot.download(file_id, input_path)

        convert_process = await asyncio.create_subprocess_exec(
            ffmpeg_path,
            "-loglevel",
            "error",
            "-i",
            str(input_path),
            str(output_path),
        )
        await convert_process.wait()

        # TODO: save to [obj_store, key_value] and send their keys to queue
