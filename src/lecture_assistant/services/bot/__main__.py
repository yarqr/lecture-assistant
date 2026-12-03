import asyncio
import os

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import BotCommand
from dotenv import load_dotenv

from lecture_assistant.services.bot.handlers import cmd_start, process_media


async def main() -> None:
    load_dotenv()

    bot = Bot(os.environ["BOT_TOKEN"])
    dp = Dispatcher()

    await bot.set_my_commands(
        [BotCommand(command="start", description="🔄 Перезапустить бота")]
    )

    dp.message.register(cmd_start, CommandStart())
    dp.message.register(
        process_media,
        F.audio
        | F.voice
        | F.video
        | F.video_note
        | F.document.mime_type.regexp(r"(audio|video)/"),
    )

    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot, ffmpeg_path=os.environ["FFMPEG_PATH"])


if __name__ == "__main__":
    asyncio.run(main())
