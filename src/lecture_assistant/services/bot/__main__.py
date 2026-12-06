import asyncio
import os

from aiogram import Bot, Dispatcher, F
from aiogram.enums import ChatType
from aiogram.filters import CommandStart
from aiogram.types import BotCommand
from dotenv import load_dotenv
from faststream import FastStream
from faststream.nats import NatsBroker, PullSub

from lecture_assistant.core.background_runner import BackgroundRunner
from lecture_assistant.services.bot.handlers import cmd_start, handle_media
from lecture_assistant.services.bot.workers import send_lecture, update_lecture_status


async def main() -> None:
    load_dotenv()

    bot = Bot(os.environ["BOT_TOKEN"])
    dp = Dispatcher()

    await bot.set_my_commands(
        [BotCommand(command="start", description="🔄 Перезапустить бота")]
    )
    dp.message.filter(F.chat.type == ChatType.PRIVATE)

    dp.message.register(cmd_start, CommandStart())
    dp.message.register(
        handle_media,
        F.audio
        | F.voice
        | F.video
        | F.video_note
        | F.document.mime_type.regexp(r"(audio|video)/"),
    )

    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global("bot", bot)

    broker.subscriber(
        "lecture.summarized",
        stream="lecture-events",
        durable="lecture_delivery",
        pull_sub=PullSub(timeout=1),
    )(send_lecture)
    broker.subscriber(
        "lecture.*",
        stream="lecture-events",
        durable="status_updater",
        pull_sub=PullSub(timeout=1),
    )(update_lecture_status)

    app = FastStream(broker)

    await app.start()
    try:
        job_ttl = 24 * 60 * 60
        await broker.object_storage("lecture-files", ttl=job_ttl)
        await broker.key_value("lecture-info", ttl=job_ttl)
        await bot.delete_webhook(drop_pending_updates=True)

        await dp.start_polling(
            bot,
            broker=broker,
            bg_runner=BackgroundRunner(),
            ffmpeg_path=os.environ["FFMPEG_PATH"],
            ffmpeg_semaphore=asyncio.Semaphore(5),
        )
    finally:
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
