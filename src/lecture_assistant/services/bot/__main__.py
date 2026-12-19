"""Точка входа бота."""

import asyncio
import os

from aiogram import Bot, Dispatcher, F
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ChatType
from aiogram.filters import CommandStart
from aiogram.types import BotCommand
from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub

from lecture_assistant.core.background_runner import BackgroundRunner
from lecture_assistant.services.bot.handlers import (
    cmd_start,
    handle_media,
    incorrect_input,
)
from lecture_assistant.services.bot.workers import send_lecture, update_lecture_status


async def main() -> None:
    """Настройка бота и обработчиков событий."""
    session = AiohttpSession(
        api=TelegramAPIServer.from_base("http://telegram-bot-api:8081", is_local=True)
    )
    bot = Bot(os.environ["BOT_TOKEN"], session)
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
    dp.message.register(incorrect_input)

    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global("bot", bot)

    lecture_events_stream = JStream("lecture-events", declare=False)
    broker.subscriber(
        "lecture.summarized",
        stream=lecture_events_stream,
        durable="lecture_delivery",
        pull_sub=PullSub(timeout=1),
    )(send_lecture)
    broker.subscriber(
        "lecture.*",
        stream=lecture_events_stream,
        durable="status_updater",
        pull_sub=PullSub(timeout=1),
    )(update_lecture_status)

    app = FastStream(broker)

    await app.start()
    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(
            bot,
            broker=broker,
            bg_runner=BackgroundRunner(),
        )
    finally:
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
