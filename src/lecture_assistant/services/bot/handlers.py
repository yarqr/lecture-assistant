from aiogram.types import Message


async def cmd_start(msg: Message) -> None:
    await msg.answer("Hello!")
