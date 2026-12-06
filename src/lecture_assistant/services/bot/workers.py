import asyncio
from typing import Annotated, cast

from aiogram import Bot
from faststream import Context
from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus


async def update_lecture_status(
    lecture_event: LectureEvent, broker: NatsBroker, bot: Annotated[Bot, Context("bot")]
) -> None:
    key_value = await broker.key_value("lecture-info", declare=False)
    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))
    text = {
        LectureStatus.UPLOADED: "📤 [1/5] Файл загружен",
        LectureStatus.TRANSCRIBING: "🎧 [2/5] Файл транскрибируется...",
        LectureStatus.TRANSCRIBED: "📝 [3/5] Транскрипция готова",
        LectureStatus.SUMMARIZING: "✍️ [4/5] Составляется конспект лекции...",
        LectureStatus.SUMMARIZED: "📚 [5/5] Конспект готов",
        LectureStatus.COMPLETED: "✅ Готово!",
        LectureStatus.FAILED: "⛔️ Произошла ошибка, попробуйте отправить заново",
    }[lecture_info.status]

    try:
        await bot.edit_message_text(
            text, chat_id=lecture_info.chat_id, message_id=lecture_info.message_id
        )
    finally:
        await asyncio.sleep(1)
