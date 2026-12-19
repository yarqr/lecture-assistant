"""Обработчики задач бота для работы с лекциями."""

import tempfile
from contextlib import suppress
from pathlib import Path
from typing import Annotated, cast

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import FSInputFile
from faststream import Context
from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.infrastructure.utils import report_lecture_failure


async def update_lecture_status(
    lecture_event: LectureEvent, broker: NatsBroker, bot: Annotated[Bot, Context("bot")]
) -> None:
    """Обновление сообщения в соответствии с текущим статусом лекции."""
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    new_text = {
        LectureStatus.UPLOADED: "📤 [1/5] Файл загружен",
        LectureStatus.TRANSCRIBING: "🎧 [2/5] Файл транскрибируется...",
        LectureStatus.TRANSCRIBED: "📝 [3/5] Транскрипция готова",
        LectureStatus.SUMMARIZING: "✍️ [4/5] Составляется конспект лекции...",
        LectureStatus.SUMMARIZED: "📚 [5/5] Конспект готов",
        LectureStatus.COMPLETED: "✅ Готово!",
        LectureStatus.FAILED: "⛔️ Произошла ошибка, попробуйте отправить заново",
    }[lecture_info.status]
    with suppress(TelegramBadRequest):
        await bot.edit_message_text(
            new_text, chat_id=lecture_info.chat_id, message_id=lecture_info.message_id
        )


async def send_lecture(
    lecture_event: LectureEvent, broker: NatsBroker, bot: Annotated[Bot, Context("bot")]
) -> None:
    """Отправление готового конспекта пользователю и обновление статуса задачи."""
    key_value = await broker.key_value("lecture-info", declare=False)

    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    if lecture_info.status != LectureStatus.SUMMARIZED:
        return

    async with report_lecture_failure(broker, lecture_event.job_id, lecture_info):
        object_storage = await broker.object_storage("lecture-files", declare=False)
        with tempfile.TemporaryDirectory() as tmp:
            lecture_path = Path(tmp) / lecture_event.file_name
            with lecture_path.open("wb") as audio_file:
                await object_storage.get(lecture_event.file_name, audio_file)

            await bot.send_document(
                lecture_info.chat_id,
                FSInputFile(
                    lecture_path, f"lecture{Path(lecture_event.file_name).suffix}"
                ),
                reply_to_message_id=lecture_info.message_id,
            )

    lecture_info.status = LectureStatus.COMPLETED
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )

    await broker.publish(lecture_event, "lecture.completed", stream="lecture-events")
