import asyncio
import tempfile
from pathlib import Path
from typing import Annotated, cast

from aiogram import Bot
from aiogram.types import FSInputFile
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


async def send_lecture(
    lecture_event: LectureEvent, broker: NatsBroker, bot: Annotated[Bot, Context("bot")]
) -> None:
    key_value = await broker.key_value("lecture-info", declare=False)
    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))

    with tempfile.TemporaryDirectory() as tmp:
        lecture_path = Path(tmp) / lecture_event.file_name
        object_storage = await broker.object_storage("lecture-files", declare=False)
        with lecture_path.open("wb") as audio_file:
            await object_storage.get(lecture_event.file_name, audio_file)

        await bot.send_document(
            lecture_info.chat_id,
            FSInputFile(lecture_path, f"lecture{Path(lecture_event.file_name).suffix}"),
        )

    lecture_info.status = LectureStatus.COMPLETED
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )
    await broker.publish(lecture_event, "lecture.completed", stream="lecture-events")
