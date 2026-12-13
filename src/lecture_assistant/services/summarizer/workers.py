from io import BytesIO
from typing import Annotated, cast
from uuid import UUID

from faststream import Context
from faststream.nats.annotations import NatsBroker
from litellm import acompletion
from nats.js.object_store import ObjectStore

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus

ROLE: str = """
Ты — профессиональный помощник по созданию конспектов лекций.
Твоя задача — выделять ключевые мысли, определения и важные факты.
Не добавляй информацию, которой нет в исходном тексте.
"""

PROMPT: str = """
    Ниже приведена транскрибция лекции. До начала работы определи предмет лекции,
    полностью погрузись в него
    Твоя задача - составить
    конспект в виде разметки (не файла!) в формате markdown (.md),
    охватывающий всю лекцию, по следующим правилам:
    1) Исправляй возможные орфографические ошибки транскрибции
    2) Убирай информацию, не относящуюся к предмету лекции, например:
    истории из жизни преподавателя
    3) Тема лекции должна быть заголовком первого порядка,
        Названия разделов должны быть заголовками второго порядка
        Подразделы, названия логических частей разделов - заголовки третьего порядка
    4) Если видишь в тексте сравнения нескольких понятий вида:
        понятие1, характеристика
        понятие2, характеристика
        и т.д.
       Нужно скомпоновать это в таблицу с заголовком
    5) Если видишь описание свойств объекта/понятия,
        оформляй в виде нумерованного/ненумерованного списка
    6) Если видишь в тексте описание последовательности действий, к примеру:
        сначала происходит действие1, затем действие2, если выполняется условие, то действие3,
        если нет, то действие4
       Нужно представить это в виде mermaid-диаграммы
    7) Внимательно проверяй текст на наличие формул или словесного описания этих формул,
        каждый элемент формулы должен быть обязательно в виде буквы, соответствующей этому элементу
        в науке, к которой относится эта лекция
        затем ОБЯЗАТЕЛЬНО оформляй их в формате LaTeX
    8) Внимательно проверяй текст на наличие конструкций формата (вопрос - ответ), очень важно
        отловить вопросы студентов и ответы преподавателя на них. Такие конструкции оформляй в
        виде цитат
    9) Абсолютно все определения должны быть переданы в полном объеме со всеми деталями, оформлены
        в отдельный абзац
    10) Результатом твоей работы должен быть именно конспект, то есть краткое, и в то же время
        охватывающее весь материал, изложение лекции
    Ещё раз проверь себя по всем десяти пунктам и пришли .md - разметку
"""


async def _update_lecture_status(
    lecture_event: LectureEvent, broker: NatsBroker, status: LectureStatus
) -> None:
    key_value = await broker.key_value("lecture-info", declare=False)
    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))
    lecture_info.status = status
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )


async def summarizing(
    lecture_event: LectureEvent,
    broker: NatsBroker,
    llm_api_key: Annotated[str, Context("llm_api_key")],
    llm_model: Annotated[str, Context("llm_model")],
) -> None:
    await _update_lecture_status(lecture_event, broker, LectureStatus.SUMMARIZING)

    object_storage = await broker.object_storage("lecture-files", declare=False)

    buffer = BytesIO()

    await object_storage.get(
        f"{lecture_event.job_id}.txt",
        buffer,
    )

    lecture_text = buffer.getvalue().decode("utf-8")
    lecture_prompt = f"{PROMPT}\n{lecture_text}"

    llm_api_response = await llm_request(lecture_prompt, llm_api_key, llm_model)

    summarized_lecture = await _write_summary(
        lecture_event.job_id,
        llm_api_response,
        object_storage,
    )

    await _update_lecture_status(lecture_event, broker, LectureStatus.SUMMARIZED)

    await broker.publish(
        summarized_lecture,
        "lecture.summarized",
        stream="lecture-events",
    )


async def llm_request(prompt: str, api_key: str, model: str) -> str:
    response = await acompletion(
        model=model,
        api_key=api_key,
        messages=[
            {
                "role": "system",
                "content": ROLE,
            },
            {
                "role": "user",
                "content": prompt,
            },
        ],
        temperature=0.25,
        max_tokens=16000,  # TODO: подумать как рассчитывать лимит токенов / разбивать генерацию на чанки
    )

    return response.choices[0].message.content or ""


async def _write_summary(
    job_id: UUID,
    content: str,
    object_storage: ObjectStore,
) -> LectureEvent:
    await object_storage.put(
        f"{job_id}.md",
        content.encode("utf-8"),
    )

    return LectureEvent(job_id=job_id, file_name=f"{job_id}.md")
