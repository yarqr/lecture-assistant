import tempfile
from pathlib import Path

from typing import cast

from faststream.nats import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus

PROMPT: str = """
    Представь, что ты эксперт по структурированию информации
    Ниже переведена транскрибция лекции. До начала работы определи предмет лекции, 
    полностю погрузись в него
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
    Ещё раз проверь себя по всем девяти пунктам и пришли .md - разметку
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


async def summarizing(lecture_event: LectureEvent, broker: NatsBroker) -> None:
    await _update_lecture_status(lecture_event, broker, LectureStatus.SUMMARIZING)
    object_storage = await broker.object_storage("lecture-files", declare=False)
    with tempfile.TemporaryDirectory() as tmp:
        lecture_path = Path(tmp) / f"{lecture_event.job_id}.txt"

        with lecture_path.open("wb") as text_file:
            await object_storage.get(
                f"{lecture_event.job_id}.txt",
                text_file,
            )

        prompt_parts = []

        with lecture_path.open("r", encoding="utf-8") as text_file:
            while chunk := text_file.read(10_000):
                prompt_parts.append(chunk)

        lecture_text = "".join(prompt_parts)

        lecture_prompt = f"{PROMPT} \n {lecture_text}"


    # TODO: купить ключ api нейронки
    # TODO: запрос через LiteLLM: текст из файла + промпт
