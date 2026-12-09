from typing import cast

from faststream.nats import NatsBroker

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus

PROMPT: str = """
"""
# TODO: написать пропмт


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
    # object_storage = await broker.object_storage("lecture-files", declare=False)
    # file = await object_storage.get(f"{lecture_event.job_id}.txt")
    # text = file.data.decode()
    # TODO: купить ключ api нейронки
    # TODO: запрос через LiteLLM: текст из файла + промпт
