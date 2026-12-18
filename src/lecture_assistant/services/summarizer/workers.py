import asyncio
from io import BytesIO
from typing import Annotated, cast
from uuid import UUID

import aiohttp
from faststream import Context
from faststream.nats import NatsMessage
from faststream.nats.annotations import NatsBroker
from nats.js.object_store import ObjectStore

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.infrastructure.utils import (
    keep_lecture_process_alive,
    report_lecture_failure,
)
from lecture_assistant.services.summarizer.chunks import summarize
from lecture_assistant.services.summarizer.config import (
    PROMPT,
    ROLE,
)


async def _update_lecture_status(
    lecture_event: LectureEvent, broker: NatsBroker, status: LectureStatus
) -> LectureInfo:
    """Обновление статуса лекции в kv"""
    key_value = await broker.key_value("lecture-info", declare=False)
    entry = await key_value.get(str(lecture_event.job_id))
    lecture_info = LectureInfo.model_validate_json(cast(bytes, entry.value))
    lecture_info.status = status
    await key_value.put(
        str(lecture_event.job_id), lecture_info.model_dump_json().encode()
    )
    return lecture_info


async def summarizing(
    lecture_event: LectureEvent,
    broker: NatsBroker,
    msg: NatsMessage,
    llm_api_key: Annotated[str, Context("llm_api_key")],
    llm_model: Annotated[str, Context("llm_model")],
    llm_url: Annotated[str, Context("llm_url")],
) -> None:
    """Рабочая функция сервиса"""
    lecture_info = await _update_lecture_status(
        lecture_event, broker, LectureStatus.SUMMARIZING
    )
    await broker.publish(
        lecture_event, "lecture.update_status", stream="lecture-events"
    )

    async with (
        report_lecture_failure(broker, lecture_event.job_id, lecture_info),
        keep_lecture_process_alive(msg),
    ):
        object_storage = await broker.object_storage("lecture-files", declare=False)

        buffer = BytesIO()
        await object_storage.get(lecture_event.file_name, buffer)

        lecture_text = buffer.getvalue().decode("utf-8")

        llm_api_response = await summarize(
            lecture_text,
            lambda prompt: llm_request(prompt, llm_api_key, llm_model, llm_url),
            PROMPT,
        )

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


class _Transient(RuntimeError):
    """Временный отказ провайдера (например, 503 queue_exhausted): стоит повторить."""


_TRANSIENT = (_Transient, aiohttp.ClientError, TimeoutError)
# Одновременных запросов к LLM на весь процесс (все лекции и все куски).
_LLM_SLOTS = asyncio.Semaphore(3)


async def llm_request(prompt: str, api_key: str, model: str, base_url: str) -> str:
    for delay in (5, 10, 20, 40):
        try:
            async with _LLM_SLOTS:
                return await _llm_once(prompt, api_key, model, base_url)
        except _TRANSIENT:
            await asyncio.sleep(delay)
    async with _LLM_SLOTS:
        return await _llm_once(prompt, api_key, model, base_url)


async def _llm_once(prompt: str, api_key: str, model: str, base_url: str) -> str:
    timeout = aiohttp.ClientTimeout(total=900, connect=10)

    async with (
        aiohttp.ClientSession(timeout=timeout) as client,
        client.post(
            f"{base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": model,
                "messages": [
                    {"role": "system", "content": ROLE},
                    {"role": "user", "content": prompt},
                ],
            },
        ) as response,
    ):
        if response.status >= 400:
            text = (await response.text())[:300]
            error = (
                _Transient
                if response.status in (429, 500, 502, 503, 504)
                else RuntimeError
            )
            raise error(f"HTTP {response.status}: {text}")

        data = await response.json()

    choice = data["choices"][0]

    if choice.get("finish_reason") == "length":
        raise RuntimeError("Lecture was cut")

    content = (choice["message"].get("content") or "").strip()

    if not content:
        raise _Transient("Lecture is empty")

    return content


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
