"""Точка входа сервиса формирования конспектов."""

import asyncio
import os

from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub

from lecture_assistant.services.summarizer.workers import summarizing


async def main() -> None:
    """Настройка контекста микросервиса и NATS subscriber."""
    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global("llm_api_key", os.environ["LLM_API_KEY"])
    broker.context.set_global("llm_model", os.environ["LLM_MODEL"])
    broker.context.set_global("llm_url", os.environ["LLM_URL"])

    lecture_events_stream = JStream("lecture-events", declare=False)
    broker.subscriber(
        "lecture.transcribed",
        stream=lecture_events_stream,
        durable="lecture_summarizing",
        pull_sub=PullSub(timeout=1),
        max_workers=5,
    )(summarizing)

    app = FastStream(broker)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
