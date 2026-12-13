import asyncio
import os

from dotenv import load_dotenv
from faststream import FastStream
from faststream.nats import PullSub
from faststream.nats.annotations import NatsBroker

from lecture_assistant.core.models import LectureEvent
from lecture_assistant.services.summarizer.workers import summarizing


async def main() -> None:
    load_dotenv()
    llm_api_key = os.environ["LLM_API_KEY"]

    async def consume(
        lecture_event: LectureEvent,
        broker: NatsBroker,
    ) -> None:
        await summarizing(lecture_event, broker, llm_api_key)

    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.subscriber(
        "lecture.transcribed",
        stream="lecture-events",
        durable="lecture_summarizing",
        pull_sub=PullSub(timeout=1),
    )(consume)

    app = FastStream(broker)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
