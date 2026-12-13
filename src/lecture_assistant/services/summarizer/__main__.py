import asyncio
import os

from dotenv import load_dotenv
from faststream import FastStream
from faststream.nats import NatsBroker, PullSub

from lecture_assistant.services.summarizer.workers import summarizing


async def main() -> None:
    load_dotenv()

    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global("llm_api_key", os.environ["LLM_API_KEY"])
    broker.context.set_global("llm_model", os.environ["LLM_MODEL"])
    broker.context.set_global("llm_url", os.environ["LLM_URL"])

    broker.subscriber(
        "lecture.transcribed",
        stream="lecture-events",
        durable="lecture_summarizing",
        pull_sub=PullSub(timeout=1),
    )(summarizing)

    app = FastStream(broker)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
