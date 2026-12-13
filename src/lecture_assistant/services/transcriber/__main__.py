import asyncio
import os

from dotenv import load_dotenv
from faststream import FastStream
from faststream.nats import NatsBroker, PullSub
from nats.js.api import ConsumerConfig

from lecture_assistant.services.transcriber.workers import transcribe_lecture


async def main() -> None:
    load_dotenv()

    broker = NatsBroker(os.environ["NATS_DSN"])
    app = FastStream(broker)

    broker.subscriber(
        "lecture.uploaded",
        stream="lecture-events",
        durable="lecture_transcriber",
        config=ConsumerConfig(ack_wait=2100),
        pull_sub=PullSub(timeout=1),
    )(transcribe_lecture)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
