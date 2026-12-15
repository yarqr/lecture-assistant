import asyncio
import os

from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub
from nats.js.api import ConsumerConfig

from lecture_assistant.services.transcriber.workers import transcribe_lecture


async def main() -> None:
    broker = NatsBroker(os.environ["NATS_DSN"])
    app = FastStream(broker)

    lecture_events_stream = JStream("lecture-events", declare=False)
    broker.subscriber(
        "lecture.uploaded",
        stream=lecture_events_stream,
        durable="lecture_transcriber",
        config=ConsumerConfig(ack_wait=2100),
        pull_sub=PullSub(timeout=1),
        max_workers=5,
    )(transcribe_lecture)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
