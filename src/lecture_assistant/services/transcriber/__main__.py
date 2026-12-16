import asyncio
import os

from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub

from lecture_assistant.services.transcriber.workers import transcribe_lecture

REQUIRED_ENV_VARS = (
    "NATS_DSN",
    "STT_API_KEY",
    "YANDEX_FOLDER_ID",
    "YANDEX_ACCESS_KEY_ID",
    "YANDEX_SECRET_ACCESS_KEY",
    "YANDEX_BUCKET_NAME",
)


async def main() -> None:
    for name in REQUIRED_ENV_VARS:
        if not os.environ.get(name):
            raise RuntimeError(f"Missing environment variable: {name}")

    broker = NatsBroker(os.environ["NATS_DSN"])
    app = FastStream(broker)

    lecture_events_stream = JStream("lecture-events", declare=False)
    broker.subscriber(
        "lecture.uploaded",
        stream=lecture_events_stream,
        durable="lecture_transcriber",
        pull_sub=PullSub(timeout=1),
        max_workers=5,
    )(transcribe_lecture)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
