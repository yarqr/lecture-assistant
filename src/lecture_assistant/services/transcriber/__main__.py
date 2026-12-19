import asyncio
import os

from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub

from lecture_assistant.services.transcriber.workers import transcribe_lecture


async def main() -> None:
    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global("stt_api_key", os.environ["STT_API_KEY"])
    broker.context.set_global("yandex_folder_id", os.environ["YANDEX_FOLDER_ID"])
    broker.context.set_global(
        "yandex_access_key_id", os.environ["YANDEX_ACCESS_KEY_ID"]
    )
    broker.context.set_global(
        "yandex_secret_access_key", os.environ["YANDEX_SECRET_ACCESS_KEY"]
    )
    broker.context.set_global("yandex_bucket_name", os.environ["YANDEX_BUCKET_NAME"])

    lecture_events_stream = JStream("lecture-events", declare=False)
    broker.subscriber(
        "lecture.uploaded",
        stream=lecture_events_stream,
        durable="lecture_transcriber",
        pull_sub=PullSub(timeout=1),
        max_workers=5,
    )(transcribe_lecture)

    app = FastStream(broker)

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
