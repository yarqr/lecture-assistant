"""Точка входа сервиса транскрибации.

Создаёт NATS-брокер, регистрирует клиенты SpeechKit и Yandex Storage
и подписывается на события lecture.uploaded.
"""

import asyncio
import os

from faststream import FastStream
from faststream.nats import JStream, NatsBroker, PullSub

from lecture_assistant.services.transcriber.speechkit import SpeechKit
from lecture_assistant.services.transcriber.workers import transcribe_lecture
from lecture_assistant.services.transcriber.yandex_storage import YandexStorage


async def main() -> None:
    """Настраивает брокер и запускает подписку на загрузку лекций.

    Настройки берутся из переменных окружения. Если какой-либо из них нет,
    сервис падает сразу при старте с KeyError.
    """
    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.context.set_global(
        "speechkit",
        SpeechKit(
            api_key=os.environ["STT_API_KEY"],
            folder_id=os.environ["YANDEX_FOLDER_ID"],
        ),
    )
    broker.context.set_global(
        "yandex_storage",
        YandexStorage(
            access_key_id=os.environ["YANDEX_ACCESS_KEY_ID"],
            secret_access_key=os.environ["YANDEX_SECRET_ACCESS_KEY"],
            bucket_name=os.environ["YANDEX_BUCKET_NAME"],
        ),
    )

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
