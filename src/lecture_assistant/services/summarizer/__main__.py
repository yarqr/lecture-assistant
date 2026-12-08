import os

from faststream.nats import NatsBroker, PullSub
from workers import summarizing


async def main() -> None:
    broker = NatsBroker(os.environ["NATS_DSN"])
    broker.subscriber(
        "lecture.transcribed",
        stream="lecture-events",
        durable="lecture_summarizing",
        pull_sub=PullSub(timeout=1),
    )(summarizing)
