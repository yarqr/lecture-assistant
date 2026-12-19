"""Тесты обработчика транскрибации: конвертация, распознавание и статусы."""

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from lecture_assistant.core.models import LectureEvent, LectureInfo, LectureStatus
from lecture_assistant.services.transcriber import workers
from lecture_assistant.services.transcriber.workers import (
    _recognize,
    convert_audio_to_mp3,
    transcribe_lecture,
)


class FakeKeyValue:
    """KV-бакет, который запоминает все записанные статусы лекции."""

    def __init__(self, info: LectureInfo) -> None:
        self._value = info.model_dump_json().encode()
        self.puts: list[LectureInfo] = []

    async def get(self, key: str) -> Any:
        return MagicMock(value=self._value)

    async def put(self, key: str, value: bytes) -> None:
        self.puts.append(LectureInfo.model_validate_json(value))


class FakeObjectStorage:
    """Хранилище lecture-files в памяти."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects

    async def get(self, name: str, writer: Any) -> None:
        writer.write(self.objects[name])

    async def put(self, name: str, data: bytes) -> None:
        self.objects[name] = data


def make_speechkit(transcript: str = "текст") -> MagicMock:
    speechkit = MagicMock()
    speechkit.start_recognition = AsyncMock(return_value="op")
    speechkit.get_transcription = AsyncMock(return_value=transcript)
    return speechkit


def make_yandex_storage() -> MagicMock:
    storage = MagicMock()
    storage.upload_audio = AsyncMock(return_value="https://signed")
    storage.delete_audio = AsyncMock()
    return storage


def make_broker(kv: FakeKeyValue, objects: FakeObjectStorage) -> MagicMock:
    broker = MagicMock()
    broker.key_value = AsyncMock(return_value=kv)
    broker.object_storage = AsyncMock(return_value=objects)
    broker.publish = AsyncMock()
    return broker


def make_msg() -> MagicMock:
    msg = MagicMock()
    msg.in_progress = AsyncMock()
    return msg


def make_process(returncode: int) -> MagicMock:
    process = MagicMock()
    process.wait = AsyncMock(return_value=returncode)
    process.returncode = returncode
    return process


def recognize(tmp_path: Path, speechkit: MagicMock, storage: MagicMock) -> str:
    return asyncio.run(
        _recognize(
            tmp_path / "a.mp3",
            "a.mp3",
            speechkit=speechkit,
            yandex_storage=storage,
        )
    )


@pytest.fixture
def fake_convert(monkeypatch: pytest.MonkeyPatch) -> None:
    async def convert(src: Path, dst: Path) -> None:
        """Конвертация не нужна: распознавание замокано, MP3 никто не читает."""

    monkeypatch.setattr(workers, "convert_audio_to_mp3", convert)


def test_recognize_returns_transcript_and_cleans_up(tmp_path: Path) -> None:
    speechkit = make_speechkit("готово")
    storage = make_yandex_storage()

    text = recognize(tmp_path, speechkit, storage)

    assert text == "готово"
    storage.upload_audio.assert_awaited_once_with(tmp_path / "a.mp3", "a.mp3")
    speechkit.start_recognition.assert_awaited_once_with("https://signed")
    storage.delete_audio.assert_awaited_once_with("a.mp3")


def test_recognize_deletes_audio_when_recognition_fails(tmp_path: Path) -> None:
    speechkit = make_speechkit()
    speechkit.start_recognition.side_effect = RuntimeError("boom")
    storage = make_yandex_storage()

    with pytest.raises(RuntimeError, match="boom"):
        recognize(tmp_path, speechkit, storage)
    storage.delete_audio.assert_awaited_once_with("a.mp3")


def test_recognize_ignores_cleanup_errors(tmp_path: Path) -> None:
    storage = make_yandex_storage()
    storage.delete_audio.side_effect = OSError("s3 down")

    text = recognize(tmp_path, make_speechkit(), storage)

    assert text == "текст"


def test_convert_runs_ffmpeg_with_mono_mp3_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    create = AsyncMock(return_value=make_process(0))
    monkeypatch.setattr(workers.asyncio, "create_subprocess_exec", create)
    src = tmp_path / "in.mp4"
    dst = tmp_path / "out.mp3"

    asyncio.run(convert_audio_to_mp3(src, dst))

    args = create.call_args.args
    assert args[0] == "ffmpeg"
    assert args[args.index("-i") + 1] == str(src)
    assert args[args.index("-ac") + 1] == "1"
    assert args[args.index("-b:a") + 1] == "64k"
    assert args[-1] == str(dst)


def test_convert_raises_on_ffmpeg_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    create = AsyncMock(return_value=make_process(1))
    monkeypatch.setattr(workers.asyncio, "create_subprocess_exec", create)

    with pytest.raises(RuntimeError, match="code 1"):
        asyncio.run(convert_audio_to_mp3(tmp_path / "in", tmp_path / "out"))


def test_transcribe_lecture_saves_text_and_publishes(fake_convert: None) -> None:
    job_id = uuid4()
    info = LectureInfo(chat_id=1, message_id=2, status=LectureStatus.UPLOADED)
    kv = FakeKeyValue(info)
    objects = {"lecture.mp4": b"video"}
    broker = make_broker(kv, FakeObjectStorage(objects))
    event = LectureEvent(job_id=job_id, file_name="lecture.mp4")

    asyncio.run(
        transcribe_lecture(
            event,
            broker,
            make_msg(),
            speechkit=make_speechkit("лекция"),
            yandex_storage=make_yandex_storage(),
        )
    )

    assert [p.status for p in kv.puts] == [
        LectureStatus.TRANSCRIBING,
        LectureStatus.TRANSCRIBED,
    ]
    assert objects[f"{job_id}.txt"] == "лекция".encode()
    update, transcribed = broker.publish.await_args_list
    assert update.args[1] == "lecture.update_status"
    assert transcribed.args[1] == "lecture.transcribed"
    assert transcribed.args[0].file_name == f"{job_id}.txt"
    assert transcribed.kwargs["stream"] == "lecture-events"


def test_transcribe_lecture_marks_failure_and_reraises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def broken(src: Path, dst: Path) -> None:
        raise RuntimeError("ffmpeg crashed")

    monkeypatch.setattr(workers, "convert_audio_to_mp3", broken)
    info = LectureInfo(chat_id=1, message_id=2, status=LectureStatus.UPLOADED)
    kv = FakeKeyValue(info)
    broker = make_broker(kv, FakeObjectStorage({"lecture.mp4": b"video"}))
    event = LectureEvent(job_id=uuid4(), file_name="lecture.mp4")

    with pytest.raises(RuntimeError, match="ffmpeg crashed"):
        asyncio.run(
            transcribe_lecture(
                event,
                broker,
                make_msg(),
                speechkit=make_speechkit(),
                yandex_storage=make_yandex_storage(),
            )
        )

    assert kv.puts[-1].status == LectureStatus.FAILED
    assert broker.publish.await_args.args[1] == "lecture.failed"
