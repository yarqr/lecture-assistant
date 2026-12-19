"""Тесты клиента Yandex Object Storage: загрузка, ссылка и удаление аудио."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from lecture_assistant.services.transcriber.yandex_storage import YandexStorage


def make_storage() -> YandexStorage:
    return YandexStorage("access", "secret", "bucket")


def make_s3() -> MagicMock:
    s3 = MagicMock()
    s3.upload_file = AsyncMock()
    s3.generate_presigned_url = AsyncMock(return_value="https://signed")
    s3.delete_object = AsyncMock()
    return s3


def use_s3(
    monkeypatch: pytest.MonkeyPatch, storage: YandexStorage, s3: MagicMock
) -> None:
    @asynccontextmanager
    async def client() -> AsyncIterator[MagicMock]:
        yield s3

    monkeypatch.setattr(storage, "_client", client)


def test_client_is_built_without_connecting() -> None:
    assert make_storage()._client() is not None


def test_upload_audio_returns_presigned_url(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    storage = make_storage()
    s3 = make_s3()
    use_s3(monkeypatch, storage, s3)
    path = tmp_path / "job.mp3"

    url = asyncio.run(storage.upload_audio(path, "job.mp3"))

    assert url == "https://signed"
    s3.upload_file.assert_awaited_once_with(str(path), "bucket", "job.mp3")
    s3.generate_presigned_url.assert_awaited_once_with(
        "get_object",
        Params={"Bucket": "bucket", "Key": "job.mp3"},
        ExpiresIn=3600,
    )


def test_delete_audio_removes_object(monkeypatch: pytest.MonkeyPatch) -> None:
    storage = make_storage()
    s3 = make_s3()
    use_s3(monkeypatch, storage, s3)

    asyncio.run(storage.delete_audio("job.mp3"))

    s3.delete_object.assert_awaited_once_with(Bucket="bucket", Key="job.mp3")
