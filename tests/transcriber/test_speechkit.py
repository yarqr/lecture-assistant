"""Тесты клиента SpeechKit: повторы, разбор ответа и опрос операции."""

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import aiohttp
import pytest

from lecture_assistant.services.transcriber import speechkit
from lecture_assistant.services.transcriber.speechkit import (
    SpeechKit,
    SpeechKitHttpError,
    _SpeechKitClient,
    _SpeechKitErrorRaiser,
)

DONE_RESULT: dict[str, Any] = {
    "done": True,
    "response": {"chunks": [{"alternatives": [{"text": "привет"}]}]},
}


class FakeResponse:
    """Минимальная замена HttpResponse из descanso."""

    def __init__(self, status_code: int, retry_after: str | None = None) -> None:
        self.status_code = status_code
        self._retry_after = retry_after

    def get_raw_header(self, name: str) -> str | None:
        return self._retry_after if name == "Retry-After" else None


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    sleep = AsyncMock()
    monkeypatch.setattr(speechkit.asyncio, "sleep", sleep)
    return sleep


def mock_method(monkeypatch: pytest.MonkeyPatch, name: str, *results: Any) -> AsyncMock:
    mock = AsyncMock(side_effect=list(results))
    monkeypatch.setattr(_SpeechKitClient, name, mock)
    return mock


def test_start_recognition_retries_transient_errors(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    mock_method(
        monkeypatch,
        "post_recognition",
        SpeechKitHttpError(429, None),
        SpeechKitHttpError(503, 7.0),
        aiohttp.ServerTimeoutError("t"),
        {"id": "op-1"},
    )

    client = SpeechKit("k", "f")
    operation_id = asyncio.run(client.start_recognition("https://audio"))

    assert operation_id == "op-1"
    assert [c.args[0] for c in no_sleep.await_args_list] == [2.0, 7.0, 8.0]


def test_start_recognition_gives_up_on_client_error(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    mock_method(monkeypatch, "post_recognition", SpeechKitHttpError(400, None))

    with pytest.raises(SpeechKitHttpError):
        asyncio.run(SpeechKit("k", "f").start_recognition("u"))
    no_sleep.assert_not_awaited()


def test_start_recognition_gives_up_after_last_attempt(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    errors = [SpeechKitHttpError(503, None)] * 5
    mock_method(monkeypatch, "post_recognition", *errors)

    with pytest.raises(SpeechKitHttpError):
        asyncio.run(SpeechKit("k", "f").start_recognition("u"))
    assert no_sleep.await_count == 4


def test_get_transcription_polls_and_retries(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    mock_method(
        monkeypatch,
        "get_operation",
        SpeechKitHttpError(500, None),
        {"done": False},
        SpeechKitHttpError(429, 3.0),
        DONE_RESULT,
    )

    text = asyncio.run(SpeechKit("k", "f").get_transcription("op"))

    assert text == "привет"
    assert [c.args[0] for c in no_sleep.await_args_list] == [2.0, 5.0, 3.0]


def test_get_transcription_gives_up_on_client_error(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    mock_method(monkeypatch, "get_operation", SpeechKitHttpError(400, None))

    with pytest.raises(SpeechKitHttpError):
        asyncio.run(SpeechKit("k", "f").get_transcription("op"))


def test_get_transcription_gives_up_after_max_failures(
    monkeypatch: pytest.MonkeyPatch, no_sleep: AsyncMock
) -> None:
    monkeypatch.setattr(speechkit, "MAX_FAILURES", 2)
    mock_method(
        monkeypatch,
        "get_operation",
        SpeechKitHttpError(500, None),
        SpeechKitHttpError(500, None),
    )

    with pytest.raises(SpeechKitHttpError):
        asyncio.run(SpeechKit("k", "f").get_transcription("op"))


def test_parse_transcription_joins_chunks_and_rejects_bad_results() -> None:
    result = {
        "response": {
            "chunks": [
                {"alternatives": [{"text": "раз"}]},
                {},
                {"alternatives": [{"text": "два"}]},
            ]
        }
    }
    blank = {"response": {"chunks": [{"alternatives": [{"text": " "}]}]}}

    assert SpeechKit._parse_transcription(result) == "раз\nдва"
    with pytest.raises(RuntimeError):
        SpeechKit._parse_transcription({"error": "bad"})
    with pytest.raises(RuntimeError):
        SpeechKit._parse_transcription({"response": {}})
    with pytest.raises(RuntimeError):
        SpeechKit._parse_transcription(blank)


def test_error_raiser_maps_http_status_and_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(speechkit, "HttpResponse", FakeResponse)

    ok = _SpeechKitErrorRaiser.transform_response(None, FakeResponse(200))
    assert ok.status_code == 200

    with pytest.raises(SpeechKitHttpError) as info:
        _SpeechKitErrorRaiser.transform_response(None, FakeResponse(429, "100"))
    assert info.value.retry_after == 30.0

    with pytest.raises(TypeError):
        _SpeechKitErrorRaiser.transform_response(None, "not a response")
