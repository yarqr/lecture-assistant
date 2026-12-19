"""Тесты точки входа транскрибера: регистрация клиентов и подписки."""

import asyncio
import runpy
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from lecture_assistant.services.transcriber import __main__ as entrypoint

ENV = {
    "NATS_DSN": "nats://localhost:4222",
    "STT_API_KEY": "stt-key",
    "YANDEX_FOLDER_ID": "folder",
    "YANDEX_ACCESS_KEY_ID": "access",
    "YANDEX_SECRET_ACCESS_KEY": "secret",
    "YANDEX_BUCKET_NAME": "bucket",
}


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)


def test_main_registers_clients_and_subscriber(
    env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    broker = MagicMock()
    app = MagicMock()
    app.run = AsyncMock()
    monkeypatch.setattr(entrypoint, "NatsBroker", MagicMock(return_value=broker))
    monkeypatch.setattr(entrypoint, "FastStream", MagicMock(return_value=app))

    asyncio.run(entrypoint.main())

    names = [c.args[0] for c in broker.context.set_global.call_args_list]
    assert names == ["speechkit", "yandex_storage"]
    subscriber = broker.subscriber.call_args
    assert subscriber.args == ("lecture.uploaded",)
    assert subscriber.kwargs["durable"] == "lecture_transcriber"
    assert subscriber.kwargs["max_workers"] == 5
    app.run.assert_awaited_once()


def test_main_fails_fast_without_required_env(
    env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("NATS_DSN")

    with pytest.raises(KeyError):
        asyncio.run(entrypoint.main())


def test_module_runs_main_when_executed_as_script(env: None) -> None:
    with patch("asyncio.run", side_effect=lambda coro: coro.close()) as run:
        runpy.run_module(
            "lecture_assistant.services.transcriber.__main__",
            run_name="__main__",
        )

    run.assert_called_once()
