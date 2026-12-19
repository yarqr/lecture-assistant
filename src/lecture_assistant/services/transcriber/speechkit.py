"""Клиент Yandex SpeechKit: запуск распознавания и ожидание результата.

Распознавание длинное, поэтому работает в две фазы: запуск операции
и опрос её статуса до завершения.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, cast

import aiohttp
from descanso import RestBuilder
from descanso.http.aiohttp import AiohttpClient
from descanso.response import BaseResponseTransformer, HttpResponse
from descanso.transformers.request import Header

RECOGNIZE_BASE_URL = "https://transcribe.api.cloud.yandex.net/"
RECOGNIZE_URL = f"{RECOGNIZE_BASE_URL}speech/stt/v2/longRunningRecognize"
OPERATION_URL = "https://operation.api.cloud.yandex.net/operations/{operation_id}"

MAX_FAILURES = 20

POLL_RETRY_DELAY = 2.0
POLL_MAX_DELAY = 10.0
POLL_INTERVAL = 5.0

START_RETRY_MAX_ATTEMPTS = 5
START_RETRY_DELAY = 2.0
START_RETRY_MAX_DELAY = 8.0
START_RETRY_MAX_WAIT = 30.0


class SpeechKitHttpError(RuntimeError):
    """Ошибка HTTP-ответа SpeechKit с кодом статуса и значением Retry-After."""

    def __init__(self, status_code: int, retry_after: float | None) -> None:
        """Задание атрибутов ошибки."""
        super().__init__(f"SpeechKit responded with HTTP {status_code}")
        self.status_code = status_code
        self.retry_after = retry_after


class _SpeechKitErrorRaiser(BaseResponseTransformer):
    """Превращает HTTP-ответы с кодом 400 и выше в SpeechKitHttpError."""

    @staticmethod
    def _parse_retry_after(value: str | None) -> float | None:
        """Разбирает заголовок Retry-After в секунды.

        Значение ограничивается диапазоном от 0 до START_RETRY_MAX_WAIT.
        Если заголовок не число (например, это дата), возвращает None.
        """
        try:
            return min(max(float(value or ""), 0.0), START_RETRY_MAX_WAIT)
        except ValueError:
            return None

    @staticmethod
    def transform_response(*args: Any) -> HttpResponse:
        """Проверяет статус ответа и выбрасывает исключение при ошибке.

        Вызывается descanso. Ответ передаётся последним аргументом.
        """
        if not isinstance(response := args[-1], HttpResponse):
            raise TypeError(f"Unexpected descanso argument layout: {type(response)}")
        if response.status_code >= 400:
            retry_after = _SpeechKitErrorRaiser._parse_retry_after(
                response.get_raw_header("Retry-After")
            )
            raise SpeechKitHttpError(response.status_code, retry_after)
        return response


class _SpeechKitClient(AiohttpClient):
    """HTTP-клиент SpeechKit. Методы описаны декораторами descanso."""

    _rest = RestBuilder(error_raiser=_SpeechKitErrorRaiser())

    @_rest.post(RECOGNIZE_URL, Header("x-folder-id", "{folder_id}"))
    async def post_recognition(
        self, folder_id: str, body: dict[str, Any]
    ) -> dict[str, Any]:
        """Отправляет запрос на запуск длинного распознавания."""
        raise NotImplementedError  # pragma: no cover

    @_rest.get(OPERATION_URL)
    async def get_operation(self, operation_id: str) -> dict[str, Any]:
        """Запрашивает текущий статус операции распознавания."""
        raise NotImplementedError  # pragma: no cover


class SpeechKit:
    """Высокоуровневый клиент SpeechKit: запуск распознавания и получение текста."""

    def __init__(self, api_key: str, folder_id: str) -> None:
        """Сохраняет API-ключ и ID каталога Yandex Cloud."""
        self._api_key = api_key
        self._folder_id = folder_id

    @asynccontextmanager
    async def _client(self) -> AsyncIterator[_SpeechKitClient]:
        """Создаёт HTTP-сессию с авторизацией и таймаутами.

        Таймаут на весь запрос 30 секунд, на соединение 10 секунд.
        """
        async with aiohttp.ClientSession(
            headers={"Authorization": f"Api-Key {self._api_key}"},
            timeout=aiohttp.ClientTimeout(total=30, sock_connect=10),
        ) as session:
            yield _SpeechKitClient(base_url=RECOGNIZE_BASE_URL, session=session)

    async def start_recognition(self, audio_url: str) -> str:
        """Запускает распознавание по ссылке и возвращает ID операции.

        Повторяет запрос при 429, 503 и ошибках соединения с экспоненциальной
        задержкой. Учитывает заголовок Retry-After. Другие ошибки сразу
        пробрасываются наверх.
        """
        body = {
            "config": {
                "specification": {
                    "languageCode": "ru-RU",
                    "model": "general",
                    "audioEncoding": "MP3",
                }
            },
            "audio": {
                "uri": audio_url,
            },
        }
        delay = START_RETRY_DELAY

        async with self._client() as client:
            for attempt in range(START_RETRY_MAX_ATTEMPTS):
                last = attempt == START_RETRY_MAX_ATTEMPTS - 1

                try:
                    response = await client.post_recognition(self._folder_id, body)
                except SpeechKitHttpError as e:
                    if last or e.status_code not in (429, 503):
                        raise
                    wait = delay if e.retry_after is None else e.retry_after
                except (aiohttp.ClientConnectorError, aiohttp.ServerTimeoutError):
                    if last:
                        raise
                    wait = delay
                else:
                    return cast(str, response["id"])

                await asyncio.sleep(wait)
                delay = min(delay * 2, START_RETRY_MAX_DELAY)
        raise RuntimeError("SpeechKit start retries exhausted")  # pragma: no cover

    @staticmethod
    def _parse_transcription(result: dict[str, Any]) -> str:
        """Собирает текст из фрагментов результата SpeechKit.

        Берётся первая гипотеза каждого фрагмента, фрагменты соединяются
        переводом строки.

        Raises:
            RuntimeError: если в результате ошибка, нет фрагментов
                или текст пустой.

        """
        if "error" in result:
            raise RuntimeError(f"SpeechKit recognition failed: {result['error']}")

        chunks = result.get("response", {}).get("chunks")
        if not chunks:
            raise RuntimeError("SpeechKit returned no transcription chunks")

        text = "\n".join(
            chunk["alternatives"][0]["text"]
            for chunk in chunks
            if chunk.get("alternatives")
        )
        if not text.strip():
            raise RuntimeError("SpeechKit returned empty transcription")
        return text

    async def get_transcription(self, operation_id: str) -> str:
        """Ждёт завершения операции и возвращает распознанный текст.

        Временные ошибки опроса (429, 5xx, сеть, таймаут) повторяются
        с нарастающей задержкой. Общий лимит ожидания 30 минут.
        """
        async with self._client() as client, asyncio.timeout(30 * 60):
            failures, retry_delay = 0, POLL_RETRY_DELAY

            while True:
                try:
                    result = await client.get_operation(operation_id)
                except (
                    SpeechKitHttpError,
                    aiohttp.ClientError,
                    TimeoutError,
                    ValueError,
                ) as e:
                    wait = retry_delay
                    if isinstance(e, SpeechKitHttpError):
                        if e.status_code != 429 and e.status_code < 500:
                            raise
                        if e.status_code == 429 and e.retry_after is not None:
                            wait = e.retry_after
                    failures += 1
                    if failures >= MAX_FAILURES:
                        raise
                    await asyncio.sleep(wait)
                    retry_delay = min(retry_delay * 2, POLL_MAX_DELAY)
                    continue
                failures, retry_delay = 0, POLL_RETRY_DELAY

                if result["done"]:
                    return self._parse_transcription(result)
                await asyncio.sleep(POLL_INTERVAL)
