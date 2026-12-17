import asyncio
import os
from typing import cast

import httpx

MAX_FAILURES = 20
START_DELAY = 2
MAX_DELAY = 10
START_MAX_ATTEMPTS = 3
START_RETRY_DELAY = 1

API_URL = "https://transcribe.api.cloud.yandex.net/speech/stt/v2/longRunningRecognize"


async def start_recognition(audio_url: str) -> str:
    headers = {
        "Authorization": f"Api-Key {os.environ['STT_API_KEY']}",
        "x-folder-id": os.environ["YANDEX_FOLDER_ID"],
        "Content-Type": "application/json",
    }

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

    async with httpx.AsyncClient(timeout=30.0) as client:
        for attempt in range(START_MAX_ATTEMPTS):
            response = await client.post(
                API_URL,
                headers=headers,
                json=body,
            )

            if response.status_code not in (429, 503):
                response.raise_for_status()
                break

            if attempt == START_MAX_ATTEMPTS - 1:
                response.raise_for_status()

            await asyncio.sleep(START_RETRY_DELAY)

    operation_id = cast(str, response.json()["id"])

    return operation_id


OPERATION_URL = "https://operation.api.cloud.yandex.net/operations"


async def get_transcription(operation_id: str) -> str:
    headers = {
        "Authorization": f"Api-Key {os.environ['STT_API_KEY']}",
    }

    async with httpx.AsyncClient(timeout=30.0) as client:
        async with asyncio.timeout(30 * 60):
            failures = 0
            retry_delay = START_DELAY

            while True:
                retryable_error: Exception | None = None

                try:
                    response = await client.get(
                        f"{OPERATION_URL}/{operation_id}",
                        headers=headers,
                    )
                    response.raise_for_status()
                    result = response.json()

                except httpx.HTTPStatusError as exc:
                    status_code = exc.response.status_code

                    if status_code != 429 and status_code < 500:
                        raise

                    retryable_error = exc

                except httpx.TransportError as exc:
                    retryable_error = exc

                if retryable_error is not None:
                    failures += 1

                    if failures >= MAX_FAILURES:
                        raise retryable_error

                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, MAX_DELAY)
                    continue

                failures = 0
                retry_delay = START_DELAY

                if result["done"]:
                    if "error" in result:
                        raise RuntimeError(
                            f"SpeechKit recognition failed: {result['error']}"
                        )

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

                await asyncio.sleep(5)
