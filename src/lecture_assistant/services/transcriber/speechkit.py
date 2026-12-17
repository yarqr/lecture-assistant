import asyncio
import os
from typing import cast

import httpx

API_URL = "https://transcribe.api.cloud.yandex.net/speech/stt/v2/longRunningRecognize"
OPERATION_URL = "https://operation.api.cloud.yandex.net/operations"

MAX_FAILURES = 20

POLL_RETRY_DELAY = 2
POLL_MAX_DELAY = 10
POLL_INTERVAL = 5

START_RETRY_MAX_ATTEMPTS = 5
START_RETRY_DELAY = 2
START_RETRY_MAX_DELAY = 8
START_RETRY_MAX_WAIT = 30


def get_retry_after(response: httpx.Response) -> float | None:
    retry_after = response.headers.get("Retry-After")

    if retry_after is None:
        return None

    try:
        seconds = float(retry_after)
        return min(max(seconds, 0.0), START_RETRY_MAX_WAIT)
    except ValueError:
        return None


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
        delay: float = START_RETRY_DELAY

        for attempt in range(START_RETRY_MAX_ATTEMPTS):
            last = attempt == START_RETRY_MAX_ATTEMPTS - 1
            wait: float

            try:
                response = await client.post(
                    API_URL,
                    headers=headers,
                    json=body,
                )
            except (httpx.ConnectError, httpx.ConnectTimeout):
                if last:
                    raise

                wait = delay
            else:
                if response.status_code not in (429, 503) or last:
                    response.raise_for_status()
                    break

                server_delay = get_retry_after(response)
                wait = delay if server_delay is None else server_delay

            await asyncio.sleep(wait)
            delay = min(delay * 2, START_RETRY_MAX_DELAY)

    operation_id = cast(str, response.json()["id"])

    return operation_id


async def get_transcription(operation_id: str) -> str:
    headers = {
        "Authorization": f"Api-Key {os.environ['STT_API_KEY']}",
    }

    async with httpx.AsyncClient(timeout=30.0) as client:
        async with asyncio.timeout(30 * 60):
            failures = 0
            retry_delay: float = POLL_RETRY_DELAY

            while True:
                try:
                    response = await client.get(
                        f"{OPERATION_URL}/{operation_id}",
                        headers=headers,
                    )
                    response.raise_for_status()
                    result = response.json()

                except (
                    httpx.HTTPStatusError,
                    httpx.TransportError,
                    ValueError,
                ) as exc:
                    wait: float = retry_delay

                    if isinstance(exc, httpx.HTTPStatusError):
                        status_code = exc.response.status_code

                        if status_code != 429 and status_code < 500:
                            raise

                        if status_code == 429:
                            server_delay = get_retry_after(exc.response)
                            if server_delay is not None:
                                wait = server_delay

                    failures += 1

                    if failures >= MAX_FAILURES:
                        raise

                    await asyncio.sleep(wait)
                    retry_delay = min(
                        retry_delay * 2,
                        POLL_MAX_DELAY,
                    )
                    continue

                failures = 0
                retry_delay = POLL_RETRY_DELAY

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

                await asyncio.sleep(POLL_INTERVAL)
