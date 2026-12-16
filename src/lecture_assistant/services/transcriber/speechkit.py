import asyncio
import os
from typing import cast

import httpx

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
        response = await client.post(
            API_URL,
            headers=headers,
            json=body,
        )
        response.raise_for_status()

    operation_id = cast(str, response.json()["id"])

    return operation_id


OPERATION_URL = "https://operation.api.cloud.yandex.net/operations"


async def get_transcription(operation_id: str) -> str:
    headers = {
        "Authorization": f"Api-Key {os.environ['STT_API_KEY']}",
    }

    async with httpx.AsyncClient(timeout=30.0) as client:
        async with asyncio.timeout(30 * 60):
            while True:
                for attempt in range(3):
                    try:
                        response = await client.get(
                            f"{OPERATION_URL}/{operation_id}",
                            headers=headers,
                        )

                        if response.status_code >= 500:
                            if attempt == 2:
                                response.raise_for_status()
                        else:
                            response.raise_for_status()
                            result = response.json()
                            break

                    except httpx.TransportError:
                        if attempt == 2:
                            raise

                    await asyncio.sleep(2 ** (attempt + 1))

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
