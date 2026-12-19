from contextlib import AbstractAsyncContextManager
from pathlib import Path
from typing import TYPE_CHECKING

from aioboto3 import Session

if TYPE_CHECKING:
    from types_aiobotocore_s3 import S3Client


class YandexStorage:
    def __init__(
        self,
        access_key_id: str,
        secret_access_key: str,
        bucket_name: str,
    ) -> None:
        self._bucket_name = bucket_name
        self._session = Session(
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name="ru-central1",
        )

    def _client(self) -> AbstractAsyncContextManager["S3Client"]:
        return self._session.client(
            service_name="s3",
            endpoint_url="https://storage.yandexcloud.net",
        )

    async def upload_audio(self, file_path: Path, object_name: str) -> str:
        async with self._client() as s3:
            await s3.upload_file(
                str(file_path),
                self._bucket_name,
                object_name,
            )

            return await s3.generate_presigned_url(
                "get_object",
                Params={
                    "Bucket": self._bucket_name,
                    "Key": object_name,
                },
                ExpiresIn=3600,
            )

    async def delete_audio(self, object_name: str) -> None:
        async with self._client() as s3:
            await s3.delete_object(
                Bucket=self._bucket_name,
                Key=object_name,
            )
