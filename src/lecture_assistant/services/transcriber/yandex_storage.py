from pathlib import Path
from typing import TYPE_CHECKING

import boto3

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client


class YandexStorage:
    def __init__(
        self,
        access_key_id: str,
        secret_access_key: str,
        bucket_name: str,
    ) -> None:
        self._bucket_name = bucket_name
        self._client: S3Client = boto3.client(
            service_name="s3",
            endpoint_url="https://storage.yandexcloud.net",
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name="ru-central1",
        )

    def upload_audio(self, file_path: Path, object_name: str) -> str:
        self._client.upload_file(
            str(file_path),
            self._bucket_name,
            object_name,
        )

        return self._client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": self._bucket_name,
                "Key": object_name,
            },
            ExpiresIn=3600,
        )

    def delete_audio(self, object_name: str) -> None:
        self._client.delete_object(
            Bucket=self._bucket_name,
            Key=object_name,
        )
