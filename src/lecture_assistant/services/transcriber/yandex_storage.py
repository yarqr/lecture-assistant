from pathlib import Path
from typing import TYPE_CHECKING

import boto3

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client


def _client(access_key_id: str, secret_access_key: str) -> "S3Client":

    return boto3.client(
        service_name="s3",
        endpoint_url="https://storage.yandexcloud.net",
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        region_name="ru-central1",
    )


def upload_audio(
    file_path: Path,
    object_name: str,
    access_key_id: str,
    secret_access_key: str,
    bucket_name: str,
) -> str:
    s3 = _client(access_key_id, secret_access_key)

    s3.upload_file(
        str(file_path),
        bucket_name,
        object_name,
    )

    return s3.generate_presigned_url(
        "get_object",
        Params={
            "Bucket": bucket_name,
            "Key": object_name,
        },
        ExpiresIn=3600,
    )


def delete_audio(
    object_name: str,
    access_key_id: str,
    secret_access_key: str,
    bucket_name: str,
) -> None:
    s3 = _client(access_key_id, secret_access_key)

    s3.delete_object(
        Bucket=bucket_name,
        Key=object_name,
    )
