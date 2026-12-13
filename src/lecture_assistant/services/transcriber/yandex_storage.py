import os
from pathlib import Path

import boto3


def upload_audio(file_path: Path, object_name: str) -> str:
    s3 = boto3.client(
        service_name="s3",
        endpoint_url="https://storage.yandexcloud.net",
        aws_access_key_id=os.environ["YANDEX_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["YANDEX_SECRET_ACCESS_KEY"],
        region_name="ru-central1",
    )

    bucket_name = os.environ["YANDEX_BUCKET_NAME"]

    s3.upload_file(
        str(file_path),
        bucket_name,
        object_name,
    )

    url = s3.generate_presigned_url(
        "get_object",
        Params={
            "Bucket": bucket_name,
            "Key": object_name,
        },
        ExpiresIn=3600,
    )

    return url


def delete_audio(object_name: str) -> None:
    s3 = boto3.client(
        service_name="s3",
        endpoint_url="https://storage.yandexcloud.net",
        aws_access_key_id=os.environ["YANDEX_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["YANDEX_SECRET_ACCESS_KEY"],
        region_name="ru-central1",
    )

    bucket_name = os.environ["YANDEX_BUCKET_NAME"]

    s3.delete_object(
        Bucket=bucket_name,
        Key=object_name,
    )
