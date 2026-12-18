import os
from dotenv import load_dotenv
import minio
from minio.error import S3Error

load_dotenv()


def get_minio_client() -> minio.Minio:
    endpoint = os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000")
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    secure = os.getenv("MINIO_SECURE", "false").lower() == "true"

    if not access_key or not secret_key:
        raise ValueError(
            "MINIO_ROOT_USER and MINIO_ROOT_PASSWORD must be set in environment or .env"
        )

    return minio.Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=secure,
    )


def main() -> None:
    client = get_minio_client()
    buckets = ["bronze", "silver", "gold"]

    for bucket in buckets:
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                print(f"Created bucket: {bucket}")
            else:
                print(f"Bucket already exists: {bucket}")
        except S3Error as err:
            print(f"Error with bucket '{bucket}': {err}")


if __name__ == "__main__":
    main()