from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from minio.error import S3Error
from minio_configrations import get_minio_client

RIYADH_TZ = ZoneInfo("Asia/Riyadh")
BRONZE_BUCKET = "bronze"
BASE_DIR = Path("data")


def upload_to_bronze(
    base_dir: Path = BASE_DIR,
    bucket_name: str = BRONZE_BUCKET,
    prefix: str = "csv",
    include_time: bool = False,
) -> None:
    if not base_dir.exists():
        raise FileNotFoundError(f"Directory does not exist: {base_dir}")

    try:
        client = get_minio_client()
        bucket_exists = client.bucket_exists(bucket_name)
        print(f"The '{bucket_name}' bucket existing state: {bucket_exists}")

        if not bucket_exists:
            client.make_bucket(bucket_name)
            print(f"Created bucket: '{bucket_name}'")
    except S3Error as exc:
        print(f"MinIO bucket error for '{bucket_name}': {exc}")
        return
    except Exception as exc:
        print(f"Unexpected error connecting to MinIO or checking bucket: {exc}")
        return

    riyadh_now = datetime.now(RIYADH_TZ)
    date_str = (
        riyadh_now.strftime("%Y-%m-%d_%H-%M-%S")
        if include_time
        else riyadh_now.strftime("%Y-%m-%d")
    )

    files = [p for p in base_dir.rglob("*") if p.is_file()]
    if not files:
        print(f"No files found under '{base_dir}'.")
        return

    uploaded_count = 0
    failed_count = 0

    for file_path in files:
        rel_path = file_path.relative_to(base_dir).as_posix()
        table_name = file_path.stem.strip().lower()
        object_name = f"{prefix}/{table_name}/{date_str}"

        try:
            client.fput_object(
                bucket_name=bucket_name,
                object_name=object_name,
                file_path=str(file_path),
            )
            print(f"Uploaded '{rel_path}' -> '{bucket_name}/{object_name}'")
            uploaded_count += 1
        except S3Error as exc:
            print(f"MinIO S3Error uploading '{rel_path}': {exc}")
            failed_count += 1
        except OSError as exc:
            print(f"Local file error reading '{rel_path}': {exc}")
            failed_count += 1
        except Exception as exc:
            print(f"Unexpected error uploading '{rel_path}': {exc}")
            failed_count += 1

    print(f"Done. Uploaded: {uploaded_count}, Failed: {failed_count}")


if __name__ == "__main__":
    try:
        upload_to_bronze(include_time=False)
    except FileNotFoundError as exc:
        print(exc)