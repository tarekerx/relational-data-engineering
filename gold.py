from datetime import datetime
from io import BytesIO
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl
from minio.error import S3Error

from minio_configrations import get_minio_client


RIYADH_TZ = ZoneInfo("Asia/Riyadh")

SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"
SILVER_PREFIX = "parquet"
GOLD_PREFIX = "parquet"
GOLD_LOCAL_DIR = Path("gold_local")


def _latest_parquet_object(
    client,
    bucket_name: str,
    prefix: str,
) -> str:
    objects = client.list_objects(
        bucket_name,
        prefix=prefix,
        recursive=True,
    )

    parquet_keys = sorted(
        obj.object_name
        for obj in objects
        if not obj.is_dir and obj.object_name.endswith(".parquet")
    )

    if not parquet_keys:
        raise FileNotFoundError(
            f"No Parquet objects found in "
            f"s3://{bucket_name}/{prefix}/"
        )

    # Pipeline names end with YYYY-MM-DD.parquet, so sorting works by date.
    return parquet_keys[-1]


def read_latest_silver_table(
    client,
    table_name: str,
    silver_bucket: str = SILVER_BUCKET,
) -> pl.DataFrame:
    prefix = f"{SILVER_PREFIX}/{table_name}"
    object_name = _latest_parquet_object(client, silver_bucket, prefix)

    response = client.get_object(silver_bucket, object_name)
    try:
        parquet_bytes = response.read()
    finally:
        response.close()
        response.release_conn()

    df = pl.read_parquet(BytesIO(parquet_bytes))
    print(
        f"Read s3://{silver_bucket}/{object_name}: "
        f"{df.height:,} rows"
    )
    return df


def build_gold_tables(client) -> dict[str, pl.DataFrame]:
    silver_users = read_latest_silver_table(client, "user_table")
    silver_friends = read_latest_silver_table(client, "friends_table")
    silver_posts = read_latest_silver_table(client, "posts_table")
    silver_reactions = read_latest_silver_table(client, "reactions_table")

    dim_users = (
        silver_users.select(
            pl.col("user_id"),
            (
                pl.col("name").cast(pl.String)
                + pl.lit(" ")
                + pl.col("surname").cast(pl.String)
            ).alias("full name"),
            pl.col("age"),
            pl.col("subscription_date"),
        )
        .sort("user_id")
    )

    # Kept under the requested Gold name; it contains user_id/friend_id pairs.
    dim_friends = silver_friends.select(
        pl.col("user_id"),
        pl.col("friend_id"),
    )

    fact_posts = silver_posts.select(
        pl.col("user_id"),
        pl.col("post_date"),
    ).sort("user_id")

    fact_reactions = silver_reactions.select(
        pl.col("user_id"),
        pl.col("reaction_date").alias("creation_date"),
    ).sort("user_id")

    return {
        "dim_users": dim_users,
        "dim_friends": dim_friends,
        "fact_posts": fact_posts,
        "fact_reactions": fact_reactions,
    }


def validate_gold_tables(tables: dict[str, pl.DataFrame]) -> None:
    user_ids = set(tables["dim_users"].get_column("user_id").to_list())

    if len(user_ids) != tables["dim_users"].height:
        raise ValueError("dim_users contains duplicate user_id values.")

    for table_name, id_columns in {
        "dim_friends": ["user_id", "friend_id"],
        "fact_posts": ["user_id"],
        "fact_reactions": ["user_id"],
    }.items():
        df = tables[table_name]
        for id_column in id_columns:
            values = set(df.get_column(id_column).to_list())
            invalid = values - user_ids
            if invalid:
                raise ValueError(
                    f"{table_name}.{id_column} contains "
                    f"{len(invalid):,} IDs missing from dim_users."
                )


def write_and_upload_gold(
    tables: dict[str, pl.DataFrame],
    client,
    *,
    gold_bucket: str = GOLD_BUCKET,
    gold_local_dir: Path = GOLD_LOCAL_DIR,
) -> list[str]:
    gold_local_dir.mkdir(parents=True, exist_ok=True)
    run_date = datetime.now(RIYADH_TZ).strftime("%Y-%m-%d")

    uploaded_objects: list[str] = []

    for table_name, df in tables.items():
        local_file = (
            gold_local_dir
            / table_name
            / f"{table_name}_{run_date}.parquet"
        )
        local_file.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(local_file, compression="zstd")

        object_name = f"{GOLD_PREFIX}/{table_name}/{local_file.name}"

        try:
            client.fput_object(
                bucket_name=gold_bucket,
                object_name=object_name,
                file_path=str(local_file),
            )
        except S3Error as exc:
            raise RuntimeError(
                f"Failed to upload {table_name} to "
                f"s3://{gold_bucket}/{object_name}: {exc}"
            ) from exc

        uploaded_objects.append(object_name)
        print(
            f"Uploaded {table_name}: {df.height:,} rows -> "
            f"s3://{gold_bucket}/{object_name}"
        )

    return uploaded_objects


def run_gold_pipeline() -> None:
    client = get_minio_client()
    tables = build_gold_tables(client)
    validate_gold_tables(tables)

    print("\nGold row-count report")
    for table_name, df in tables.items():
        print(f"  {table_name}: {df.height:,}")

    uploaded_objects = write_and_upload_gold(tables, client)

    print(f"\nGold pipeline complete: {len(uploaded_objects)} tables uploaded.")
    for object_name in uploaded_objects:
        print(f"  s3://{GOLD_BUCKET}/{object_name}")


if __name__ == "__main__":
    run_gold_pipeline()