from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from minio.error import S3Error
import polars as pl
import polars.selectors as cs

from minio_configrations import get_minio_client

RIYADH_TZ = ZoneInfo("Asia/Riyadh")
UniqueSubset = Sequence[str] | Literal["all"] | None


def clean_common_lazyframe(
    lf: pl.LazyFrame,
    *,
    drop_nulls: bool = True,
    trim_strings: bool = True,
    unique_subset: UniqueSubset = None,
) -> pl.LazyFrame:
    cols = lf.collect_schema().names()
    lf = lf.rename({col: col.strip().lower() for col in cols})

    if trim_strings:
        lf = lf.with_columns(cs.string().str.strip_chars())

    if drop_nulls:
        lf = lf.drop_nulls()

    if unique_subset is not None:
        if isinstance(unique_subset, str):
            if unique_subset.strip().lower() == "all":
                subset: list[str] | None = None
            else:
                raise ValueError(
                    "unique_subset string must be 'all' or a sequence of column names."
                )
        else:
            subset = [c.strip().lower() for c in unique_subset]
        lf = lf.unique(subset=subset, keep="first", maintain_order=True)

    return lf


def csv_objects_to_local_parquet(
    source_bucket: str = "bronze",
    prefix: str = "csv/user_table/",
    output_dir: str | Path = "output_parquet",
    temp_dir: str | Path = "/tmp/minio_csv_stage",
    compression: str = "zstd",
) -> tuple[list[Path], list[str]]:
    client = get_minio_client()
    output_path = Path(output_dir)
    temp_path = Path(temp_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    temp_path.mkdir(parents=True, exist_ok=True)

    objects = client.list_objects(
        source_bucket,
        prefix=prefix,
        recursive=True,
    )

    written_files: list[Path] = []
    imported_keys: list[str] = []

    for obj in objects:
        if obj.is_dir:
            continue

        obj_key = obj.object_name
        rel_key = Path(obj_key.removeprefix(prefix).lstrip("/"))
        if rel_key.is_absolute() or ".." in rel_key.parts:
            raise ValueError(f"Refusing unsafe object key: {obj_key!r}")

        output_root = output_path.resolve()
        temp_root = temp_path.resolve()
        parquet_file = (output_root / rel_key.with_suffix(".parquet")).resolve()
        staged_csv = (temp_root / rel_key).resolve()
        if not parquet_file.is_relative_to(output_root) or not staged_csv.is_relative_to(temp_root):
            raise ValueError(f"Object key escapes staging directories: {obj_key!r}")

        parquet_file.parent.mkdir(parents=True, exist_ok=True)
        staged_csv.parent.mkdir(parents=True, exist_ok=True)
        try:
            client.fget_object(
                bucket_name=source_bucket,
                object_name=obj_key,
                file_path=str(staged_csv),
            )
            (
                pl.scan_csv(staged_csv).sink_parquet(
                    parquet_file, compression=compression
                )
            )
            written_files.append(parquet_file)
            imported_keys.append(obj_key)
        finally:
            if staged_csv.exists():
                staged_csv.unlink()

    return written_files, imported_keys


def _concat_regular_cleaned(
    source_paths: Path | Sequence[Path],
    *,
    drop_nulls: bool = True,
    trim_strings: bool = True,
    unique_subset: UniqueSubset = None,
) -> pl.DataFrame:
    paths = [source_paths] if isinstance(source_paths, Path) else list(source_paths)
    if not paths:
        return pl.DataFrame()

    frames: list[pl.DataFrame] = []
    for path in paths:
        lf = clean_common_lazyframe(
            pl.scan_parquet(path),
            drop_nulls=drop_nulls,
            trim_strings=trim_strings,
            unique_subset=unique_subset,
        )
        frames.append(lf.collect())

    combined = pl.concat(frames, how="diagonal_relaxed")
    if unique_subset is None:
        return combined

    # Apply the same rule again globally so duplicates across files are removed.
    subset = (
        None
        if isinstance(unique_subset, str)
        else [c.strip().lower() for c in unique_subset]
    )
    return combined.unique(subset=subset, keep="first", maintain_order=True)


def user_table_cleaning(
    source_paths: Path | Sequence[Path],
    *,
    drop_nulls: bool = True,
) -> pl.DataFrame:
    paths = [source_paths] if isinstance(source_paths, Path) else list(source_paths)
    if not paths:
        return pl.DataFrame()

    frames: list[pl.DataFrame] = []
    for path in paths:
        lf = clean_common_lazyframe(
            pl.scan_parquet(path),
            drop_nulls=drop_nulls,
            trim_strings=True,
            unique_subset=("surname", "name"),
        )

        lf = lf.with_columns(cs.string().str.to_lowercase().str.to_titlecase()).filter(
            pl.all_horizontal(cs.string().str.len_chars() > 0)
        )

        if "subscription date" in lf.collect_schema().names():
            lf = lf.with_columns(
                pl.from_epoch(
                    pl.col("subscription date").cast(pl.Int64), time_unit="s"
                ).cast(pl.Date)
            )

        frames.append(lf.collect())

    # Deduplicate after concatenation and title-casing, not only within each file.
    return pl.concat(frames, how="diagonal_relaxed").unique(
        subset=["surname", "name"], keep="first", maintain_order=True
    )


def friends_table_cleaning(
    source_paths: Path | Sequence[Path],
    *,
    drop_nulls: bool = True,
) -> pl.DataFrame:
    # Placeholder: regular cleansing only until friends_table rules are analyzed.
    return _concat_regular_cleaned(
        source_paths,
        drop_nulls=drop_nulls,
        trim_strings=True,
        unique_subset="all",
    )


def posts_table_cleaning(
    source_paths: Path | Sequence[Path],
    *,
    drop_nulls: bool = True,
) -> pl.DataFrame:
    # Placeholder: regular cleansing only until posts_table rules are analyzed.
    return _concat_regular_cleaned(
        source_paths,
        drop_nulls=drop_nulls,
        trim_strings=True,
        unique_subset="all",
        
    ).with_columns(
        pl.from_epoch(pl.col("post date").cast(pl.Int64), time_unit="s").cast(
            pl.Date
        )
    )


def reactions_table_cleaning(
    source_paths: Path | Sequence[Path],
    *,
    drop_nulls: bool = True,
) -> pl.DataFrame:
    # Placeholder: regular cleansing only until reactions_table rules are analyzed.
    return _concat_regular_cleaned(
        source_paths,
        drop_nulls=drop_nulls,
        trim_strings=True,
        unique_subset="all",
    ).with_columns(
        pl.from_epoch(pl.col("reaction date").cast(pl.Int64), time_unit="s").cast(
            pl.Date
        )
    )


def upload_selected_to_silver(
    files: list[Path],
    selected_files: set[str] | list[str],
    bucket_name: str = "silver",
    prefix: str = "parquet/user_table",
    include_time: bool = False,
    match_by_name: bool = True,
    delete_local_raw_files: bool = True,
    raw_files: Sequence[Path] = (),
) -> list[str]:
    selected_set = set(selected_files)
    if not selected_set:
        print("No files selected for Silver upload.")
        return []

    client = get_minio_client()

    riyadh_now = datetime.now(RIYADH_TZ)
    date_str = (
        riyadh_now.strftime("%Y-%m-%d_%H-%M-%S")
        if include_time
        else riyadh_now.strftime("%Y-%m-%d")
    )

    clean_prefix = prefix.strip("/")
    uploaded_objects: list[str] = []
    uploaded_count = 0
    failed_count = 0

    for file_path in files:
        if not file_path.is_file():
            continue

        key_to_check = file_path.name if match_by_name else str(file_path)
        if key_to_check not in selected_set:
            continue

        object_name = f"{clean_prefix}/{date_str}"

        try:
            client.fput_object(
                bucket_name=bucket_name,
                object_name=object_name,
                file_path=str(file_path),
            )
            print(f"Uploaded '{file_path}' -> '{bucket_name}/{object_name}'")
            uploaded_objects.append(object_name)
            uploaded_count += 1

            if delete_local_raw_files:
                for local_file in [*raw_files, file_path]:
                    if local_file.is_file():
                        local_file.unlink()
                        print(f"Deleted local file '{local_file}'")

        except S3Error as exc:
            print(f"MinIO S3Error uploading '{file_path}': {exc}")
            failed_count += 1
        except OSError as exc:
            print(f"File error for '{file_path}': {exc}")
            failed_count += 1
        except Exception as exc:
            print(f"Unexpected error uploading '{file_path}': {exc}")
            failed_count += 1

    print(f"Done. Uploaded: {uploaded_count}, Failed: {failed_count}")
    return uploaded_objects


def _select_table_files(files: Sequence[Path], table_name: str) -> list[Path]:
    # Imported objects use csv/{table_name}/{date}; converted files end in .parquet.
    return [
        path
        for path in files
        if path.parent.name == table_name or path.stem == table_name
    ]


def select_user_table_files(files: Sequence[Path]) -> list[Path]:
    return _select_table_files(files, "user_table")


def select_friends_table_files(files: Sequence[Path]) -> list[Path]:
    return _select_table_files(files, "friends_table")


def select_posts_table_files(files: Sequence[Path]) -> list[Path]:
    return _select_table_files(files, "posts_table")


def select_reactions_table_files(files: Sequence[Path]) -> list[Path]:
    return _select_table_files(files, "reactions_table")


def run_table_pipeline(
    table_name: str,
    selector,
    cleaner,
    *,
    bronze_bucket: str = "bronze",
    silver_bucket: str = "silver",
    output_prefix_base: str = "users_cleaned",
    drop_nulls: bool = True,
    delete_local_raw_files: bool = True,
) -> None:
    raw_dir = Path(f"silver_local/{table_name}")
    parquet_files, _ = csv_objects_to_local_parquet(
        source_bucket=bronze_bucket,
        prefix=f"csv/{table_name}/",
        output_dir=raw_dir,
    )

    selected_raw_files = selector(parquet_files)
    if not selected_raw_files:
        print(f"No source files found for '{table_name}'. Skipping.")
        return

    cleaned_df = cleaner(selected_raw_files, drop_nulls=drop_nulls)
    if cleaned_df.is_empty():
        print(f"No rows remain after cleaning '{table_name}'. Skipping upload.")
        return

    riyadh_date = datetime.now(RIYADH_TZ).strftime("%Y-%m-%d")
    cleaned_dir = Path(f"silver_local/{table_name}_cleaned")
    cleaned_dir.mkdir(parents=True, exist_ok=True)
    cleaned_file = cleaned_dir / f"{output_prefix_base}_{riyadh_date}.parquet"
    cleaned_df.write_parquet(cleaned_file)

    upload_selected_to_silver(
        files=[cleaned_file],
        selected_files={cleaned_file.name},
        bucket_name=silver_bucket,
        prefix=f"parquet/{table_name}",
        delete_local_raw_files=delete_local_raw_files,
        raw_files=selected_raw_files,
    )


if __name__ == "__main__":
    # (table_name, selector, cleaner, output_prefix, drop_nulls, delete_local_raw_files)
    tables = [
        (
            "user_table",
            select_user_table_files,
            user_table_cleaning,
            "users_cleaned",
            True,
            True,
        ),
        (
            "friends_table",
            select_friends_table_files,
            friends_table_cleaning,
            "friends_cleaned",
            False,
            True,
        ),
        (
            "posts_table",
            select_posts_table_files,
            posts_table_cleaning,
            "posts_cleaned",
            False,
            True,
        ),
        (
            "reactions_table",
            select_reactions_table_files,
            reactions_table_cleaning,
            "reactions_cleaned",
            False,
            True,
        ),
    ]

    for (
        table_name,
        selector,
        cleaner,
        output_prefix,
        drop_nulls,
        delete_local_raw_files,
    ) in tables:
        run_table_pipeline(
            table_name=table_name,
            selector=selector,
            cleaner=cleaner,
            output_prefix_base=output_prefix,
            drop_nulls=drop_nulls,
            delete_local_raw_files=delete_local_raw_files,
        )