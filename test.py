from pathlib import Path
import polars as pl


def query_user_table(source_path: Path) -> pl.DataFrame:
    name_cols = ["name", "surname"]

    cleaned = (
        pl.scan_parquet(source_path)
        .rename(lambda col: "date" if col.strip().lower() == "subscription date" else col.strip().lower())
        .filter(pl.all_horizontal(pl.col(name_cols).is_not_null()))
        .with_columns(
            pl.col(name_cols)
            .str.strip_chars()
            .str.to_lowercase()
            .str.to_titlecase(),
            pl.from_epoch("date", time_unit="s").cast(pl.Date),
        )
        .filter(pl.all_horizontal(pl.col(name_cols).str.len_chars() > 0))
        .unique(subset=["surname", "name"])
    )
    return cleaned.collect()




def customers_with_different_dates(df: pl.DataFrame) -> pl.DataFrame:
    return (
        df.group_by(["surname", "name"])
        .agg(
            pl.col("date").n_unique().alias("distinct_dates"),
            pl.col("date").sort().alias("dates"),
        )
        .filter(pl.col("distinct_dates") > 1)
        .sort(["surname", "name"])
    )

if __name__ == "__main__":
    df = query_user_table(Path("silver_local/friends_table"))
    print(df)