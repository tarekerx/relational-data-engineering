
from pathlib import Path
import polars as pl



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