from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def normalize_timestamps(df: DataFrame, ts_columns: list[str]) -> DataFrame:
    output = df
    for col_name in ts_columns:
        output = output.withColumn(col_name, F.to_timestamp(F.col(col_name)))
    return output


def normalize_null_strings(df: DataFrame, columns: list[str]) -> DataFrame:
    output = df
    for col_name in columns:
        output = output.withColumn(
            col_name,
            F.when(F.trim(F.lower(F.col(col_name))).isin("", "null", "none"), None).otherwise(
                F.col(col_name)
            ),
        )
    return output


def dedupe_by_keys(df: DataFrame, keys: list[str], order_column: str) -> DataFrame:
    window = Window.partitionBy(*keys).orderBy(F.col(order_column).desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
