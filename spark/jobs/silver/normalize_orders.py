from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.append(str(ROOT))

from spark.libs.io_helpers import build_partition_path, parse_job_args
from spark.libs.quality import dedupe_by_keys, normalize_null_strings, normalize_timestamps


def main() -> None:
    args = parse_job_args(required=["project_id", "lakehouse_bucket", "dataset", "processing_date"])
    spark = SparkSession.builder.appName("silver_normalize_orders").getOrCreate()

    bronze_path = build_partition_path(
        f"{args['lakehouse_bucket']}/bronze/{args['dataset']}",
        args["processing_date"],
    )
    silver_path = build_partition_path(
        f"{args['lakehouse_bucket']}/silver/{args['dataset']}",
        args["processing_date"],
    )

    bronze_df = spark.read.parquet(bronze_path)
    normalized = normalize_timestamps(bronze_df, ts_columns=["event_ts", "_ingest_ts"])
    normalized = normalize_null_strings(normalized, columns=["customer_email", "coupon_code"])
    normalized = normalized.withColumn("order_id", F.col("order_id").cast("string"))

    conformed = dedupe_by_keys(normalized, keys=["order_id", "event_ts"], order_column="_ingest_ts")
    conformed = conformed.withColumn("etl_processed_ts", F.current_timestamp())

    if args["dry_run"]:
        conformed.show(20, truncate=False)
    else:
        (
            conformed.write.mode("overwrite")
            .format("parquet")
            .save(silver_path)
        )

    spark.stop()


if __name__ == "__main__":
    main()
