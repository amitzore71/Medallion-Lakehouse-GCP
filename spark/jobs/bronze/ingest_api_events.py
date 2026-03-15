from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.append(str(ROOT))

from spark.libs.io_helpers import build_partition_path, parse_job_args


def main() -> None:
    args = parse_job_args(required=["project_id", "lakehouse_bucket", "dataset", "processing_date"])
    spark = SparkSession.builder.appName("bronze_api_ingest").getOrCreate()

    source_path = f"{args['lakehouse_bucket']}/landing/{args['dataset']}/{args['processing_date']}"
    bronze_base = f"{args['lakehouse_bucket']}/bronze/{args['dataset']}"
    bronze_partition_path = build_partition_path(bronze_base, args["processing_date"])

    raw_df = spark.read.json(source_path)
    enriched = (
        raw_df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_system", F.lit(args["dataset"]))
        .withColumn("_schema_version", F.lit(args["schema_version"]))
        .withColumn("_batch_id", F.lit(args["processing_date"]))
        .withColumn("_event_date", F.lit(args["processing_date"]))
        .withColumn("payload_raw", F.to_json(F.struct(*raw_df.columns)))
    )

    if args["dry_run"]:
        enriched.show(20, truncate=False)
    else:
        (
            enriched.write.mode("append")
            .format("parquet")
            .save(bronze_partition_path)
        )

    spark.stop()


if __name__ == "__main__":
    main()
