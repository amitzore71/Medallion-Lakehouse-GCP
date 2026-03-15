from __future__ import annotations

from datetime import datetime, timedelta
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.append(str(ROOT))

from spark.libs.io_helpers import parse_job_args


def main() -> None:
    args = parse_job_args(required=["project_id", "lakehouse_bucket", "dataset", "processing_date"])
    spark = SparkSession.builder.appName("silver_reconcile_late_data").getOrCreate()

    processing_date = datetime.strptime(args["processing_date"], "%Y-%m-%d").date()
    lookback_start = processing_date - timedelta(days=int(args["lookback_days"]))

    silver_base = f"{args['lakehouse_bucket']}/silver/{args['dataset']}"
    correction_source_path = f"{silver_base}/reconciled_from={lookback_start.isoformat()}"

    # In production, this would read from Iceberg snapshots and merge affected partitions only.
    source_df = spark.read.parquet(silver_base).filter(
        F.to_date(F.col("_event_date")) >= F.lit(lookback_start.isoformat())
    )
    reconciled = source_df.withColumn("reconciled_at", F.current_timestamp())

    if args["dry_run"]:
        reconciled.groupBy("_event_date").count().show(50, truncate=False)
    else:
        reconciled.write.mode("overwrite").format("parquet").save(correction_source_path)

    spark.stop()


if __name__ == "__main__":
    main()
