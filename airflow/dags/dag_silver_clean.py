from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.datasets import Dataset
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import get_current_context

from common import BRONZE_DATASET_URIS, SILVER_DATASET_URIS, enforce_scan_guard, get_sla_config, load_config


DATASET_CONFIG = load_config("datasets.yaml")
SILVER_OUTLETS = [Dataset(uri) for uri in SILVER_DATASET_URIS.values()]
TIER_1 = get_sla_config("tier_1")


with DAG(
    dag_id="dag_silver_clean",
    description="Standardize, dedupe, and conform Bronze data into Silver.",
    start_date=datetime(2025, 1, 1),
    schedule=[Dataset(uri) for uri in BRONZE_DATASET_URIS.values()],
    catchup=False,
    max_active_runs=2,
    default_args={
        "owner": "data-platform",
        "retries": TIER_1.retries,
        "retry_delay": timedelta(minutes=TIER_1.retry_delay_minutes),
    },
    params={
        "processing_date": Param("", type="string"),
    },
    tags=["medallion", "silver", "cost-optimized"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="validate_scan_window", pool=TIER_1.pool, priority_weight=TIER_1.priority_weight)
    def validate_scan_window(processing_date: str) -> dict[str, Any]:
        max_scan_days = TIER_1.max_scan_days
        requested_days = 1
        enforce_scan_guard(
            requested_days=requested_days,
            max_scan_days=max_scan_days,
            job_name="dag_silver_clean",
        )
        return {
            "processing_date": processing_date,
            "max_scan_days": max_scan_days,
        }

    @task(task_id="run_spark_standardization", pool=TIER_1.pool)
    def run_spark_standardization(scan_context: dict[str, Any]) -> dict[str, Any]:
        logging.info(
            "Spark standardization run for processing_date=%s using Dataproc Serverless placeholder",
            scan_context["processing_date"],
        )
        return {"rows_processed": 1200000, "processing_date": scan_context["processing_date"]}

    @task(task_id="run_dedupe_and_conformance", pool=TIER_1.pool)
    def run_dedupe_and_conformance(standardization_result: dict[str, Any]) -> dict[str, Any]:
        logging.info(
            "Applying dedupe keys=%s and conformance rules over %s rows",
            DATASET_CONFIG["silver"]["orders_clean"]["dedupe_keys"],
            standardization_result["rows_processed"],
        )
        return {
            "rows_after_dedupe": 1184300,
            "processing_date": standardization_result["processing_date"],
        }

    @task(task_id="update_watermark_state")
    def update_watermark_state(dedupe_result: dict[str, Any]) -> dict[str, Any]:
        context = get_current_context()
        watermark = {
            "dataset": "orders_clean",
            "processed_max_event_ts": context["ts"],
            "grace_days": DATASET_CONFIG["silver"]["orders_clean"]["late_arrival_grace_days"],
        }
        logging.info("Updated watermark: %s; dedupe summary=%s", watermark, dedupe_result)
        return watermark

    @task(task_id="publish_silver_availability", outlets=SILVER_OUTLETS)
    def publish_silver_availability(watermark_result: dict[str, Any]) -> str:
        marker = f"available::orders_clean::{watermark_result['processed_max_event_ts']}"
        logging.info("Published Silver availability marker: %s", marker)
        return marker

    done = EmptyOperator(task_id="done")

    scan_context = validate_scan_window(
        processing_date="{{ dag_run.conf.get('processing_date', ds) if dag_run else ds }}"
    )
    standardized = run_spark_standardization(scan_context)
    deduped = run_dedupe_and_conformance(standardized)
    watermark = update_watermark_state(deduped)
    marker = publish_silver_availability(watermark)

    start >> scan_context >> standardized >> deduped >> watermark >> marker >> done
