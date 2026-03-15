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

from common import BRONZE_DATASET_URIS, get_sla_config, load_config


DATASET_CONFIG = load_config("datasets.yaml")
SOURCE_CONFIG = DATASET_CONFIG["sources"]
BRONZE_OUTLETS = [Dataset(uri) for uri in BRONZE_DATASET_URIS.values()]
TIER_1 = get_sla_config("tier_1")


with DAG(
    dag_id="dag_bronze_ingest",
    description="Ingest multiple sources into immutable Bronze partitions with schema tagging.",
    start_date=datetime(2025, 1, 1),
    schedule="15 * * * *",
    catchup=False,
    max_active_runs=2,
    default_args={
        "owner": "data-platform",
        "retries": TIER_1.retries,
        "retry_delay": timedelta(minutes=TIER_1.retry_delay_minutes),
    },
    params={
        "source_name": Param("all", type="string"),
        "ingestion_date": Param("", type="string"),
        "schema_version": Param("", type="string"),
    },
    tags=["medallion", "bronze", "cost-optimized"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="resolve_sources")
    def resolve_sources(source_name: str) -> list[str]:
        if source_name == "all":
            return list(SOURCE_CONFIG.keys())
        if source_name not in SOURCE_CONFIG:
            raise ValueError(f"Unknown source_name={source_name}. Options: {sorted(SOURCE_CONFIG.keys())}")
        return [source_name]

    @task(pool=TIER_1.pool, priority_weight=TIER_1.priority_weight)
    def ingest_source(source: str, ingestion_date: str, schema_version: str) -> dict[str, Any]:
        context = get_current_context()
        cfg = SOURCE_CONFIG[source]
        partition_path = f"{cfg['bronze_path']}/event_date={ingestion_date}"
        metadata = {
            "_ingest_ts": context["ts"],
            "_source_system": source,
            "_schema_version": schema_version or cfg["schema_version"],
            "_batch_id": context["run_id"],
            "_event_date": ingestion_date,
            "payload_raw": f"raw_{source}_payload_placeholder",
            "partition_path": partition_path,
        }
        logging.info("Bronze ingest metadata for %s: %s", source, metadata)
        return metadata

    @task(task_id="publish_availability_markers", outlets=BRONZE_OUTLETS)
    def publish_availability_markers(results: list[dict[str, Any]]) -> dict[str, str]:
        markers: dict[str, str] = {}
        for result in results:
            source = str(result["_source_system"])
            marker = f"available::{source}::{result['_event_date']}"
            markers[source] = marker
            logging.info("Published marker %s", marker)
        return markers

    done = EmptyOperator(task_id="done")

    sources = resolve_sources(
        source_name="{{ dag_run.conf.get('source_name', params.source_name) if dag_run else params.source_name }}"
    )
    ingested = ingest_source.partial(
        ingestion_date="{{ dag_run.conf.get('ingestion_date', ds) if dag_run else ds }}",
        schema_version="{{ dag_run.conf.get('schema_version', params.schema_version) if dag_run else params.schema_version }}",
    ).expand(source=sources)
    markers = publish_availability_markers(ingested)

    start >> sources >> ingested >> markers >> done
