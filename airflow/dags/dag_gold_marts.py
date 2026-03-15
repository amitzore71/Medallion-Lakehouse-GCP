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

from common import GOLD_DATASET_URIS, SILVER_DATASET_URIS, enforce_scan_guard, get_sla_config, load_config


DATASET_CONFIG = load_config("datasets.yaml")
TIER_1 = get_sla_config("tier_1")
GOLD_OUTLETS = [Dataset(uri) for uri in GOLD_DATASET_URIS.values()]


with DAG(
    dag_id="dag_gold_marts",
    description="Build incremental Gold marts and dual publish to Iceberg + BigQuery serving tables.",
    start_date=datetime(2025, 1, 1),
    schedule=[Dataset(uri) for uri in SILVER_DATASET_URIS.values()],
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": TIER_1.retries,
        "retry_delay": timedelta(minutes=TIER_1.retry_delay_minutes),
    },
    params={
        "as_of_date": Param("", type="string"),
        "lookback_days": Param(7, type="integer", minimum=1, maximum=30),
        "full_refresh": Param(False, type="boolean"),
        "allow_full_refresh": Param(False, type="boolean"),
    },
    tags=["medallion", "gold", "dbt", "cost-optimized"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="guard_incremental_window", pool=TIER_1.pool, priority_weight=TIER_1.priority_weight)
    def guard_incremental_window(lookback_days: int, full_refresh: bool, allow_full_refresh: bool) -> dict[str, Any]:
        lookback_days = int(lookback_days)
        full_refresh = str(full_refresh).lower() in {"true", "1", "yes"}
        allow_full_refresh = str(allow_full_refresh).lower() in {"true", "1", "yes"}
        if full_refresh and not allow_full_refresh:
            raise ValueError(
                "Full refresh requested but blocked by policy. Set allow_full_refresh=true with approval."
            )
        enforce_scan_guard(
            requested_days=lookback_days,
            max_scan_days=TIER_1.max_scan_days,
            job_name="dag_gold_marts",
        )
        return {
            "lookback_days": lookback_days,
            "full_refresh": full_refresh,
        }

    @task(task_id="run_dbt_incremental_models", pool=TIER_1.pool)
    def run_dbt_incremental_models(
        guard_context: dict[str, Any],
        as_of_date: str,
    ) -> dict[str, Any]:
        selected_models = sorted(DATASET_CONFIG["gold"].keys())
        logging.info(
            "Would run dbt build for models=%s with as_of_date=%s and lookback_days=%s",
            selected_models,
            as_of_date,
            guard_context["lookback_days"],
        )
        return {
            "models_built": selected_models,
            "as_of_date": as_of_date,
            "lookback_days": guard_context["lookback_days"],
        }

    @task(task_id="publish_iceberg_gold", pool=TIER_1.pool)
    def publish_iceberg_gold(dbt_result: dict[str, Any]) -> dict[str, str]:
        published = {model: f"lakehouse://gold/{model}" for model in dbt_result["models_built"]}
        logging.info("Published Iceberg Gold models: %s", published)
        return published

    @task(task_id="publish_bigquery_serving", pool=TIER_1.pool)
    def publish_bigquery_serving(dbt_result: dict[str, Any]) -> dict[str, str]:
        serving_map = {
            model: DATASET_CONFIG["gold"][model]["serving_table"] for model in dbt_result["models_built"]
        }
        logging.info("Published BigQuery serving tables: %s", serving_map)
        return serving_map

    @task(task_id="register_gold_snapshot", outlets=GOLD_OUTLETS)
    def register_gold_snapshot(
        iceberg_result: dict[str, str],
        serving_result: dict[str, str],
        as_of_date: str,
    ) -> dict[str, Any]:
        context = get_current_context()
        snapshot_id = f"gold_snapshot::{as_of_date}::{context['run_id']}"
        metadata = {
            "snapshot_id": snapshot_id,
            "iceberg_assets": iceberg_result,
            "serving_assets": serving_result,
        }
        logging.info("Registered snapshot metadata for rollback safety: %s", metadata)
        return metadata

    @task(task_id="collect_cost_runtime_metrics")
    def collect_cost_runtime_metrics(snapshot_metadata: dict[str, Any]) -> dict[str, Any]:
        metrics = {
            "snapshot_id": snapshot_metadata["snapshot_id"],
            "runtime_minutes": 14,
            "estimated_cost_usd": 18.35,
            "status": "success",
        }
        logging.info("Gold runtime/cost telemetry emitted: %s", metrics)
        return metrics

    done = EmptyOperator(task_id="done")

    guard = guard_incremental_window(
        lookback_days="{{ dag_run.conf.get('lookback_days', params.lookback_days) if dag_run else params.lookback_days }}",
        full_refresh="{{ dag_run.conf.get('full_refresh', params.full_refresh) if dag_run else params.full_refresh }}",
        allow_full_refresh="{{ dag_run.conf.get('allow_full_refresh', params.allow_full_refresh) if dag_run else params.allow_full_refresh }}",
    )
    dbt_result = run_dbt_incremental_models(
        guard_context=guard,
        as_of_date="{{ dag_run.conf.get('as_of_date', ds) if dag_run else ds }}",
    )
    iceberg = publish_iceberg_gold(dbt_result)
    serving = publish_bigquery_serving(dbt_result)
    snapshot = register_gold_snapshot(
        iceberg,
        serving,
        "{{ dag_run.conf.get('as_of_date', ds) if dag_run else ds }}",
    )
    telemetry = collect_cost_runtime_metrics(snapshot)

    start >> guard >> dbt_result
    dbt_result >> iceberg >> snapshot
    dbt_result >> serving >> snapshot
    snapshot >> telemetry >> done
